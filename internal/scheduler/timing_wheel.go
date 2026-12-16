package scheduler

import (
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// expiredSlicePool pools []*Timer slices to eliminate per-tick allocations.
var expiredSlicePool = sync.Pool{
	New: func() interface{} {
		return make([]*Timer, 0, 64)
	},
}

// TimingWheel implements a hierarchical timing wheel for efficient timer management.
// Each level covers tickMs * wheelSize of time; timers that do not fit cascade into
// an overflow wheel with a coarser tick. Tick advances expire the current slot and
// publish batches on the expired channel without blocking publishers when saturated.
type TimingWheel struct {
	mu            sync.RWMutex
	currentTick   int64
	startTimeMs   int64            // Absolute start time of this wheel level (Unix ms)
	wheel         []*Timer         // Array of time slots (linked list heads)
	overflowWheel *TimingWheel     // Higher level wheel (nil until first far-future timer)
	timers        map[int64]*Timer // EventID -> timer for O(1) cancel/lookup
	expired       chan []*Timer    // non-blocking fan-out of expired batches
	quit          chan struct{}
	quitOnce      sync.Once
	timerPool     *sync.Pool
	expiredBuf    []*Timer   // Reusable scratch buffer for tick processing
	cascadeBuf    [][]*Timer // Reusable bucket buffer for cascade operations
	// overflowRetry holds timers deferred for re-insertion when the expired
	// channel is full; drained outside the wheel lock to avoid blocking publishers.
	overflowRetry []*Timer
	tickMs        int64 // a single tick on an overflow level can span years
	wheelSize     int32 // number of slots in this level
	maxLevels     int32 // Maximum number of overflow wheel levels
	currentLevel  int32 // Current level in the hierarchy (0 = root)
}

// Timer represents a scheduled event in a TimingWheel slot list.
// Fields are ordered for optimal cache alignment:
//   - Pointers together (8B each) to minimize GC scan overhead
//   - Hot int64 fields together (accessed every tick)
//   - Cold int32 field last
type Timer struct {
	next *Timer // intrusive list forward link
	prev *Timer // intrusive list backward link
	// Event is the scheduled payload delivered when the timer expires.
	Event *types.Event
	// ExpirationMs is the absolute expiration time in Unix milliseconds.
	ExpirationMs int64
	// EventID is the offset-based identity used for map lookup and cancel.
	EventID int64
	// CreatedTS is when the timer was created (Unix ms, or a pre-sampled batch time).
	CreatedTS int64
	// SlotIndex is the wheel slot currently holding this timer (-1 when unassigned).
	SlotIndex int32
}

// NewTimingWheel creates a hierarchical timing wheel.
// startTimeMs is the absolute wall-clock origin for tick 0.
func NewTimingWheel(tickMs int32, wheelSize int32, maxLevels int32, currentLevel int32, startTimeMs int64) *TimingWheel {
	tw := newTimingWheel(int64(tickMs), wheelSize, maxLevels, currentLevel, startTimeMs)
	// Only the root publishes expired timers. Overflow levels cascade into
	// their parent and don't need their own 100K-entry channel.
	tw.expired = make(chan []*Timer, 100000)
	return tw
}

func newTimingWheel(tickMs int64, wheelSize, maxLevels, currentLevel int32, startTimeMs int64) *TimingWheel {
	tw := &TimingWheel{
		tickMs:       tickMs,
		wheelSize:    wheelSize,
		currentTick:  0,
		startTimeMs:  startTimeMs,
		wheel:        make([]*Timer, wheelSize), // Slice of list heads
		timers:       make(map[int64]*Timer),
		quit:         make(chan struct{}),
		maxLevels:    maxLevels,
		currentLevel: currentLevel,
		cascadeBuf:   make([][]*Timer, wheelSize), // Pre-allocate cascade buckets
		timerPool: &sync.Pool{
			New: func() interface{} {
				return &Timer{}
			},
		},
	}
	// No initialization loop needed for nil headers
	return tw
}

// initialize initializes wheel slots (legacy, now empty as slice is zero-inited)
func (tw *TimingWheel) initialize() {
	// No-op for intrusive list slice
}

// AddTimer adds a timer to the wheel, cascading to overflow levels if needed.
func (tw *TimingWheel) AddTimer(timer *Timer) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	return tw.addTimerLocked(timer)
}

// addTimerLocked adds a timer (must be called with lock held)
func (tw *TimingWheel) addTimerLocked(timer *Timer) error {
	// Check if timer already exists
	if _, exists := tw.timers[timer.EventID]; exists {
		return fmt.Errorf("timer %d already exists", timer.EventID)
	}

	// Calculate current absolute time for this wheel
	currentAbsoluteMs := tw.startTimeMs + tw.currentTick*tw.tickMs

	// Calculate delay in milliseconds from now
	delayMs := timer.ExpirationMs - currentAbsoluteMs
	if delayMs < 0 {
		delayMs = 0
	}

	// Convert delay to ticks for this wheel's tick interval
	delayTicks := delayMs / tw.tickMs

	// Check if timer fits in current wheel
	if delayTicks < int64(tw.wheelSize) {
		// Fits in current wheel - place in appropriate slot
		slotIndex := int32((tw.currentTick + delayTicks) % int64(tw.wheelSize))
		timer.SlotIndex = slotIndex

		// Insert into intrusive list
		tw.insertTimer(slotIndex, timer)

		tw.timers[timer.EventID] = timer
		return nil
	}

	// Timer doesn't fit - needs overflow wheel
	if tw.maxLevels > 0 && tw.currentLevel >= tw.maxLevels {
		return fmt.Errorf("timer %d scheduled too far in the future (exceeds max overflow levels %d)",
			timer.EventID, tw.maxLevels)
	}

	// Create overflow wheel if needed
	if tw.overflowWheel == nil {
		nextLevel := tw.currentLevel + 1
		// One tick of the overflow wheel is one rotation of this wheel, and it
		// is advanced each time this wheel completes a rotation. Its tick 0 is
		// therefore the rotation this wheel is in now, which began up to a
		// rotation ago, not the moment the overflow wheel happens to be
		// created. Counting from that moment made the overflow wheel's clock
		// run ahead of this one: timers were handed down with more than a
		// rotation still to go, wrapped around this wheel, and fired a whole
		// rotation early.
		// delayTicks >= wheelSize, so this product fits in an int64.
		overflowTickMs := tw.tickMs * int64(tw.wheelSize)
		rotationStart := tw.currentTick - tw.currentTick%int64(tw.wheelSize)
		overflowStartTime := tw.startTimeMs + rotationStart*tw.tickMs
		tw.overflowWheel = newTimingWheel(overflowTickMs, tw.wheelSize, tw.maxLevels, nextLevel, overflowStartTime)
		// Share pool with overflow wheel
		tw.overflowWheel.timerPool = tw.timerPool
		tw.overflowWheel.initialize()
	}

	// Add to overflow wheel under its own mutex (matching RemoveTimer/cascadeFromOverflow/clearLocked).
	overflow := tw.overflowWheel
	overflow.mu.Lock()
	err := overflow.addTimerLocked(timer)
	overflow.mu.Unlock()
	return err
}

// insertTimer inserts a timer into the slot's list (at tail for FIFOish behavior, or head for speed - head is O(1))
// We'll insert at head for O(1) simplicity.
func (tw *TimingWheel) insertTimer(slot int32, timer *Timer) {
	head := tw.wheel[slot]

	timer.next = head
	timer.prev = nil

	if head != nil {
		head.prev = timer
	}

	tw.wheel[slot] = timer
}

// removeTimerFromList removes a timer from the linked list
func (tw *TimingWheel) removeTimerFromList(timer *Timer) {
	if timer.prev != nil {
		timer.prev.next = timer.next
	} else {
		// Logic to update head if we are removing the first element
		// But we need to know WHICH slot. Timer stores SlotIndex.
		// If timer.prev is nil, it MUST be the head of tw.wheel[timer.SlotIndex]
		tw.wheel[timer.SlotIndex] = timer.next
	}

	if timer.next != nil {
		timer.next.prev = timer.prev
	}

	timer.next = nil
	timer.prev = nil
}

// RemoveTimer cancels a timer by EventID, searching overflow wheels if needed.
// The timer is returned to the pool.
func (tw *TimingWheel) RemoveTimer(eventID int64) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	timer, exists := tw.timers[eventID]
	if !exists {
		// Check overflow wheel
		if tw.overflowWheel != nil {
			return tw.overflowWheel.RemoveTimer(eventID)
		}
		return fmt.Errorf("timer %d not found", eventID)
	}

	// Remove from intrusive list
	tw.removeTimerFromList(timer)

	delete(tw.timers, eventID)

	// Return to pool? No, caller/expire logic handles putTimer usually, but here we are cancelling.
	// So we should put it back.
	tw.PutTimer(timer)

	return nil
}

// Tick advances the timing wheel by one tick, publishing expired timers and
// cascading from the overflow wheel on full rotations. Deferred overflow-retry
// re-insertions run outside the wheel lock.
func (tw *TimingWheel) Tick() {
	tw.mu.Lock()
	tw.tickLocked()
	// Grab any deferred overflow-retry timers under the lock, then release so
	// publishers can interleave while we re-insert. The previous implementation
	// re-inserted these inside tickLocked via addTimerLocked, holding tw.mu for
	// an O(N) critical section that blocked every concurrent AddTimer on the
	// publish path. Draining here keeps the lock hold bounded.
	retry := tw.overflowRetry
	tw.overflowRetry = nil
	tw.mu.Unlock()

	// Re-insert deferred timers individually so a single duplicate EventID
	// cannot roll back and drop the entire retry batch.
	for len(retry) > 0 {
		for _, timer := range retry {
			if err := tw.AddTimer(timer); err != nil {
				tw.PutTimer(timer)
			}
		}
		// AddTimer may have re-populated overflowRetry if the channel is still
		// saturated; loop until stable. Guard against pathological livelock by
		// bailing out (the next Tick will retry).
		tw.mu.Lock()
		next := tw.overflowRetry
		tw.overflowRetry = nil
		tw.mu.Unlock()
		if len(next) == 0 || len(next) >= len(retry) {
			// No progress — log and break to avoid a tight loop; the timers
			// remain in next and will be retried by the following Tick.
			if len(next) > 0 {
				log.Printf("[TIMING-WHEEL] WARNING: expired channel still saturated, deferring %d timers to next tick", len(next))
				tw.mu.Lock()
				tw.overflowRetry = append(tw.overflowRetry, next...)
				tw.mu.Unlock()
			}
			break
		}
		retry = next
	}
}

// tickLocked advances the wheel (must be called with lock held)
func (tw *TimingWheel) tickLocked() {
	// Get current slot
	currentSlot := int32(tw.currentTick % int64(tw.wheelSize))

	// Get all timers in current slot - reuse buffer to avoid per-tick allocation
	tw.expiredBuf = tw.expiredBuf[:0]

	// Iterate intrusive list
	curr := tw.wheel[currentSlot]
	for curr != nil {
		next := curr.next // Save next before modifying

		tw.expiredBuf = append(tw.expiredBuf, curr)
		delete(tw.timers, curr.EventID)

		// Clear links
		curr.next = nil
		curr.prev = nil

		curr = next
	}

	// Clear the slot head
	tw.wheel[currentSlot] = nil

	// Send expired timers via non-blocking send to prevent wheel stalls.
	// Use pooled slice to avoid per-tick allocation.
	if len(tw.expiredBuf) > 0 {
		expiredCopy := expiredSlicePool.Get().([]*Timer)
		expiredCopy = append(expiredCopy[:0], tw.expiredBuf...)
		select {
		case tw.expired <- expiredCopy:
		default:
			// Channel full — try once more with short yield
			select {
			case tw.expired <- expiredCopy:
			default:
				// Channel still full: defer re-insertion to overflowRetry and
				// drain it AFTER releasing tw.mu (see Tick). The previous code
				// called addTimerLocked in a loop here, which held tw.mu for an
				// O(N) critical section and blocked all publishers on the same
				// lock. Deferring keeps the lock hold to a single slice append.
				expiredSlicePool.Put(expiredCopy)
				tw.overflowRetry = append(tw.overflowRetry, tw.expiredBuf...)
			}
		}
	}

	// Advance tick
	tw.currentTick++

	// When we complete a full rotation, cascade timers from overflow wheel
	if tw.overflowWheel != nil && tw.currentTick%int64(tw.wheelSize) == 0 {
		tw.cascadeFromOverflow()
	}
}

// cascadeFromOverflow ticks the overflow wheel and brings expired timers back to this wheel
// Optimized to use bucket-based insertion instead of O(N) individual adds
func (tw *TimingWheel) cascadeFromOverflow() {
	if tw.overflowWheel == nil {
		return
	}

	// Lock overflow wheel
	tw.overflowWheel.mu.Lock()
	defer tw.overflowWheel.mu.Unlock()

	// Advance overflow wheel's tick first
	tw.overflowWheel.currentTick++
	overflowTick := tw.overflowWheel.currentTick

	// Get the slot for the current tick
	overflowSlot := int32(overflowTick % int64(tw.overflowWheel.wheelSize))

	// When the overflow wheel has completed a rotation of its own, it takes
	// timers from the level above first. Some of those are due within the
	// overflow tick that starts now and land in the slot emptied below; pulled
	// in afterwards they would sit there until the overflow wheel came round
	// again.
	if tw.overflowWheel.overflowWheel != nil &&
		overflowTick%int64(tw.overflowWheel.wheelSize) == 0 {
		tw.overflowWheel.cascadeFromOverflow()
	}

	// Get current absolute time for this wheel
	currentAbsoluteMs := tw.startTimeMs + tw.currentTick*tw.tickMs

	// Collect timers in slot-indexed buckets using pre-allocated cascade buffer.
	// Reset all bucket slices (keeping underlying arrays for reuse).
	for i := int32(0); i < tw.wheelSize; i++ {
		tw.cascadeBuf[i] = tw.cascadeBuf[i][:0]
	}
	timersBySlot := tw.cascadeBuf

	curr := tw.overflowWheel.wheel[overflowSlot]
	for curr != nil {
		next := curr.next

		// Calculate which slot this timer should go into in this wheel
		delayMs := curr.ExpirationMs - currentAbsoluteMs
		if delayMs < 0 {
			delayMs = 0
		}
		delayTicks := delayMs / tw.tickMs
		targetSlot := int32((tw.currentTick + delayTicks) % int64(tw.wheelSize))

		curr.SlotIndex = targetSlot
		timersBySlot[targetSlot] = append(timersBySlot[targetSlot], curr)

		delete(tw.overflowWheel.timers, curr.EventID)
		curr.prev = nil
		curr.next = nil

		curr = next
	}

	// Clear the overflow slot
	tw.overflowWheel.wheel[overflowSlot] = nil

	// Batch insert all timers into their target slots - O(N) total
	for slot := int32(0); slot < tw.wheelSize; slot++ {
		timers := timersBySlot[slot]
		// Prepend all timers for this slot to the existing head (if any)
		if len(timers) > 0 {
			head := tw.wheel[slot]
			// Reverse order so they end up in correct relative order (FIFO)
			for i := len(timers)/2 - 1; i >= 0; i-- {
				j := len(timers) - 1 - i
				timers[i], timers[j] = timers[j], timers[i]
			}
			// Link batch timers internally (prev/next between consecutive timers)
			for i := 1; i < len(timers); i++ {
				timers[i].next = timers[i-1]
				timers[i-1].prev = timers[i]
			}
			// Connect first timer (tail of batch) to existing slot head
			timers[0].next = head
			if head != nil {
				head.prev = timers[0]
			}
			// Set last timer (head of batch) as new slot head
			lastTimer := timers[len(timers)-1]
			lastTimer.prev = nil
			tw.wheel[slot] = lastTimer

			// Add all timers to the timers map
			for _, t := range timers {
				tw.timers[t.EventID] = t
			}
		}
	}
}

// Clear removes every timer from this wheel and the wheels above it, with
// those that have expired and were not collected yet. It returns how many.
func (tw *TimingWheel) Clear() int {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	return tw.clearLocked()
}

func (tw *TimingWheel) clearLocked() int {
	removed := len(tw.timers) + len(tw.overflowRetry)
	clear(tw.wheel)
	for _, timer := range tw.timers {
		tw.PutTimer(timer)
	}
	clear(tw.timers)
	for _, timer := range tw.overflowRetry {
		tw.PutTimer(timer)
	}
	tw.overflowRetry = nil
	for drained := false; !drained; {
		select {
		case expired := <-tw.expired:
			removed += len(expired)
			for _, timer := range expired {
				tw.PutTimer(timer)
			}
			expiredSlicePool.Put(expired)
		default:
			drained = true
		}
	}
	if tw.overflowWheel != nil {
		tw.overflowWheel.mu.Lock()
		removed += tw.overflowWheel.clearLocked()
		tw.overflowWheel.mu.Unlock()
	}
	return removed
}

// AdvanceTo advances the wheel tick-by-tick until targetTick, sleeping one
// tickMs between advances. Returns an error if targetTick is in the past.
func (tw *TimingWheel) AdvanceTo(targetTick int64) error {
	if targetTick < tw.GetCurrentTick() {
		return fmt.Errorf("cannot advance backwards")
	}

	// Tick until we reach target
	for tw.GetCurrentTick() < targetTick {
		tw.Tick()
		time.Sleep(time.Duration(tw.tickMs) * time.Millisecond)
	}

	return nil
}

// GetExpiredChannel returns the receive-only channel for expired timer batches.
// Consumers must return slices to expiredSlicePool after processing.
func (tw *TimingWheel) GetExpiredChannel() <-chan []*Timer {
	return tw.expired
}

// GetStats returns a snapshot of active timer counts and wheel configuration.
func (tw *TimingWheel) GetStats() *SchedulerStats {
	tw.mu.RLock()
	defer tw.mu.RUnlock()

	return tw.getStatsLocked()
}

// getStatsLocked returns stats without acquiring lock (caller must hold at least RLock).
// Prevents recursive RLock deadlock when accessing overflow wheel stats.
func (tw *TimingWheel) getStatsLocked() *SchedulerStats {
	activeTimers := int64(len(tw.timers))
	overflowLevel := int32(0)

	if tw.overflowWheel != nil {
		// Access overflow wheel directly — we already hold tw.mu,
		// and cascadeFromOverflow already locks overflow independently.
		tw.overflowWheel.mu.RLock()
		overflowStats := tw.overflowWheel.getStatsLocked()
		tw.overflowWheel.mu.RUnlock()
		activeTimers += overflowStats.ActiveTimers
		overflowLevel = 1 + overflowStats.OverflowLevel
	}

	return &SchedulerStats{
		ActiveTimers:  activeTimers,
		CurrentTick:   tw.currentTick,
		TickMs:        tw.tickMs,
		WheelSize:     tw.wheelSize,
		OverflowLevel: overflowLevel,
	}
}

// Close closes the timing wheel. Safe to call multiple times.
func (tw *TimingWheel) Close() {
	tw.quitOnce.Do(func() { close(tw.quit) })
	tw.mu.RLock()
	overflow := tw.overflowWheel
	tw.mu.RUnlock()
	if overflow != nil {
		overflow.Close()
	}
}

// SchedulerStats holds timing-wheel and ready-queue statistics.
type SchedulerStats struct {
	// ActiveTimers is the number of timers currently in the wheel hierarchy.
	ActiveTimers int64
	// CurrentTick is the root wheel's current tick counter.
	CurrentTick int64
	// TickMs is the root wheel tick interval in milliseconds.
	TickMs int64
	// WheelSize is the number of slots in the root wheel.
	WheelSize int32
	// OverflowLevel is the depth of overflow wheels currently allocated.
	OverflowLevel int32
	// ReadyEvents is the number of events waiting in the scheduler ready queue.
	ReadyEvents int64
}

// NewTimer creates a new heap-allocated timer (prefer TimingWheel.GetTimer).
func NewTimer(eventID int64, event *types.Event) *Timer {
	return &Timer{
		EventID:      eventID,
		Event:        event,
		ExpirationMs: event.GetScheduleTs(), // Store absolute expiration time
		CreatedTS:    time.Now().UnixMilli(),
	}
}

// GetTimer obtains a timer from the pool (or allocates one) and initializes it.
func (tw *TimingWheel) GetTimer(eventID int64, event *types.Event) *Timer {
	timer := tw.timerPool.Get().(*Timer)
	timer.EventID = eventID
	timer.Event = event
	timer.ExpirationMs = event.GetScheduleTs()
	timer.CreatedTS = time.Now().UnixMilli()
	timer.SlotIndex = -1
	timer.next = nil
	timer.prev = nil
	return timer
}

// GetTimerFast gets a timer using offset as ID with pre-sampled time.
// Use this in batch operations where time.Now() is sampled once for the entire batch.
func (tw *TimingWheel) GetTimerFast(offset int64, event *types.Event, nowMs int64) *Timer {
	timer := tw.timerPool.Get().(*Timer)
	timer.EventID = offset
	timer.Event = event
	timer.ExpirationMs = event.GetScheduleTs()
	timer.CreatedTS = nowMs
	timer.SlotIndex = -1
	timer.next = nil
	timer.prev = nil
	return timer
}

// AddTimers adds all timers or none. On error the caller still owns every
// timer and can immediately return them to the pool.
func (tw *TimingWheel) AddTimers(timers []*Timer) error {
	tw.mu.Lock()
	defer tw.mu.Unlock()

	for i, timer := range timers {
		if err := tw.addTimerLocked(timer); err != nil {
			for _, added := range timers[:i] {
				tw.removeAddedLocked(added)
			}
			return err
		}
	}
	return nil
}

// removeAddedLocked rolls back a timer added during AddTimers, locking
// overflow wheels before mutating their maps/slots. Caller holds tw.mu.
func (tw *TimingWheel) removeAddedLocked(added *Timer) bool {
	if tw.timers[added.EventID] == added {
		tw.removeTimerFromList(added)
		delete(tw.timers, added.EventID)
		added.SlotIndex = -1
		return true
	}
	if tw.overflowWheel != nil {
		overflow := tw.overflowWheel
		overflow.mu.Lock()
		removed := overflow.removeAddedLocked(added)
		overflow.mu.Unlock()
		return removed
	}
	return false
}

// GetCurrentTick returns the current tick in a thread-safe manner.
func (tw *TimingWheel) GetCurrentTick() int64 {
	tw.mu.RLock()
	defer tw.mu.RUnlock()
	return tw.currentTick
}

// PutTimer clears references and returns a timer to the pool for reuse.
func (tw *TimingWheel) PutTimer(timer *Timer) {
	timer.Event = nil
	timer.EventID = 0
	timer.next = nil
	timer.prev = nil
	tw.timerPool.Put(timer)
}

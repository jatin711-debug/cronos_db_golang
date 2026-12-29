package delivery

import (
	"container/heap"
	"time"
)

// RetryEntry is a delivery scheduled for a future retry attempt.
type RetryEntry struct {
	active  *ActiveDelivery // delivery state to re-send
	retryAt int64           // earliest retry time (Unix ms)
	index   int             // heap index maintained by container/heap
}

func (e *RetryEntry) id() string {
	if e.active == nil || e.active.Delivery == nil {
		return ""
	}
	return e.active.Delivery.DeliveryID
}

// RetryHeap is a min-heap of RetryEntry ordered by retryAt.
// It provides O(log N) push/pop and O(1) peek for the dispatcher timeout loop.
type RetryHeap struct {
	entries []*RetryEntry
	byID    map[string]*RetryEntry // by delivery ID
}

// NewRetryHeap creates a new retry heap.
func NewRetryHeap() *RetryHeap {
	h := &RetryHeap{
		entries: make([]*RetryEntry, 0),
		byID:    make(map[string]*RetryEntry),
	}
	heap.Init(h)
	return h
}

// PushEntry adds a retry entry to the heap.
func (h *RetryHeap) PushEntry(entry *RetryEntry) {
	heap.Push(h, entry)
}

// PopEntry removes and returns the earliest retry entry.
func (h *RetryHeap) PopEntry() *RetryEntry {
	if h.Len() == 0 {
		return nil
	}
	return heap.Pop(h).(*RetryEntry)
}

// Peek returns the earliest retry entry without removing it.
func (h *RetryHeap) Peek() *RetryEntry {
	if h.Len() == 0 {
		return nil
	}
	return h.entries[0]
}

// Due returns all entries with retryAt <= now, removing them from the heap.
func (h *RetryHeap) Due(now int64) []*RetryEntry {
	var due []*RetryEntry
	for {
		entry := h.Peek()
		if entry == nil || entry.retryAt > now {
			break
		}
		due = append(due, h.PopEntry())
	}
	return due
}

// Find returns the delivery with that ID, or nil.
func (h *RetryHeap) Find(deliveryID string) *ActiveDelivery {
	if entry := h.byID[deliveryID]; entry != nil {
		return entry.active
	}
	return nil
}

// Take removes and returns the delivery with that ID, or nil.
func (h *RetryHeap) Take(deliveryID string) *ActiveDelivery {
	entry := h.byID[deliveryID]
	if entry == nil {
		return nil
	}
	heap.Remove(h, entry.index)
	return entry.active
}

func (h *RetryHeap) forget(entry *RetryEntry) {
	if id := entry.id(); h.byID[id] == entry {
		delete(h.byID, id)
	}
}

// Remove takes out the entries whose delivery match selects and returns them.
func (h *RetryHeap) Remove(match func(*ActiveDelivery) bool) []*RetryEntry {
	var removed []*RetryEntry
	kept := h.entries[:0]
	for _, entry := range h.entries {
		if match(entry.active) {
			entry.index = -1
			h.forget(entry)
			removed = append(removed, entry)
		} else {
			kept = append(kept, entry)
		}
	}
	if len(removed) == 0 {
		return nil
	}
	clear(h.entries[len(kept):])
	h.entries = kept
	for i, entry := range h.entries {
		entry.index = i
	}
	heap.Init(h)
	return removed
}

// Len returns the number of entries in the heap.
func (h *RetryHeap) Len() int {
	return len(h.entries)
}

// --- heap.Interface implementation ---

func (h *RetryHeap) Less(i, j int) bool {
	return h.entries[i].retryAt < h.entries[j].retryAt
}

func (h *RetryHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.entries[i].index = i
	h.entries[j].index = j
}

// Push implements heap.Interface. Do not call directly; use PushEntry.
func (h *RetryHeap) Push(x interface{}) {
	n := len(h.entries)
	entry := x.(*RetryEntry)
	entry.index = n
	h.entries = append(h.entries, entry)
	h.byID[entry.id()] = entry
}

// Pop implements heap.Interface. Do not call directly; use PopEntry.
func (h *RetryHeap) Pop() interface{} {
	old := h.entries
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil // avoid memory leak
	entry.index = -1
	h.entries = old[:n-1]
	h.forget(entry)
	return entry
}

// NewRetryEntry creates a retry entry with the given backoff duration.
func NewRetryEntry(active *ActiveDelivery, backoff time.Duration) *RetryEntry {
	return &RetryEntry{
		active:  active,
		retryAt: time.Now().UnixMilli() + backoff.Milliseconds(),
	}
}

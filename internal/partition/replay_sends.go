package partition

import (
	"sync"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// replaySends knows which events are being written to a replay reader at the
// moment. A lifecycle command waits for the writes of the event it changes,
// and only for those.
//
// Replay sends events that are not due yet, so unlike a live delivery (see
// delivery.Dispatcher.Delivering) its event can still be changed, and a change
// must not be acknowledged between the look that found the event active and the
// write. The write itself takes as long as the reader does. The delivery gate
// used to be held across it: one replay reader that stopped reading held up
// every delivery, command and compaction of the partition, and its publishes.
type replaySends struct {
	mu     sync.Mutex
	active map[eventIdentity]*replaySend
}

// eventIdentity is what an event keeps when it is rescheduled or moved: the
// offset and term it was first written with.
type eventIdentity struct{ offset, term int64 }

func identityOf(root *types.EventReference) eventIdentity {
	return eventIdentity{offset: root.GetOffset(), term: root.GetTerm()}
}

type replaySend struct {
	readers int
	done    chan struct{} // closed when the last of them is through
}

// begin notes that an event is being sent. The caller holds the partition's
// delivery gate for reading and calls end when the write is over.
func (r *replaySends) begin(event eventIdentity) (end func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	send := r.active[event]
	if send == nil {
		if r.active == nil {
			r.active = make(map[eventIdentity]*replaySend)
		}
		send = &replaySend{done: make(chan struct{})}
		r.active[event] = send
	}
	send.readers++
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if send.readers--; send.readers == 0 {
			delete(r.active, event)
			close(send.done)
		}
	}
}

// inProgress returns nil when an event is not being sent, and otherwise a
// channel that is closed when it no longer is. A caller that holds the
// delivery gate for writing knows that no new send begins.
func (r *replaySends) inProgress(event eventIdentity) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if send := r.active[event]; send != nil {
		return send.done
	}
	return nil
}

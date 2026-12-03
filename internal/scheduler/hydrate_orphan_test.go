package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

type stubOrphanReader struct {
	firstOffset int64
	events      map[int64]*types.Event
}

func (r *stubOrphanReader) GetFirstOffset() int64 { return r.firstOffset }

func (r *stubOrphanReader) ReadEvent(offset int64) (*types.Event, error) {
	if ev, ok := r.events[offset]; ok {
		return ev, nil
	}
	return nil, fmt.Errorf("event at offset %d not found", offset)
}

func TestHydratorRemovesOrphanedColdEntriesWithoutBlockingLaterEvents(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UnixMilli()

	// Seed 25 missing offsets (> minHydrateChunk=16) earlier than 5 valid events
	// so head-of-line blocking would starve every real event unless orphans are deleted.
	reader := &stubOrphanReader{
		firstOffset: 100,
		events:      make(map[int64]*types.Event),
	}
	s, err := NewScheduler(dir, 0, 10, 64, 1, reader, nil)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	defer s.Stop()

	// 15 offsets below firstOffset + 10 offsets missing from the reader above firstOffset.
	for i := int64(1); i <= 15; i++ {
		if err := s.coldStore.Store(i, now+i); err != nil {
			t.Fatalf("store below-floor orphan %d: %v", i, err)
		}
	}
	for i := int64(101); i <= 110; i++ {
		if err := s.coldStore.Store(i, now+20+i); err != nil {
			t.Fatalf("store missing orphan %d: %v", i, err)
		}
	}

	// 5 real events scheduled slightly later within the hot window.
	for i := int64(200); i < 205; i++ {
		schedTS := now + 5000 + i
		reader.events[i] = &types.Event{
			Offset:     i,
			Topic:      "orders",
			MessageId:  fmt.Sprintf("msg-%d", i),
			ScheduleTs: schedTS,
			Payload:    []byte("ok"),
		}
		if err := s.coldStore.Store(i, schedTS); err != nil {
			t.Fatalf("store live event %d: %v", i, err)
		}
	}

	took := s.hydrate()
	if took != 5 {
		t.Fatalf("expected 5 live events hydrated after removing 25 orphans, got %d", took)
	}
	if got := s.GetColdStoreCount(); got != 0 {
		t.Fatalf("expected cold store empty after pass, got %d", got)
	}
	if got := s.GetTimingWheelDepth(); got != 5 {
		t.Fatalf("expected 5 active timers in wheel, got %d", got)
	}
}

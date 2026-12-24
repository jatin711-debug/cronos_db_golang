package delivery

import (
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func TestDeadLetterQueue_Add(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	defer dlq.Close()

	event := makeDLQEvent(0, "test-msg", "test-topic")
	err = dlq.Add(event, "delivery-1", 3, "timeout error", "subscriber-1")
	if err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	if dlq.Count() != 1 {
		t.Errorf("expected count 1, got %d", dlq.Count())
	}
}

func TestDeadLetterQueue_Get(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	defer dlq.Close()

	// Add 3 entries
	for i := 0; i < 3; i++ {
		event := makeDLQEvent(int64(i), "msg", "topic")
		dlq.Add(event, "delivery-"+string(rune('a'+i)), int32(i+1), "err", "sub")
	}

	entries := dlq.Get()
	if len(entries) != 3 {
		t.Errorf("expected 3 entries, got %d", len(entries))
	}
}

func TestDeadLetterQueue_Remove(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	defer dlq.Close()

	event := makeDLQEvent(0, "msg", "topic")
	dlq.Add(event, "delivery-1", 1, "err", "sub")

	if dlq.Count() != 1 {
		t.Fatalf("expected count 1, got %d", dlq.Count())
	}

	err = dlq.Remove("delivery-1")
	if err != nil {
		t.Fatalf("Remove failed: %v", err)
	}

	if dlq.Count() != 0 {
		t.Errorf("expected count 0, got %d", dlq.Count())
	}
}

func TestDeadLetterQueue_Remove_NotFound(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, _ := NewDeadLetterQueue(tmpDir)
	defer dlq.Close()

	err := dlq.Remove("nonexistent")
	if err == nil {
		t.Error("expected error for nonexistent delivery ID")
	}
}

// TestDeadLetterQueue_RemovePersistsAcrossRestart verifies that Remove writes a
// tombstone record so the entry is not resurrected after the DLQ is reloaded.
func TestDeadLetterQueue_RemovePersistsAcrossRestart(t *testing.T) {
	tmpDir := t.TempDir()

	dlq1, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	event := makeDLQEvent(0, "msg", "topic")
	dlq1.Add(event, "delivery-persist", 1, "err", "sub")
	if err := dlq1.Remove("delivery-persist"); err != nil {
		t.Fatalf("Remove failed: %v", err)
	}
	if err := dlq1.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	dlq2, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("reload NewDeadLetterQueue failed: %v", err)
	}
	defer dlq2.Close()

	if dlq2.Count() != 0 {
		t.Errorf("expected count 0 after reload, got %d (tombstone not respected)", dlq2.Count())
	}
}

func TestDeadLetterQueue_DeleteAll(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	defer dlq.Close()

	// Add entries
	for i := 0; i < 5; i++ {
		event := makeDLQEvent(int64(i), "msg", "topic")
		dlq.Add(event, "delivery-"+string(rune('a'+i)), 1, "err", "sub")
	}

	if n, err := dlq.DeleteAll(""); err != nil || n != 5 {
		t.Fatalf("DeleteAll removed %d entries, %v; want 5", n, err)
	}

	if dlq.Count() != 0 {
		t.Errorf("expected count 0 after clear, got %d", dlq.Count())
	}
}

func TestDeadLetterQueue_GetStats(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, err := NewDeadLetterQueue(tmpDir)
	if err != nil {
		t.Fatalf("NewDeadLetterQueue failed: %v", err)
	}
	defer dlq.Close()

	stats := dlq.GetStats()
	if stats.TotalEntries != 0 {
		t.Errorf("expected 0 total entries, got %d", stats.TotalEntries)
	}

	// Add some entries
	for i := 0; i < 3; i++ {
		event := makeDLQEvent(int64(i), "msg", "topic")
		dlq.Add(event, "delivery-"+string(rune('a'+i)), int32(i+1), "err", "sub")
	}

	stats = dlq.GetStats()
	if stats.TotalEntries != 3 {
		t.Errorf("expected 3 total entries, got %d", stats.TotalEntries)
	}
}

func TestDeadLetterQueue_DLQEntryFields(t *testing.T) {
	tmpDir := t.TempDir()

	dlq, _ := NewDeadLetterQueue(tmpDir)
	defer dlq.Close()
	event := makeDLQEvent(42, "test-msg", "test-topic")
	dlq.Add(event, "did", 5, "test error", "test-sub")

	entries := dlq.Get()
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}

	e := entries[0]
	if e.DeliveryID != "did" {
		t.Errorf("expected DeliveryID=did, got %s", e.DeliveryID)
	}
	if e.Attempts != 5 {
		t.Errorf("expected Attempts=5, got %d", e.Attempts)
	}
	if e.LastError != "test error" {
		t.Errorf("expected LastError=test error, got %s", e.LastError)
	}
	if e.Subscriber != "test-sub" {
		t.Errorf("expected Subscriber=test-sub, got %s", e.Subscriber)
	}
	if e.FailedAt <= 0 {
		t.Error("expected positive FailedAt timestamp")
	}
}

func makeDLQEvent(offset int64, msgID string, topic string) *types.Event {
	return &types.Event{
		MessageId:   msgID,
		Topic:       topic,
		Payload:     []byte("payload"),
		Offset:      offset,
		PartitionId: 0,
		ScheduleTs:  1000,
	}
}

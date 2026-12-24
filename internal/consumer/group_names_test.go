package consumer

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// mayPrune reports whether retention would let go of an event.
func mayPrune(t *testing.T, gm *GroupManager, event *types.Event) bool {
	t.Helper()
	allowed := false
	if _, err := gm.WithRetentionCheck(func(eligible func(*types.Event) bool) (int, error) {
		allowed = eligible(event)
		return 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	return allowed
}

// A group is there after a restart whatever character its name begins with.
// Names from '~' on, every name in another script than Latin among them, were
// stored and not read back: retention then knew nothing of the group and
// removed events that it had not taken.
func TestGroupsOfAnyNameSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	store, err := NewOffsetStore(dir, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	gm := NewGroupManagerWithStore(store)
	names := []string{"workers", "~tilde", "\x7f", "équipe", "日本", "\U0010ffff"}
	for _, name := range names {
		if err := gm.CreateGroup(name, "orders", []int32{0}); err != nil {
			t.Fatal(err)
		}
	}
	// One group has finished everything; the others have finished offset 0,
	// and offset 2 out of order.
	if err := gm.CommitDelivery("workers", 0, []*types.Event{orderAt(0), orderAt(1), orderAt(2)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range names[1:] {
		if err := gm.CommitDelivery(name, 0, []*types.Event{orderAt(0), orderAt(2)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := gm.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = NewOffsetStore(dir, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	gm = NewGroupManagerWithStore(store)
	defer gm.Close()
	for _, name := range names {
		if _, ok := gm.GetGroup(name); !ok {
			t.Errorf("group %q is gone after a restart", name)
		}
	}
	for _, name := range names[1:] {
		if gm.IsCompleted(name, 0, 1) || !gm.IsCompleted(name, 0, 0) || !gm.IsCompleted(name, 0, 2) {
			t.Errorf("group %q does not have the progress it had", name)
		}
	}
	if mayPrune(t, gm, orderAt(1)) {
		t.Error("retention would remove an event that five groups have not finished")
	}
}

// A commit ID is remembered over a restart whatever character it begins with.
func TestCommitIDsOfAnyNameSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	store, err := NewOffsetStore(dir, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"plain", "~tilde", "épreuve"}
	for _, id := range ids {
		if applied, err := store.CommitOffsetExactlyOnce("workers", 0, 1, id); err != nil || !applied {
			t.Fatalf("commit %q: applied=%v %v", id, applied, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = NewOffsetStore(dir, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, id := range ids {
		if _, known := store.recentCommits[id]; !known {
			t.Errorf("commit ID %q was not read back", id)
		}
	}
}

// A group record that does not decode keeps the partition from opening. It
// used to be skipped, and retention removed events the group had not taken.
func TestUndecodableGroupRecordIsRefused(t *testing.T) {
	dir := t.TempDir()
	store, err := NewOffsetStore(dir, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	gm := NewGroupManagerWithStore(store)
	if err := gm.CreateGroup("workers", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	if err := gm.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := pebble.Open(filepath.Join(dir, "consumer_offsets"), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte(groupMetaKeyPrefix+"workers"), []byte(`{"GroupID":"work`), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = NewOffsetStore(dir, 0, nil)
	if err == nil {
		store.Close()
		t.Fatal("the store opened without the group whose record is damaged")
	}
	if !strings.Contains(err.Error(), `"workers"`) {
		t.Fatalf("the error does not name the group: %v", err)
	}
}

func TestPrefixEnd(t *testing.T) {
	for prefix, want := range map[string]string{"grp:": "grp;", "a\xff": "b", "\xff": ""} {
		if got := string(prefixEnd(prefix)); got != want {
			t.Errorf("prefixEnd(%q) = %q, want %q", prefix, got, want)
		}
	}
}

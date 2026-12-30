package dedup

import (
	"fmt"
	"testing"
	"time"
)

// A store lists the accepted IDs for a range of offsets, a page at a time, and
// another takes them over with their times.
func TestRecordedIDsAreTakenOver(t *testing.T) {
	open := func(bloom bool, ttlHours int32) *Manager {
		t.Helper()
		var store DedupStore
		var err error
		if bloom {
			store, err = NewBloomPebbleStore(t.TempDir(), 0, ttlHours, 1000, 0.01, nil)
		} else {
			store, err = NewPebbleStore(t.TempDir(), 0, ttlHours, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		m := NewManager(store)
		t.Cleanup(func() { m.Close() })
		return m
	}
	const n = 3 * recordedPageKeys
	created := time.Now().Add(-time.Hour).UnixMilli()
	from := open(true, 24)
	keys, offsets, times := make([]string, n), make([]int64, n), make([]int64, n)
	for i := range n {
		keys[i], offsets[i], times[i] = Key("t", fmt.Sprintf("id-%d", i)), int64(i), created
	}
	if err := from.PutBatch(keys, offsets, times); err != nil {
		t.Fatal(err)
	}
	// 200 is not known to be accepted, and another has expired.
	if err := from.PutBatch([]string{keys[200]}, []int64{AppendedAt(200)}, []int64{created}); err != nil {
		t.Fatal(err)
	}
	keys = append(keys, Key("t", "expired"))
	if err := from.PutRecorded([]RecordedID{{Key: keys[n], Offset: 201, CreatedTS: created, ExpiresTS: time.Now().UnixMilli() - 1}}); err != nil {
		t.Fatal(err)
	}
	if err := from.SaveRecoveryPoint(RecoveryPoint{Offset: n}); err != nil {
		t.Fatal(err)
	}

	for _, bloom := range []bool{false, true} {
		t.Run(fmt.Sprintf("bloom=%v", bloom), func(t *testing.T) {
			to := open(bloom, 48)
			mine := map[int]int64{300: n + 5, 301: 7, 302: AppendedAt(302), 303: AppendedAt(n + 6)}
			for i, offset := range mine {
				if err := to.PutBatch([]string{keys[i]}, []int64{offset}, []int64{created}); err != nil {
					t.Fatal(err)
				}
			}
			pages, listed, after := 0, 0, ""
			expires := make(map[int64]int64)
			for {
				ids, last, err := from.Recorded(after, 100, n-100)
				if err != nil {
					t.Fatal(err)
				}
				pages++
				listed += len(ids)
				for _, id := range ids {
					if id.Offset < 100 || id.Offset >= n-100 || id.CreatedTS != created || id.Offset == 200 || id.Key == keys[n] {
						t.Fatalf("listed: %+v", id)
					}
					expires[id.Offset] = id.ExpiresTS
				}
				if err := to.PutRecorded(ids); err != nil {
					t.Fatal(err)
				}
				if last == "" {
					break
				}
				after = last
			}
			if listed != n-201 || pages < 3 {
				t.Fatalf("%d IDs in %d pages, want %d in 3 at least", listed, pages, n-201)
			}
			for i, want := range map[int]int64{99: -1, 100: 100, 200: -1, n: -1, 300: n + 5, 301: 7, 302: 302, 303: n + 6, n - 101: n - 101, n - 100: -1} {
				outcome, offset, found, err := to.Outcome(keys[i])
				wantOutcome := Accepted
				if i == 303 {
					wantOutcome = Appended
				}
				if err != nil || found != (want >= 0) || (found && (offset != want || outcome != wantOutcome)) {
					t.Errorf("ID %d: outcome %v at offset %d, found %v (%v), want offset %d", i, outcome, offset, found, err, want)
				}
			}
			// They expire when they do at the replica that sent them, whose TTL is
			// another here.
			for after, checked := "", 0; ; {
				ids, last, err := to.Recorded(after, 400, 500)
				if err != nil {
					t.Fatal(err)
				}
				for _, id := range ids {
					checked++
					if id.CreatedTS != created || id.ExpiresTS != expires[id.Offset] {
						t.Fatalf("%+v expires at another time than at the sender (%d)", id, expires[id.Offset])
					}
				}
				if after = last; after == "" {
					if checked != 100 {
						t.Fatalf("%d of 100 IDs listed", checked)
					}
					break
				}
			}
		})
	}
}

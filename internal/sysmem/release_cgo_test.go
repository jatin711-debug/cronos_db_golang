//go:build linux && cgo

package sysmem

import (
	"encoding/binary"
	"math/rand/v2"
	"runtime/debug"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

// Two block caches are filled in turn, so that their blocks lie next to each
// other, and one of them is given up. How much of it the C library gives back by
// itself depends on where the blocks came to lie, so this is done a few times.
func TestReleaseFree_GivesBackWhatACacheHasFreed(t *testing.T) {
	const size = 48 << 20
	open := func() (*pebble.Cache, *pebble.DB) {
		cache := pebble.NewCache(size)
		db, err := pebble.Open(t.TempDir(), &pebble.Options{Cache: cache, Logger: quiet{}})
		if err != nil {
			t.Fatal(err)
		}
		value := make([]byte, 1000)
		random := rand.NewChaCha8([32]byte{1})
		for i := range uint32(size / 2 / len(value)) {
			_, _ = random.Read(value)
			if err := db.Set(binary.BigEndian.AppendUint32(nil, i), value, pebble.NoSync); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		return cache, db
	}
	scan := func(db *pebble.DB) *pebble.Iterator {
		iter, err := db.NewIter(nil)
		if err != nil {
			t.Fatal(err)
		}
		return iter
	}
	held := func() int64 {
		debug.FreeOSMemory()
		return int64(Measure().Anon >> 20)
	}
	for round := range 20 {
		keptCache, kept := open()
		freedCache, freed := open()
		a, b := scan(kept), scan(freed)
		for more := a.First() && b.First(); more; more = a.Next() && b.Next() {
		}
		a.Close()
		b.Close()
		freed.Close()
		freedCache.Unref()
		before := held()
		started := time.Now()
		released := ReleaseFree()
		took := time.Since(started)
		after := held()
		t.Logf("round %d: %d MiB are held, and %d MiB after the release, which took %s", round, before, after, took)
		kept.Close()
		keptCache.Unref()
		if released && before-after >= 20 {
			return
		}
	}
	t.Error("nothing is given back of the 24 MiB that a cache had")
}

type quiet struct{}

func (quiet) Infof(string, ...any)  {}
func (quiet) Errorf(string, ...any) {}
func (quiet) Fatalf(format string, args ...any) {
	panic(format)
}

package unlatch

import (
	"sync/atomic"
	"testing"
	"time"
)

// countingValidEntries is a quiescent-only helper for tests: it counts
// Valid slots across primary bins and link buckets of a table.
func countingValidEntries[K comparable, V any](t *Table[K, V]) int {
	count := 0
	for i := range t.bins {
		for s := 0; s < 3; s++ {
			if getSlotState(t.bins[i].header, s) == stateValid {
				count++
			}
		}
		linkIdx := t.bins[i].linkIdx
		for linkIdx != 0 {
			link := &t.links[linkIdx]
			for s := 0; s < 3; s++ {
				if getLinkSlotState(link.states, s) == stateValid {
					count++
				}
			}
			linkIdx = link.nextIdx
		}
	}
	return count
}

// claimSlotForUpdate finds the Valid slot holding key in m and claims
// it for update (stateUpdating), mimicking the first phase of Put's
// update path. It returns the table, bin index, and slot index.
func claimSlotForUpdate(t *testing.T, m *Map[string, int], key string) (*Table[string, int], uint64, int) {
	t.Helper()

	tbl := m.activeTable()
	hash := m.hasher(key)
	sig := uint8(hash >> 56)
	bIdx := hash & tbl.capacityMask

	for i := 0; i < 3; i++ {
		h := atomic.LoadUint64(&tbl.bins[bIdx].header)
		if getSlotState(h, i) == stateValid && getTopHash(h, i) == sig {
			ptr := (*entry[string, int])(atomic.LoadPointer(&tbl.bins[bIdx].entries[i]))
			if ptr != nil && ptr.key == key {
				claiming := setSlotState(h, i, stateUpdating)
				if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, claiming) {
					t.Fatal("setup: could not claim slot for simulated update")
				}
				return tbl, bIdx, i
			}
		}
	}
	t.Fatalf("setup: key %q not found in primary slots", key)
	return nil, 0, -1
}

// publishClaimedSlot completes a simulated update by marking the slot
// Valid again and bumping the bin version, mimicking the second phase
// of Put's update path.
func publishClaimedSlot(tbl *Table[string, int], bIdx uint64, slot int) {
	for {
		h := atomic.LoadUint64(&tbl.bins[bIdx].header)
		published := incVersion(setSlotState(h, slot, stateValid))
		if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, published) {
			break
		}
	}
}

func TestInsertMigratedDuplicateKey(t *testing.T) {
	tbl := newTable[string, int](64)
	hash := DefaultHasher[string]()("key")
	sig := uint8(hash >> 56)

	tbl.insertMigrated("key", 1, hash, sig)
	tbl.insertMigrated("key", 2, hash, sig)

	if got := countingValidEntries(tbl); got != 1 {
		t.Errorf("valid entries = %d, want exactly 1 for a duplicated migrated key", got)
	}
}

// TestDeleteWaitsForInFlightUpdate simulates a writer that has claimed
// a slot for update (stateUpdating) but has not yet published it. Delete
// of that existing key must not report "not found"; it must retry until
// the update publishes, then delete the key.
func TestDeleteWaitsForInFlightUpdate(t *testing.T) {
	m := New[string, int]()
	m.Put("key", 1)

	tbl, bIdx, slot := claimSlotForUpdate(t, m, "key")

	type result struct {
		val int
		ok  bool
	}
	done := make(chan result, 1)
	go func() {
		v, ok := m.Delete("key")
		done <- result{v, ok}
	}()

	// While the update is in flight, Delete must not return.
	select {
	case r := <-done:
		t.Fatalf("Delete returned (%d, %v) during in-flight update, want it to wait", r.val, r.ok)
	case <-time.After(50 * time.Millisecond):
	}

	publishClaimedSlot(tbl, bIdx, slot)

	select {
	case r := <-done:
		if !r.ok || r.val != 1 {
			t.Fatalf("Delete = (%d, %v), want (1, true)", r.val, r.ok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Delete did not return after update published")
	}

	if _, ok := m.Get("key"); ok {
		t.Fatal("key still present after Delete succeeded")
	}
}

// TestGetWaitsForInFlightUpdate simulates a writer that has claimed
// a slot for update (stateUpdating) but has not yet published it. Get
// of that existing key must not report "not found"; it must retry until
// the update publishes, then return the value.
func TestGetWaitsForInFlightUpdate(t *testing.T) {
	m := New[string, int]()
	m.Put("key", 1)

	tbl, bIdx, slot := claimSlotForUpdate(t, m, "key")

	type result struct {
		val int
		ok  bool
	}
	done := make(chan result, 1)
	go func() {
		v, ok := m.Get("key")
		done <- result{v, ok}
	}()

	// While the update is in flight, Get must not return.
	select {
	case r := <-done:
		t.Fatalf("Get returned (%d, %v) during in-flight update, want it to wait", r.val, r.ok)
	case <-time.After(50 * time.Millisecond):
	}

	publishClaimedSlot(tbl, bIdx, slot)

	select {
	case r := <-done:
		if !r.ok || r.val != 1 {
			t.Fatalf("Get = (%d, %v), want (1, true)", r.val, r.ok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not return after update published")
	}
}

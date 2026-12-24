package unlatch

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestDeleteWaitsForInFlightUpdate simulates a writer that has claimed
// a slot for update (stateUpdating) but has not yet published it. Delete
// of that existing key must not report "not found"; it must retry until
// the update publishes, then delete the key.
func TestDeleteWaitsForInFlightUpdate(t *testing.T) {
	m := New[string, int]()
	m.Put("key", 1)

	tbl := m.activeTable()
	hash := m.hasher("key")
	sig := uint8(hash >> 56)
	bIdx := hash & tbl.capacityMask

	// Find the Valid slot holding "key" and claim it for update,
	// mimicking the first phase of Put's update path.
	slot := -1
	var hdr uint64
	for i := 0; i < 3; i++ {
		h := atomic.LoadUint64(&tbl.bins[bIdx].header)
		if getSlotState(h, i) == stateValid && getTopHash(h, i) == sig {
			ptr := (*entry[string, int])(atomic.LoadPointer(&tbl.bins[bIdx].entries[i]))
			if ptr != nil && ptr.key == "key" {
				slot = i
				hdr = h
				break
			}
		}
	}
	if slot < 0 {
		t.Fatal("setup: key not found in primary slots")
	}
	claiming := setSlotState(hdr, slot, stateUpdating)
	if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, claiming) {
		t.Fatal("setup: could not claim slot for simulated update")
	}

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

	// Publish the update (second phase of Put's update path).
	for {
		h := atomic.LoadUint64(&tbl.bins[bIdx].header)
		published := incVersion(setSlotState(h, slot, stateValid))
		if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, published) {
			break
		}
	}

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

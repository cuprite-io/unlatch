package unlatch

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

// assertTableQuiescent is a quiescent-only helper that checks raw table
// invariants across primary bins and overflow link buckets: no bin left
// locked or migrating, no slot left in TryInsert/Updating, no Valid slot
// with a nil entry pointer (zombie slot), no out-of-bounds, mismatched-gen,
// or cyclic link indices, and no duplicate keys. It returns the count of Valid entries.
//
// Passing `go test -race` does not catch logical races in these invariants.
func assertTableQuiescent[K comparable, V any](t *testing.T, tbl *Table[K, V]) int {
	t.Helper()

	seen := make(map[K]int)
	count := 0
	visitedLinks := make(map[uint32]bool)

	for i := range tbl.bins {
		hdr := atomic.LoadUint64(&tbl.bins[i].header)
		if isLocked(hdr) {
			t.Errorf("bin[%d] left locked while quiescent (hdr=%#x)", i, hdr)
		}
		if bs := getBinState(hdr); bs != binNormal {
			t.Errorf("bin[%d] left in binState=%d while quiescent", i, bs)
		}
		for s := 0; s < 3; s++ {
			st := getSlotState(hdr, s)
			switch st {
			case stateEmpty:
			case stateValid:
				ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[i].entries[s]))
				if ptr == nil {
					t.Errorf("bin[%d] primary slot %d is stateValid with nil entry pointer", i, s)
					continue
				}
				seen[ptr.key]++
				count++
			default:
				t.Errorf("bin[%d] primary slot %d left in transient state=%d while quiescent", i, s, st)
			}
		}

		currLink := atomic.LoadUint64(&tbl.bins[i].link)
		for currLink != 0 {
			linkIdx, expectedGen := unpackLink(currLink)
			if linkIdx >= uint32(len(tbl.links)) {
				t.Errorf("bin[%d] linkIdx=%d out of bounds (len=%d)", i, linkIdx, len(tbl.links))
				break
			}
			if visitedLinks[linkIdx] {
				t.Errorf("bin[%d] link chain shares or cycles at linkIdx=%d", i, linkIdx)
				break
			}
			visitedLinks[linkIdx] = true

			link := &tbl.links[linkIdx]
			if gotGen := atomic.LoadUint32(&link.gen); gotGen != expectedGen {
				t.Errorf("bin[%d] link[%d] gen=%d, edge expects gen=%d", i, linkIdx, gotGen, expectedGen)
			}
			states := atomic.LoadUint32(&link.states)
			for s := 0; s < 3; s++ {
				st := getLinkSlotState(states, s)
				switch st {
				case stateEmpty:
				case stateValid:
					ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[s]))
					if ptr == nil {
						t.Errorf("bin[%d] link[%d] slot %d is stateValid with nil entry pointer", i, linkIdx, s)
						continue
					}
					seen[ptr.key]++
					count++
				default:
					t.Errorf("bin[%d] link[%d] slot %d left in transient state=%d while quiescent", i, linkIdx, s, st)
				}
			}
			currLink = atomic.LoadUint64(&link.next)
		}
	}

	if count != len(seen) {
		t.Errorf("raw table has %d Valid entries for %d distinct keys", count, len(seen))
		for k, c := range seen {
			if c > 1 {
				t.Errorf("raw table contains key %v %d times, want 1", k, c)
			}
		}
	}
	return count
}

// assertMapQuiescent verifies quiescent map-level state and checks that
// m.Size() matches the raw count of Valid entries in the active table.
func assertMapQuiescent[K comparable, V any](t *testing.T, m *Map[K, V]) int {
	t.Helper()

	if r := atomic.LoadUint32(&m.resizeInProgress); r != 0 {
		t.Errorf("resizeInProgress = %d while quiescent, want 0", r)
	}
	if nt := atomic.LoadPointer(&m.nextTable); nt != nil {
		t.Errorf("nextTable non-nil while quiescent")
	}
	validCount := assertTableQuiescent(t, m.activeTable())
	if size := m.Size(); size != validCount {
		t.Errorf("Size() = %d, raw table has %d Valid entries", size, validCount)
	}
	return validCount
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

	if got := assertTableQuiescent(t, tbl); got != 1 {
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
	if got := assertMapQuiescent(t, m); got != 0 {
		t.Errorf("valid entries = %d after Delete, want 0", got)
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
	if got := assertMapQuiescent(t, m); got != 1 {
		t.Errorf("valid entries = %d after Get, want 1", got)
	}
}

// TestTriggerResizeIgnoresStaleTable verifies that a goroutine delayed before
// entering triggerResize with an already-replaced table does not wedge
// resizeInProgress or publish a stale nextTable.
func TestTriggerResizeIgnoresStaleTable(t *testing.T) {
	m := New[string, int](WithCapacity(8))
	oldTbl := m.activeTable()
	m.Put("a", 1)

	m.triggerResize(oldTbl)
	curTbl := m.activeTable()
	if curTbl == oldTbl {
		t.Fatal("setup: resize did not advance active table")
	}

	m.triggerResize(oldTbl)

	if r := atomic.LoadUint32(&m.resizeInProgress); r != 0 {
		t.Errorf("resizeInProgress = %d after stale triggerResize, want 0", r)
	}
	if nt := atomic.LoadPointer(&m.nextTable); nt != nil {
		t.Errorf("nextTable non-nil after stale triggerResize")
	}
	if got := m.activeTable(); got != curTbl {
		t.Errorf("active table changed after stale triggerResize")
	}
	if got := assertMapQuiescent(t, m); got != 1 {
		t.Errorf("valid entries = %d, want 1", got)
	}
}

// TestHelpResizeIgnoresStaleTable verifies that helpResize with an old table
// will not pair that table with a newer resize's nextTable.
func TestHelpResizeIgnoresStaleTable(t *testing.T) {
	m := New[string, int](WithCapacity(8))
	oldTbl := m.activeTable()
	m.Put("a", 1)

	m.triggerResize(oldTbl)
	curTbl := m.activeTable()
	if curTbl == oldTbl {
		t.Fatal("setup: resize did not advance active table")
	}

	// Use an unstarted stale table so migrating it would advance resizeIdx and
	// overwrite m.table if helpResize ignored activeTable().
	staleTbl := newTable[string, int](len(oldTbl.bins))
	newerNext := newTable[string, int](len(curTbl.bins) * 2)
	atomic.StoreUint32(&m.resizeInProgress, 1)
	atomic.StorePointer(&m.nextTable, unsafe.Pointer(newerNext))

	m.helpResize(staleTbl, 0)

	if idx := atomic.LoadInt64(&staleTbl.resizeIdx); idx != 0 {
		t.Errorf("staleTbl.resizeIdx = %d, want 0 (helpResize should have returned early)", idx)
	}
	if got := m.activeTable(); got != curTbl {
		t.Errorf("active table changed after stale helpResize")
	}
	if got := assertTableQuiescent(t, newerNext); got != 0 {
		t.Errorf("newerNext received %d entries from stale helpResize, want 0", got)
	}

	atomic.StorePointer(&m.nextTable, nil)
	atomic.StoreUint32(&m.resizeInProgress, 0)
	if got := assertMapQuiescent(t, m); got != 1 {
		t.Errorf("valid entries = %d, want 1", got)
	}
}

// TestInsertMigratedDuplicateInLinkWithEmptyPrimary verifies that
// insertMigrated does not insert a duplicate into an empty primary slot when
// the key already resides in an overflow link bucket.
func TestInsertMigratedDuplicateInLinkWithEmptyPrimary(t *testing.T) {
	const fixedHash = uint64(0xab) << 56
	const sig = uint8(fixedHash >> 56)

	m := New[string, int](
		WithCapacity(8),
		WithHasher(func(string) uint64 { return fixedHash }),
	)
	m.Put("k0", 0)
	m.Put("k1", 1)
	m.Put("k2", 2)
	m.Put("k3", 3) // overflows into link bucket
	m.Delete("k0") // frees a primary slot while k3 stays in the link bucket

	m.activeTable().insertMigrated("k3", 99, fixedHash, sig)

	if got := assertMapQuiescent(t, m); got != 3 {
		t.Errorf("valid entries = %d, want 3 (no duplicate for overflow key)", got)
	}
	if v, ok := m.Get("k3"); !ok || v != 3 {
		t.Errorf("Get(k3) = (%d, %v), want (3, true)", v, ok)
	}
}

// TestInsertMigratedConcurrentSameKey verifies idempotency and reader safety
// when multiple goroutines migrate the same key concurrently while readers
// redirect into the destination table.
func TestInsertMigratedConcurrentSameKey(t *testing.T) {
	tbl := newTable[string, int](64)
	hash := DefaultHasher[string]()("hot")
	sig := uint8(hash >> 56)

	const (
		writers = 8
		readers = 4
		iters   = 5000
	)

	var (
		badGets atomic.Int64
		wg      sync.WaitGroup
	)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				tbl.insertMigrated("hot", id, hash, sig)
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if v, ok := tbl.get("hot", hash, sig); ok && (v < 0 || v >= writers) {
					badGets.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Table.get", n)
	}
	if got := assertTableQuiescent(t, tbl); got != 1 {
		t.Errorf("valid entries = %d, want 1", got)
	}
}

// TestConcurrentLinkExhaustionResize forces every resize to come from the
// link-pool exhaustion path (never load factor): with capacity 32 (96 primary
// slots, 15 usable link buckets = 48 colliding entries) and loadFactor 1.0,
// 80 colliding keys (56 surviving after deletes) can only succeed by resizing
// 32 -> 64 -> 128 -> 256.
func TestConcurrentLinkExhaustionResize(t *testing.T) {
	const fixedHash = uint64(0x55) << 56
	m := New[string, int](
		WithCapacity(32),
		WithLoadFactor(1.0),
		WithHasher(func(string) uint64 { return fixedHash }),
	)

	const (
		workers       = 8
		keysPerWorker = 10 // 80 total colliding keys (56 live > 48 max before resize, <= 96 load limit)
	)

	var (
		badGets    atomic.Int64
		badDeletes atomic.Int64
		wg         sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < keysPerWorker; i++ {
				id := workerID*keysPerWorker + i
				k := fmt.Sprintf("collide-%d", id)
				v1 := id*3 + 1
				v2 := id*7 + 2

				m.Put(k, v1)
				if got, ok := m.Get(k); ok && got != v1 && got != v2 {
					badGets.Add(1)
				}
				m.Put(k, v2)
				if i%4 == 0 {
					if got, ok := m.Delete(k); ok && got != v1 && got != v2 {
						badDeletes.Add(1)
					}
				}
			}
		}(w)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("TestConcurrentLinkExhaustionResize timed out")
	}

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Get", n)
	}
	if n := badDeletes.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Delete", n)
	}

	tbl := m.activeTable()
	if got := len(tbl.bins); got < 256 {
		t.Errorf("active table bins = %d, want >= 256 (link exhaustion should expand past 128)", got)
	}

	expected := 0
	for w := 0; w < workers; w++ {
		for i := 0; i < keysPerWorker; i++ {
			id := w*keysPerWorker + i
			k := fmt.Sprintf("collide-%d", id)
			v, ok := m.Get(k)
			if i%4 == 0 {
				if ok {
					t.Errorf("key %q present after Delete with value %d", k, v)
				}
				continue
			}
			expected++
			if !ok || v != id*7+2 {
				t.Errorf("Get(%q) = (%d, %v), want (%d, true)", k, v, ok, id*7+2)
			}
		}
	}
	if got := assertMapQuiescent(t, m); got != expected {
		t.Errorf("valid entries = %d, want %d", got, expected)
	}
}

// TestConcurrentLoadFactorResize exercises concurrent helpers when resizes are
// triggered via the load-factor path from a small initial capacity.
func TestConcurrentLoadFactorResize(t *testing.T) {
	m := New[int, int](WithCapacity(8), WithLoadFactor(0.50))

	const (
		workers       = 8
		keysPerWorker = 200 // 1600 distinct keys -> repeated load-factor doublings
	)

	var (
		badGets    atomic.Int64
		badDeletes atomic.Int64
		wg         sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			base := workerID * keysPerWorker
			for i := 0; i < keysPerWorker; i++ {
				k := base + i
				v1 := k*3 + 1
				v2 := k*7 + 2

				m.Put(k, v1)
				if got, ok := m.Get(k); ok && got != v1 && got != v2 {
					badGets.Add(1)
				}
				m.Put(k, v2)
				if i%4 == 0 {
					if got, ok := m.Delete(k); ok && got != v1 && got != v2 {
						badDeletes.Add(1)
					}
				}
			}
		}(w)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("TestConcurrentLoadFactorResize timed out")
	}

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Get", n)
	}
	if n := badDeletes.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Delete", n)
	}

	tbl := m.activeTable()
	if got := len(tbl.bins); got < 512 {
		t.Errorf("active table bins = %d, want >= 512 after load-factor growth", got)
	}

	expected := 0
	for w := 0; w < workers; w++ {
		base := w * keysPerWorker
		for i := 0; i < keysPerWorker; i++ {
			k := base + i
			v, ok := m.Get(k)
			if i%4 == 0 {
				if ok {
					t.Errorf("key %d present after Delete with value %d", k, v)
				}
				continue
			}
			expected++
			if !ok || v != k*7+2 {
				t.Errorf("Get(%d) = (%d, %v), want (%d, true)", k, v, ok, k*7+2)
			}
		}
	}
	if got := assertMapQuiescent(t, m); got != expected {
		t.Errorf("valid entries = %d, want %d", got, expected)
	}
}

// TestClearIsolatesPreClearCounter verifies that a delayed size counter update
// on a table orphaned by Clear (even after a preceding resize that shared the
// counter) never corrupts the new table's Size().
func TestClearIsolatesPreClearCounter(t *testing.T) {
	m := New[string, int](WithCapacity(8))
	t0 := m.activeTable()
	m.Put("a", 1)
	m.triggerResize(t0) // t1 shares t0.size

	m.Clear() // t2 gets a fresh zeroed counter

	// Simulate a delayed Put on t0 finishing its counter update after Clear.
	t0.size.add(123, 1)

	if got := m.Size(); got != 0 {
		t.Errorf("Size() = %d after delayed pre-clear counter add, want 0", got)
	}
	if got := assertMapQuiescent(t, m); got != 0 {
		t.Errorf("valid entries = %d after Clear, want 0", got)
	}
}

// TestConcurrentClearWithResize exercises concurrent Clear, Put, Get, Delete,
// and continuous resizing from a small initial capacity.
func TestConcurrentClearWithResize(t *testing.T) {
	m := New[int, int](WithCapacity(8), WithLoadFactor(0.50))

	const (
		writers      = 6
		clearers     = 2
		opsPerWorker = 400
		keySpace     = 400
	)

	var (
		badGets    atomic.Int64
		badDeletes atomic.Int64
		wg         sync.WaitGroup
	)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				k := (id*73 + i) % keySpace
				v := k*5 + 3
				m.Put(k, v)
				if got, ok := m.Get(k); ok && got != v {
					badGets.Add(1)
				}
				if i%5 == 0 {
					if got, ok := m.Delete(k); ok && got != v {
						badDeletes.Add(1)
					}
				}
			}
		}(w)
	}
	for c := 0; c < clearers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				m.Clear()
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("TestConcurrentClearWithResize timed out")
	}

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Get", n)
	}
	if n := badDeletes.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Delete", n)
	}
	assertMapQuiescent(t, m)

	m.Clear()
	if got := assertMapQuiescent(t, m); got != 0 {
		t.Errorf("valid entries = %d after final Clear, want 0", got)
	}
}

// TestResizeIgnoresSelfNextTable simulates the finalization window between
// storing m.table = newTbl and clearing m.nextTable = nil, where both fields
// temporarily point to the new table. Neither helpResize nor triggerResize
// may migrate the table into itself.
func TestResizeIgnoresSelfNextTable(t *testing.T) {
	m := New[string, int](WithCapacity(8))
	m.Put("a", 1)
	curTbl := m.activeTable()

	atomic.StoreUint32(&m.resizeInProgress, 1)
	atomic.StorePointer(&m.nextTable, unsafe.Pointer(curTbl))

	m.helpResize(curTbl, 0)
	m.triggerResize(curTbl)

	if idx := atomic.LoadInt64(&curTbl.resizeIdx); idx != 0 {
		t.Errorf("curTbl.resizeIdx = %d after self-nextTable window, want 0", idx)
	}
	if cnt := atomic.LoadInt64(&curTbl.resizeCount); cnt != 0 {
		t.Errorf("curTbl.resizeCount = %d after self-nextTable window, want 0", cnt)
	}

	atomic.StorePointer(&m.nextTable, nil)
	atomic.StoreUint32(&m.resizeInProgress, 0)
	if got := assertMapQuiescent(t, m); got != 1 {
		t.Errorf("valid entries = %d, want 1", got)
	}
}

// TestClearResetsToInitialCapacity verifies that Clear restores the rounded
// initial bin count rather than retaining the peak grown capacity.
func TestClearResetsToInitialCapacity(t *testing.T) {
	m := New[int, int](WithCapacity(10)) // rounds up to 16
	if got := len(m.activeTable().bins); got != 16 {
		t.Fatalf("initial bins = %d, want 16", got)
	}
	for i := 0; i < 200; i++ {
		m.Put(i, i)
	}
	if got := len(m.activeTable().bins); got <= 16 {
		t.Fatalf("setup: expected table to grow past 16 bins, got %d", got)
	}

	m.Clear()

	if got := len(m.activeTable().bins); got != 16 {
		t.Errorf("bins after Clear = %d, want initial rounded capacity 16", got)
	}
	if got := assertMapQuiescent(t, m); got != 0 {
		t.Errorf("valid entries after Clear = %d, want 0", got)
	}
}

// TestRangeDuringResizeSeesCapturedKeys verifies that Range continues to see
// all pre-resize keys in its captured source table even after every bin is
// migrated (DoneTransfer) and m.table swaps to a new table mid-iteration.
func TestRangeDuringResizeSeesCapturedKeys(t *testing.T) {
	m := New[int, int](WithCapacity(8), WithLoadFactor(0.90))
	const preKeys = 16
	for k := 0; k < preKeys; k++ {
		m.Put(k, k*10)
	}
	oldTbl := m.activeTable()
	if len(oldTbl.bins) != 8 {
		t.Fatalf("setup: expected 8 bins before resize, got %d", len(oldTbl.bins))
	}

	seen := make(map[int]int)
	counts := make(map[int]int)
	triggered := false
	m.Range(func(k, v int) bool {
		if !triggered {
			triggered = true
			// Force full migration and swap while Range is still scanning oldTbl.
			m.triggerResize(oldTbl)
			if m.activeTable() == oldTbl {
				t.Error("setup: triggerResize did not swap active table")
			}
			// Mutate the new table; oldTbl remains intact for this Range call.
			m.Put(999, 9990)
			m.Delete(0)
			m.Delete(1)
		}
		counts[k]++
		seen[k] = v
		return true
	})

	if !triggered {
		t.Fatal("Range did not visit any keys")
	}
	if _, ok := seen[999]; ok {
		t.Errorf("Range unexpectedly visited post-swap key 999 in captured old table")
	}
	for k := 0; k < preKeys; k++ {
		if counts[k] != 1 {
			t.Errorf("Range visited pre-resize key %d %d times, want 1", k, counts[k])
		}
		if got := seen[k]; got != k*10 {
			t.Errorf("Range saw key %d = %d, want %d", k, got, k*10)
		}
	}
	if v, ok := m.Get(999); !ok || v != 9990 {
		t.Errorf("Get(999) = (%d, %v), want (9990, true)", v, ok)
	}
	if got := assertMapQuiescent(t, m); got != preKeys-1 {
		t.Errorf("valid entries = %d, want %d", got, preKeys-1)
	}
}

// TestRangeEarlyExit verifies that Range stops immediately when f returns false.
func TestRangeEarlyExit(t *testing.T) {
	m := New[int, int]()
	for k := 0; k < 10; k++ {
		m.Put(k, k)
	}

	visited := 0
	m.Range(func(_, _ int) bool {
		visited++
		return visited < 3
	})
	if visited != 3 {
		t.Errorf("Range visited %d entries, want 3", visited)
	}
	if got := assertMapQuiescent(t, m); got != 10 {
		t.Errorf("valid entries = %d, want 10", got)
	}
}

// TestRangeCallbackReentrancy verifies that calling Get, Put, Delete, Size,
// and nested Range from inside a Range callback does not deadlock or leave
// inconsistent map state.
func TestRangeCallbackReentrancy(t *testing.T) {
	m := New[int, int]()
	for k := 0; k < 8; k++ {
		m.Put(k, k)
	}

	nestedCount := 0
	didMutate := false
	m.Range(func(k, v int) bool {
		if _, ok := m.Get(k); !ok {
			t.Errorf("Get(%d) missing during reentrant callback", k)
		}
		_ = m.Size()
		if !didMutate {
			didMutate = true
			m.Put(100, 100)
			m.Delete(k)
			m.Range(func(_, _ int) bool {
				nestedCount++
				return true
			})
		}
		return true
	})

	if !didMutate {
		t.Fatal("Range did not invoke callback")
	}
	if nestedCount == 0 {
		t.Error("nested Range did not visit any entries")
	}
	if v, ok := m.Get(100); !ok || v != 100 {
		t.Errorf("Get(100) = (%d, %v), want (100, true)", v, ok)
	}
	if got := assertMapQuiescent(t, m); got != 8 {
		t.Errorf("valid entries = %d, want 8 (8 initial - 1 deleted + 1 inserted)", got)
	}
}

// TestRangeCallbackPanicDoesNotWedgeMap verifies that a panic in the Range
// callback propagates intact and leaves the map fully usable.
func TestRangeCallbackPanicDoesNotWedgeMap(t *testing.T) {
	m := New[string, int]()
	m.Put("a", 1)
	m.Put("b", 2)

	const sentinel = "callback boom"
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		m.Range(func(_ string, _ int) bool {
			panic(sentinel)
		})
	}()

	if recovered != sentinel {
		t.Fatalf("recovered panic = %v, want %q", recovered, sentinel)
	}

	m.Put("c", 3)
	if v, ok := m.Get("c"); !ok || v != 3 {
		t.Errorf("Get(c) = (%d, %v), want (3, true)", v, ok)
	}
	if v, ok := m.Delete("a"); !ok || v != 1 {
		t.Errorf("Delete(a) = (%d, %v), want (1, true)", v, ok)
	}
	if got := assertMapQuiescent(t, m); got != 2 {
		t.Errorf("valid entries = %d, want 2", got)
	}
}

// TestGetYieldsOnLockedBinSingleP verifies that Map.Get and Table.get yield
// promptly via runtime.Gosched() under sustained bin-lock contention instead
// of spinning until Go's ~10 ms async preemption rescues the lock holder.
func TestGetYieldsOnLockedBinSingleP(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	const rounds = 5
	for _, tc := range []struct {
		name  string
		fetch func(*Map[string, int], *Table[string, int], string, uint64, uint8) (int, bool)
	}{
		{
			name: "Map.Get",
			fetch: func(m *Map[string, int], _ *Table[string, int], k string, _ uint64, _ uint8) (int, bool) {
				return m.Get(k)
			},
		},
		{
			name: "Table.get",
			fetch: func(_ *Map[string, int], tbl *Table[string, int], k string, h uint64, sig uint8) (int, bool) {
				return tbl.get(k, h, sig)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := New[string, int]()
			m.Put("key", 42)
			tbl := m.activeTable()
			hash := m.hasher("key")
			sig := uint8(hash >> 56)
			bIdx := hash & tbl.capacityMask

			type result struct {
				val int
				ok  bool
			}
			var totalYield time.Duration
			for r := 0; r < rounds; r++ {
				h := atomic.LoadUint64(&tbl.bins[bIdx].header)
				if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, setLock(h, true)) {
					t.Fatal("setup: failed to lock bin")
				}

				done := make(chan result, 1)
				go func() {
					v, ok := tc.fetch(m, tbl, "key", hash, sig)
					done <- result{v, ok}
				}()

				start := time.Now()
				runtime.Gosched()
				totalYield += time.Since(start)

				for {
					lh := atomic.LoadUint64(&tbl.bins[bIdx].header)
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, lh, setLock(lh, false)) {
						break
					}
				}

				select {
				case res := <-done:
					if !res.ok || res.val != 42 {
						t.Fatalf("round %d: got (%d, %v), want (42, true)", r, res.val, res.ok)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("round %d: %s did not return after unlock", r, tc.name)
				}
			}

			// Without Gosched, each round stalls for ~10 ms async preemption (~50 ms total).
			if totalYield > 20*time.Millisecond {
				t.Errorf("%s held single P for %v across %d locked rounds, want prompt yield", tc.name, totalYield, rounds)
			}
			if got := assertMapQuiescent(t, m); got != 1 {
				t.Errorf("valid entries = %d, want 1", got)
			}
		})
	}
}

// TestLinkBucketRecycleAcrossBins verifies that emptied overflow link buckets
// are unlinked and recycled via the free list across distinct bins, reaching
// steady-state linkNext without triggering spurious resizes.
func TestLinkBucketRecycleAcrossBins(t *testing.T) {
	// Route each key "bin-B-K" directly to bin B with a deterministic hash.
	hasher := func(k string) uint64 {
		var b, i int
		fmt.Sscanf(k, "bin-%d-%d", &b, &i)
		return (uint64(i) << 56) | uint64(b)
	}
	m := New[string, int](
		WithCapacity(32), // 15 usable link buckets
		WithLoadFactor(0.99),
		WithHasher(hasher),
	)
	initialTbl := m.activeTable()

	// Churn 4-key bursts (3 primary + 1 overflow bucket) across 30 bins x 3 rounds.
	// Without recycling, this would exhaust the 15-bucket pool and force a resize.
	for round := 0; round < 3; round++ {
		for bin := 0; bin < 30; bin++ {
			for i := 0; i < 4; i++ {
				m.Put(fmt.Sprintf("bin-%d-%d", bin, i), round*100+i)
			}
			for i := 0; i < 4; i++ {
				k := fmt.Sprintf("bin-%d-%d", bin, i)
				if v, ok := m.Delete(k); !ok || v != round*100+i {
					t.Fatalf("round %d bin %d Delete(%q) = (%d, %v), want (%d, true)", round, bin, k, v, ok, round*100+i)
				}
			}
		}
	}

	if m.activeTable() != initialTbl {
		t.Fatalf("table resized unexpectedly during cross-bin link churn (bins=%d)", len(m.activeTable().bins))
	}
	if got := atomic.LoadUint32(&initialTbl.linkNext); got != 1 {
		t.Errorf("linkNext = %d, want 1 (single recycled bucket reused across all bins)", got)
	}
	if got := assertMapQuiescent(t, m); got != 0 {
		t.Errorf("valid entries = %d, want 0", got)
	}
}

// TestLinkBucketConcurrentChurn exercises concurrent Put, Delete, Get, and
// Range across overflowing colliding bins to verify generation-guarded link
// traversal and recycling under -race.
func TestLinkBucketConcurrentChurn(t *testing.T) {
	hasher := func(k string) uint64 {
		var b, i int
		fmt.Sscanf(k, "bin-%d-%d", &b, &i)
		return (uint64(i) << 56) | uint64(b)
	}
	m := New[string, int](
		WithCapacity(32),
		WithLoadFactor(0.99),
		WithHasher(hasher),
	)

	const (
		bins     = 8
		keysPerB = 9 // 3 primary + 2 overflow buckets per bin
		workers  = 6
		readers  = 2
		iters    = 200
	)

	var (
		badGets atomic.Int64
		wg      sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for r := 0; r < iters; r++ {
				b := (id + r) % bins
				for i := 0; i < keysPerB; i++ {
					k := fmt.Sprintf("bin-%d-%d", b, i)
					m.Put(k, b*100+i)
				}
				for i := keysPerB - 1; i >= 0; i-- {
					k := fmt.Sprintf("bin-%d-%d", b, i)
					m.Delete(k)
				}
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for it := 0; it < iters*4; it++ {
				b := (id + it) % bins
				for i := 0; i < keysPerB; i++ {
					k := fmt.Sprintf("bin-%d-%d", b, i)
					if v, ok := m.Get(k); ok && v != b*100+i {
						badGets.Add(1)
					}
				}
				if it%20 == 0 {
					m.Range(func(k string, v int) bool {
						var rb, ri int
						fmt.Sscanf(k, "bin-%d-%d", &rb, &ri)
						if v != rb*100+ri {
							badGets.Add(1)
						}
						return true
					})
				}
			}
		}(r)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("TestLinkBucketConcurrentChurn timed out")
	}

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values during concurrent link churn", n)
	}
	assertMapQuiescent(t, m)
}

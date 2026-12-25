package unlatch_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cuprite-io/unlatch"
)

func TestSequentialBasic(t *testing.T) {
	m := unlatch.New[string, int]()

	// 1. Assert initial state
	if val, ok := m.Get("a"); ok || val != 0 {
		t.Fatalf("Expected key 'a' to not exist, got val=%v, ok=%v", val, ok)
	}
	if size := m.Size(); size != 0 {
		t.Fatalf("Expected size 0, got %v", size)
	}

	// 2. Put elements
	m.Put("a", 1)
	m.Put("b", 2)
	m.Put("c", 3)

	if size := m.Size(); size != 3 {
		t.Fatalf("Expected size 3, got %v", size)
	}

	// 3. Get elements
	tests := []struct {
		key      string
		expected int
		found    bool
	}{
		{"a", 1, true},
		{"b", 2, true},
		{"c", 3, true},
		{"d", 0, false},
	}

	for _, tc := range tests {
		val, ok := m.Get(tc.key)
		if ok != tc.found || val != tc.expected {
			t.Errorf("Get(%q) = (%v, %v); expected (%v, %v)", tc.key, val, ok, tc.expected, tc.found)
		}
	}

	// 4. Update elements
	m.Put("a", 10)
	val, ok := m.Get("a")
	if !ok || val != 10 {
		t.Fatalf("Expected updated value 10 for 'a', got val=%v, ok=%v", val, ok)
	}

	// 5. Delete elements
	val, ok = m.Delete("b")
	if !ok || val != 2 {
		t.Fatalf("Expected deleted value 2 for 'b', got val=%v, ok=%v", val, ok)
	}
	if size := m.Size(); size != 2 {
		t.Fatalf("Expected size 2, got %v", size)
	}

	if val, ok = m.Get("b"); ok {
		t.Fatalf("Expected 'b' to be deleted, but found val=%v", val)
	}

	// Delete non-existent key
	val, ok = m.Delete("non-existent")
	if ok || val != 0 {
		t.Fatalf("Expected delete of non-existent key to fail, got val=%v, ok=%v", val, ok)
	}
}

func TestRange(t *testing.T) {
	m := unlatch.New[string, int]()
	elements := map[string]int{
		"k1": 100,
		"k2": 200,
		"k3": 300,
	}

	for k, v := range elements {
		m.Put(k, v)
	}

	seen := make(map[string]int)
	m.Range(func(key string, value int) bool {
		seen[key] = value
		return true
	})

	if len(seen) != len(elements) {
		t.Fatalf("Range saw %d elements, expected %d", len(seen), len(elements))
	}

	for k, v := range elements {
		if seen[k] != v {
			t.Errorf("Range value mismatch for %s: got %d, expected %d", k, seen[k], v)
		}
	}
}

func TestClear(t *testing.T) {
	m := unlatch.New[string, int]()
	m.Put("a", 1)
	m.Put("b", 2)

	m.Clear()
	if size := m.Size(); size != 0 {
		t.Fatalf("Expected size 0 after Clear(), got %d", size)
	}

	if val, ok := m.Get("a"); ok {
		t.Fatalf("Expected map to be empty after Clear(), got val=%d for 'a'", val)
	}
}

// assertQuiescentInvariants verifies logical consistency once all workers
// have joined: Range visits each key at most once, Range count equals
// Size() and the distinct-key count, and Get finds every key seen by Range.
//
// Passing `go test -race` does not prove these invariants: logical races
// (duplicate entries, zombie Valid slots, size drift) remain race-detector
// clean when every individual memory access is atomic.
func assertQuiescentInvariants[K comparable, V any](t *testing.T, m *unlatch.Map[K, V]) map[K]V {
	t.Helper()

	seen := make(map[K]V)
	counts := make(map[K]int)
	total := 0
	m.Range(func(key K, val V) bool {
		counts[key]++
		seen[key] = val
		total++
		return true
	})

	if total != len(counts) {
		t.Errorf("Range visited %d total entries for %d distinct keys", total, len(counts))
		for k, c := range counts {
			if c > 1 {
				t.Errorf("Range visited key %v %d times, want 1", k, c)
			}
		}
	}
	if size := m.Size(); size != total {
		t.Errorf("Size() = %d, Range visited %d entries (%d distinct)", size, total, len(counts))
	}
	for k := range seen {
		if _, ok := m.Get(k); !ok {
			t.Errorf("Get(%v) missing after Range saw it", k)
		}
	}
	return seen
}

func TestConcurrentReadsWrites(t *testing.T) {
	m := unlatch.New[int, int](unlatch.WithCapacity(16))

	var wg sync.WaitGroup
	numWorkers := 16
	opsPerWorker := 1000

	// Concurrent Writers
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				key := workerID*opsPerWorker + j
				m.Put(key, key*2)
			}
		}(i)
	}

	// Concurrent Readers
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				// Get a key that is either not inserted yet, or inserted by workerID
				key := workerID*opsPerWorker + j
				val, ok := m.Get(key)
				if ok && val != key*2 {
					t.Errorf("Get(%d) = %d; expected %d", key, val, key*2)
				}
			}
		}(i)
	}

	wg.Wait()

	expectedSize := numWorkers * opsPerWorker
	seen := assertQuiescentInvariants(t, m)
	if len(seen) != expectedSize {
		t.Fatalf("Expected final size %d, got %d", expectedSize, len(seen))
	}

	// Verify all elements are present
	for i := 0; i < numWorkers; i++ {
		for j := 0; j < opsPerWorker; j++ {
			key := i*opsPerWorker + j
			val, ok := m.Get(key)
			if !ok || val != key*2 {
				t.Errorf("Missing key %d or wrong value, got val=%v, ok=%v", key, val, ok)
			}
		}
	}
}

func TestConcurrentResizing(t *testing.T) {
	// Start with a small capacity to force multiple resizes during operations
	m := unlatch.New[string, int](unlatch.WithCapacity(8), unlatch.WithLoadFactor(0.50))

	numKeys := 5000

	// 1. Populate initial keys
	for i := 0; i < numKeys; i++ {
		m.Put(fmt.Sprintf("key-%d", i), i)
	}

	var wg sync.WaitGroup

	// Concurrent writers updating keys, causing concurrent updates during resize/read
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numKeys; i++ {
			// Update even keys
			if i%2 == 0 {
				m.Put(fmt.Sprintf("key-%d", i), i*10)
			}
		}
	}()

	// Concurrent readers doing lookups continuously
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numKeys; i++ {
			key := fmt.Sprintf("key-%d", i)
			val, ok := m.Get(key)
			if ok {
				if i%2 == 0 {
					if val != i && val != i*10 {
						t.Errorf("Get(%s) = %d; expected %d or %d", key, val, i, i*10)
					}
				} else {
					if val != i {
						t.Errorf("Get(%s) = %d; expected %d", key, val, i)
					}
				}
			}
		}
	}()

	// Concurrent deleters removing keys concurrently (odd keys, so writers don't touch them)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numKeys; i++ {
			if i%2 != 0 && i%5 == 0 {
				m.Delete(fmt.Sprintf("key-%d", i))
			}
		}
	}()

	wg.Wait()

	// Verify quiescent invariants and that the remaining elements are intact.
	seen := assertQuiescentInvariants(t, m)
	expectedCount := 0
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		val, ok := m.Get(key)
		if i%2 != 0 && i%5 == 0 {
			if ok {
				t.Errorf("Expected key %s to be deleted, but found val=%v", key, val)
			}
		} else if i%2 == 0 {
			expectedCount++
			if !ok || val != i*10 {
				t.Errorf("Expected key %s to exist with value %d, got val=%v, ok=%v", key, i*10, val, ok)
			}
		} else {
			expectedCount++
			if !ok || val != i {
				t.Errorf("Expected key %s to exist with value %d, got val=%v, ok=%v", key, i, val, ok)
			}
		}
	}
	if len(seen) != expectedCount {
		t.Errorf("distinct key count = %d, want %d", len(seen), expectedCount)
	}
}

func TestConcurrentSameKeyNoDuplicates(t *testing.T) {
	m := unlatch.New[string, int]()

	keys := make([]string, 10)
	for i := range keys {
		keys[i] = fmt.Sprintf("hot-%d", i)
	}

	const workers = 8
	const opsPerWorker = 50000

	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				m.Put(keys[i%len(keys)], i)
			}
		}()
	}
	wg.Wait()

	seen := assertQuiescentInvariants(t, m)
	if len(seen) != len(keys) {
		t.Errorf("distinct key count = %d, want %d", len(seen), len(keys))
	}
	for _, k := range keys {
		if _, ok := seen[k]; !ok {
			t.Errorf("key %q missing from Range after concurrent puts", k)
		}
	}
}

func TestConcurrentSameKeyHammer(t *testing.T) {
	const (
		numKeys      = 10
		workers      = 8
		opsPerWorker = 200000
	)

	m := unlatch.New[string, uint64]()

	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("hot-%d", i)
	}

	encode := func(keyIdx, workerID int, seq uint64) uint64 {
		return (uint64(keyIdx+1) << 40) | (uint64(workerID+1) << 32) | seq
	}
	decode := func(val uint64) (keyIdx, workerID int, seq uint64) {
		keyIdx = int(val>>40) - 1
		workerID = int((val>>32)&0xFF) - 1
		seq = val & 0xFFFFFFFF
		return keyIdx, workerID, seq
	}

	var (
		maxSeq     [workers][numKeys]uint64
		badGets    atomic.Int64
		badDeletes atomic.Int64
		wg         sync.WaitGroup
	)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			var keySeq [numKeys]uint64
			state := uint64(workerID+1) * 0x9e3779b97f4a7c15
			for range opsPerWorker {
				// Per-worker xorshift64 avoids global rand mutex contention.
				state ^= state << 13
				state ^= state >> 7
				state ^= state << 17

				keyIdx := int(state % numKeys)
				key := keys[keyIdx]
				op := (state >> 8) % 10

				switch {
				case op < 4: // 40% Put
					keySeq[keyIdx]++
					m.Put(key, encode(keyIdx, workerID, keySeq[keyIdx]))
				case op < 8: // 40% Get
					if v, ok := m.Get(key); ok {
						gk, gw, gs := decode(v)
						if gk != keyIdx || gw < 0 || gw >= workers || gs == 0 || gs > opsPerWorker {
							badGets.Add(1)
						}
					}
				default: // 20% Delete
					if v, ok := m.Delete(key); ok {
						gk, gw, gs := decode(v)
						if gk != keyIdx || gw < 0 || gw >= workers || gs == 0 || gs > opsPerWorker {
							badDeletes.Add(1)
						}
					}
				}
			}
			maxSeq[workerID] = keySeq
		}(w)
	}
	wg.Wait()

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Get", n)
	}
	if n := badDeletes.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Delete", n)
	}

	seen := assertQuiescentInvariants(t, m)
	for i, k := range keys {
		v, ok := seen[k]
		if !ok {
			if gv, gok := m.Get(k); gok {
				t.Errorf("Get(%q) = (%#x, true), want absent after Range missed it", k, gv)
			}
			continue
		}
		if gv, gok := m.Get(k); gok && gv != v {
			t.Errorf("Get(%q) = %#x, Range saw %#x", k, gv, v)
		}
		gk, gw, gs := decode(v)
		if gk != i || gw < 0 || gw >= workers || gs == 0 || gs > maxSeq[gw][i] {
			t.Errorf("key %q holds invalid value %#x (keyIdx=%d, worker=%d, seq=%d)", k, v, gk, gw, gs)
		}
	}
}

func TestConcurrentResizeLiveness(t *testing.T) {
	// Start from a tiny capacity with a low load factor to force continuous
	// table doublings while Put, Get, and Delete run concurrently.
	m := unlatch.New[int, int](unlatch.WithCapacity(2), unlatch.WithLoadFactor(0.25))

	const (
		workers       = 8
		keysPerWorker = 600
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
				if i%3 == 0 {
					if got, ok := m.Delete(k); ok && got != v1 && got != v2 {
						badDeletes.Add(1)
					}
				}
			}
		}(w)
	}

	// Concurrent readers scanning across the growing key space during resizes.
	for w := 0; w < workers/2; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			totalKeys := workers * keysPerWorker
			for i := 0; i < keysPerWorker*2; i++ {
				k := (workerID*131 + i*17) % totalKeys
				if got, ok := m.Get(k); ok && got != k*3+1 && got != k*7+2 {
					badGets.Add(1)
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
		t.Fatal("TestConcurrentResizeLiveness timed out during continuous resizing")
	}

	if n := badGets.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Get during continuous resizing", n)
	}
	if n := badDeletes.Load(); n != 0 {
		t.Errorf("observed %d invalid values from Delete during continuous resizing", n)
	}

	seen := assertQuiescentInvariants(t, m)
	expected := 0
	for w := 0; w < workers; w++ {
		base := w * keysPerWorker
		for i := 0; i < keysPerWorker; i++ {
			k := base + i
			v, ok := seen[k]
			if i%3 == 0 {
				if ok {
					t.Errorf("key %d present after Delete with value %d", k, v)
				}
				continue
			}
			expected++
			if !ok || v != k*7+2 {
				t.Errorf("key %d = (%d, %v), want (%d, true)", k, v, ok, k*7+2)
			}
		}
	}
	if len(seen) != expected {
		t.Errorf("distinct key count = %d, want %d", len(seen), expected)
	}
}

package unlatch_test

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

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
	if size := m.Size(); size != expectedSize {
		t.Fatalf("Expected final size %d, got %d", expectedSize, size)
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

	// Verify that the remaining elements are still intact
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		val, ok := m.Get(key)
		if i%2 != 0 && i%5 == 0 {
			if ok {
				t.Errorf("Expected key %s to be deleted, but found val=%v", key, val)
			}
		} else if i%2 == 0 {
			if !ok || val != i*10 {
				t.Errorf("Expected key %s to exist with value %d, got val=%v, ok=%v", key, i*10, val, ok)
			}
		} else {
			if !ok || val != i {
				t.Errorf("Expected key %s to exist with value %d, got val=%v, ok=%v", key, i, val, ok)
			}
		}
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

	if size := m.Size(); size != len(keys) {
		t.Errorf("Size() = %d, want %d distinct keys", size, len(keys))
	}

	seen := make(map[string]int)
	total := 0
	m.Range(func(key string, _ int) bool {
		seen[key]++
		total++
		return true
	})
	if total != len(keys) {
		t.Errorf("Range visited %d entries, want %d distinct keys", total, len(keys))
	}
	for _, k := range keys {
		if seen[k] != 1 {
			t.Errorf("Range visited key %q %d times, want exactly 1", k, seen[k])
		}
		if _, ok := m.Get(k); !ok {
			t.Errorf("Get(%q) missing after concurrent puts", k)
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

	seen := make(map[string]uint64, numKeys)
	counts := make(map[string]int, numKeys)
	total := 0
	m.Range(func(key string, val uint64) bool {
		counts[key]++
		seen[key] = val
		total++
		return true
	})

	if size := m.Size(); size != total {
		t.Errorf("Size() = %d, Range visited %d entries", size, total)
	}
	if total != len(counts) {
		t.Errorf("Range visited %d total entries for %d distinct keys", total, len(counts))
	}

	for i, k := range keys {
		switch counts[k] {
		case 0:
			if v, ok := m.Get(k); ok {
				t.Errorf("Get(%q) = (%#x, true), want absent after Range missed it", k, v)
			}
		case 1:
			v, ok := m.Get(k)
			if !ok {
				t.Errorf("Get(%q) missing after Range saw it", k)
				continue
			}
			if v != seen[k] {
				t.Errorf("Get(%q) = %#x, Range saw %#x", k, v, seen[k])
			}
			gk, gw, gs := decode(v)
			if gk != i || gw < 0 || gw >= workers || gs == 0 || gs > maxSeq[gw][i] {
				t.Errorf("key %q holds invalid value %#x (keyIdx=%d, worker=%d, seq=%d)", k, v, gk, gw, gs)
			}
		default:
			t.Errorf("Range visited key %q %d times, want 0 or 1", k, counts[k])
		}
	}
}

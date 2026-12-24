package unlatch

import "testing"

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

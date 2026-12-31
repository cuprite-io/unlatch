package unlatch

import (
	"runtime"
	"sync/atomic"
	"unsafe"
)

// Get returns the value associated with key, and a boolean indicating whether the key was found.
// Reads are optimistic and execute zero writes to shared memory, retrying if a
// concurrent writer locks the bin, has a signature-matching slot in flight, or
// changes the bin version mid-read (not wait-free).
func (m *Map[K, V]) Get(key K) (V, bool) {
	hash := m.hasher(key)
	sig := uint8(hash >> 56) // high 8 bits for tophash signature

	var attempts int
	for {
		attempts++
		tbl := m.activeTable()
		bIdx := hash & tbl.capacityMask

		hdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
		binState := getBinState(hdr)

		if binState == binDoneTransfer {
			// Load nextTable, then confirm tbl is still active so we never
			// follow a nil nextTable or jump ahead to a newer resize's table.
			nextTbl := (*Table[K, V])(atomic.LoadPointer(&m.nextTable))
			if m.activeTable() != tbl {
				continue
			}
			if nextTbl != nil {
				return nextTbl.get(key, hash, sig)
			}
			continue
		}

		if isLocked(hdr) {
			// Poll briefly on initial attempts for short multi-core holds, then
			// yield so a spinning reader does not stall the lock holder until
			// async preemption (~10 ms) on few-core machines.
			if attempts < 4 {
				for i := 0; i < 10; i++ {
					if !isLocked(atomic.LoadUint64(&tbl.bins[bIdx].header)) {
						break
					}
				}
				continue
			}
			runtime.Gosched()
			continue
		}

		ver1 := getVersion(hdr)

		// Unpack states and signatures at once to avoid loop and function call overhead
		states := hdr
		st0 := states & 3
		st1 := (states >> 2) & 3
		st2 := (states >> 4) & 3

		tophashes := hdr >> 9
		sig0 := uint8(tophashes)
		sig1 := uint8(tophashes >> 8)
		sig2 := uint8(tophashes >> 16)

		// A signature-matching slot that is mid-insert (TryInsert) or
		// mid-update (Updating) is invisible to the Valid-only search
		// below, and its version is unchanged until the writer
		// publishes, so proceeding could report an existing key as
		// not found. Retry until it settles.
		if ((st0 == stateTryInsert || st0 == stateUpdating) && sig0 == sig) ||
			((st1 == stateTryInsert || st1 == stateUpdating) && sig1 == sig) ||
			((st2 == stateTryInsert || st2 == stateUpdating) && sig2 == sig) {
			backoff(attempts)
			continue
		}

		// Unrolled Slot 0
		if st0 == stateValid && sig0 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[0]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue // Raced by writer, retry outer loop
			}
		}
		// Unrolled Slot 1
		if st1 == stateValid && sig1 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[1]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue
			}
		}
		// Unrolled Slot 2
		if st2 == stateValid && sig2 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[2]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue
			}
		}

		// 2. Search overflow link buckets (unrolled checks)
		foundInLink := false
		linkStale := false
		var linkVal V
		currLink := atomic.LoadUint64(&tbl.bins[bIdx].link)
		for currLink != 0 {
			currIdx, currGen := unpackLink(currLink)
			link := &tbl.links[currIdx]
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			lStates := atomic.LoadUint32(&link.states)
			stL0 := lStates & 3
			stL1 := (lStates >> 2) & 3
			stL2 := (lStates >> 4) & 3

			if stL0 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[0]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			if stL1 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[1]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			if stL2 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[2]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			nextLink := atomic.LoadUint64(&link.next)
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			currLink = nextLink
		}
		if linkStale {
			continue
		}

		if foundInLink {
			// Verify primary bin version hasn't changed to ensure consistency
			hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
			if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
				return linkVal, true
			}
			continue // Retry outer loop
		}

		// Verify version to confirm key was not present.
		// If binState == binInTransfer, this bin is frozen with its pre-resize
		// entries still intact, so a validated miss means the key is absent
		// from both this table and its migration target.
		hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
		if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
			var zero V
			return zero, false
		}
	}
}

// get is an internal optimistic Table lookup helper that executes zero writes
// and retries under concurrent bin contention (not wait-free).
func (t *Table[K, V]) get(key K, hash uint64, sig uint8) (V, bool) {
	var attempts int
	for {
		attempts++
		bIdx := hash & t.capacityMask
		hdr := atomic.LoadUint64(&t.bins[bIdx].header)
		if isLocked(hdr) {
			if attempts < 4 {
				for i := 0; i < 10; i++ {
					if !isLocked(atomic.LoadUint64(&t.bins[bIdx].header)) {
						break
					}
				}
				continue
			}
			runtime.Gosched()
			continue
		}
		ver1 := getVersion(hdr)

		// Unpack states and signatures
		states := hdr
		st0 := states & 3
		st1 := (states >> 2) & 3
		st2 := (states >> 4) & 3

		tophashes := hdr >> 9
		sig0 := uint8(tophashes)
		sig1 := uint8(tophashes >> 8)
		sig2 := uint8(tophashes >> 16)

		// A signature-matching slot that is mid-insert (TryInsert) or
		// mid-update (Updating) is invisible to the Valid-only search
		// below, and its version is unchanged until the writer
		// publishes, so proceeding could report an existing key as
		// not found. Retry until it settles.
		if ((st0 == stateTryInsert || st0 == stateUpdating) && sig0 == sig) ||
			((st1 == stateTryInsert || st1 == stateUpdating) && sig1 == sig) ||
			((st2 == stateTryInsert || st2 == stateUpdating) && sig2 == sig) {
			backoff(attempts)
			continue
		}

		// Unrolled Slot 0
		if st0 == stateValid && sig0 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&t.bins[bIdx].entries[0]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&t.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue
			}
		}
		// Unrolled Slot 1
		if st1 == stateValid && sig1 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&t.bins[bIdx].entries[1]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&t.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue
			}
		}
		// Unrolled Slot 2
		if st2 == stateValid && sig2 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&t.bins[bIdx].entries[2]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				hdr2 := atomic.LoadUint64(&t.bins[bIdx].header)
				if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
					return val, true
				}
				continue
			}
		}

		foundInLink := false
		linkStale := false
		var linkVal V
		currLink := atomic.LoadUint64(&t.bins[bIdx].link)
		for currLink != 0 {
			currIdx, currGen := unpackLink(currLink)
			link := &t.links[currIdx]
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			lStates := atomic.LoadUint32(&link.states)
			stL0 := lStates & 3
			stL1 := (lStates >> 2) & 3
			stL2 := (lStates >> 4) & 3

			if stL0 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[0]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			if stL1 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[1]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			if stL2 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[2]))
				if ptr != nil && ptr.key == key {
					linkVal = ptr.value
					foundInLink = true
					break
				}
			}
			nextLink := atomic.LoadUint64(&link.next)
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			currLink = nextLink
		}
		if linkStale {
			continue
		}

		if foundInLink {
			hdr2 := atomic.LoadUint64(&t.bins[bIdx].header)
			if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
				return linkVal, true
			}
			continue
		}

		hdr2 := atomic.LoadUint64(&t.bins[bIdx].header)
		if getVersion(hdr2) == ver1 && !isLocked(hdr2) {
			var zero V
			return zero, false
		}
	}
}

// Put associates key with value. Uses CAS-based primary slot transitions and a
// per-bin spinlock bit for overflow links (not formally lock-free).
func (m *Map[K, V]) Put(key K, value V) {
	hash := m.hasher(key)
	sig := uint8(hash >> 56)

	var attempts int
	for {
		attempts++
		tbl := m.activeTable()
		bIdx := hash & tbl.capacityMask

		hdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
		binState := getBinState(hdr)

		if binState != binNormal {
			m.helpResize(tbl, int(bIdx))
			continue
		}

		if isLocked(hdr) {
			backoff(attempts)
			continue
		}

		// Unpack states and signatures
		states := hdr
		st0 := states & 3
		st1 := (states >> 2) & 3
		st2 := (states >> 4) & 3

		tophashes := hdr >> 9
		sig0 := uint8(tophashes)
		sig1 := uint8(tophashes >> 8)
		sig2 := uint8(tophashes >> 16)

		// A slot that could hold this key may currently be mid-insert
		// (TryInsert) or mid-update (Updating). Such a slot is invisible
		// to both the update search (needs Valid) and the insert search
		// (needs Empty), so proceeding could insert a duplicate entry
		// for the same key into another slot. Retry instead: once the
		// in-flight writer publishes, the update path will find the key.
		if ((st0 == stateTryInsert || st0 == stateUpdating) && sig0 == sig) ||
			((st1 == stateTryInsert || st1 == stateUpdating) && sig1 == sig) ||
			((st2 == stateTryInsert || st2 == stateUpdating) && sig2 == sig) {
			backoff(attempts)
			continue
		}

		// 1. Update Path (Key already exists)
		// A. Check primary slots (Unrolled)
		found := false
		if st0 == stateValid && sig0 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[0]))
			if ptr != nil && ptr.key == key {
				newHdr := setSlotState(hdr, 0, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&tbl.bins[bIdx].entries[0], unsafe.Pointer(newEnt))

					finalHdr := setSlotState(newHdr, 0, stateValid)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 0, stateValid)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					return
				}
				found = true
			}
		}
		if !found && st1 == stateValid && sig1 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[1]))
			if ptr != nil && ptr.key == key {
				newHdr := setSlotState(hdr, 1, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&tbl.bins[bIdx].entries[1], unsafe.Pointer(newEnt))

					finalHdr := setSlotState(newHdr, 1, stateValid)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 1, stateValid)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					return
				}
				found = true
			}
		}
		if !found && st2 == stateValid && sig2 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[2]))
			if ptr != nil && ptr.key == key {
				newHdr := setSlotState(hdr, 2, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&tbl.bins[bIdx].entries[2], unsafe.Pointer(newEnt))

					finalHdr := setSlotState(newHdr, 2, stateValid)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 2, stateValid)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					return
				}
				found = true
			}
		}
		if found {
			continue // Raced, retry
		}

		// B. Check links for update
		currLink := atomic.LoadUint64(&tbl.bins[bIdx].link)
		linkStale := false
		for currLink != 0 {
			currIdx, currGen := unpackLink(currLink)
			link := &tbl.links[currIdx]
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			lStates := atomic.LoadUint32(&link.states)
			stL0 := lStates & 3
			stL1 := (lStates >> 2) & 3
			stL2 := (lStates >> 4) & 3

			if stL0 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[0]))
				if ptr != nil && ptr.key == key {
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 0, stateUpdating)
						atomic.StoreUint32(&link.states, newStates)

						newEnt := &entry[K, V]{key: key, value: value}
						atomic.StorePointer(&link.entries[0], unsafe.Pointer(newEnt))

						finalStates := setLinkSlotState(newStates, 0, stateValid)
						atomic.StoreUint32(&link.states, finalStates)

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						return
					}
					found = true
					break
				}
			}
			if stL1 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[1]))
				if ptr != nil && ptr.key == key {
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 1, stateUpdating)
						atomic.StoreUint32(&link.states, newStates)

						newEnt := &entry[K, V]{key: key, value: value}
						atomic.StorePointer(&link.entries[1], unsafe.Pointer(newEnt))

						finalStates := setLinkSlotState(newStates, 1, stateValid)
						atomic.StoreUint32(&link.states, finalStates)

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						return
					}
					found = true
					break
				}
			}
			if stL2 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[2]))
				if ptr != nil && ptr.key == key {
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 2, stateUpdating)
						atomic.StoreUint32(&link.states, newStates)

						newEnt := &entry[K, V]{key: key, value: value}
						atomic.StorePointer(&link.entries[2], unsafe.Pointer(newEnt))

						finalStates := setLinkSlotState(newStates, 2, stateValid)
						atomic.StoreUint32(&link.states, finalStates)

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						return
					}
					found = true
					break
				}
			}
			nextLink := atomic.LoadUint64(&link.next)
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			currLink = nextLink
		}
		if found || linkStale {
			continue // Retry
		}

		// 2. Insert Path (Key does not exist)
		// A. Check primary slots for Empty space (Unrolled)
		inserted := false
		if st0 == stateEmpty {
			newHdr := setSlotState(hdr, 0, stateTryInsert)
			newHdr = setTopHash(newHdr, 0, sig)
			if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
				newEnt := &entry[K, V]{key: key, value: value}
				atomic.StorePointer(&tbl.bins[bIdx].entries[0], unsafe.Pointer(newEnt))

				finalHdr := setSlotState(newHdr, 0, stateValid)
				finalHdr = incVersion(finalHdr)
				if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
					for {
						currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
						targetHdr := setSlotState(currHdr, 0, stateValid)
						targetHdr = incVersion(targetHdr)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
							break
						}
					}
				}
				tbl.size.add(hash, 1)
				m.checkResize(tbl)
				return
			}
			inserted = true
		}
		if !inserted && st1 == stateEmpty {
			newHdr := setSlotState(hdr, 1, stateTryInsert)
			newHdr = setTopHash(newHdr, 1, sig)
			if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
				newEnt := &entry[K, V]{key: key, value: value}
				atomic.StorePointer(&tbl.bins[bIdx].entries[1], unsafe.Pointer(newEnt))

				finalHdr := setSlotState(newHdr, 1, stateValid)
				finalHdr = incVersion(finalHdr)
				if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
					for {
						currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
						targetHdr := setSlotState(currHdr, 1, stateValid)
						targetHdr = incVersion(targetHdr)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
							break
						}
					}
				}
				tbl.size.add(hash, 1)
				m.checkResize(tbl)
				return
			}
			inserted = true
		}
		if !inserted && st2 == stateEmpty {
			newHdr := setSlotState(hdr, 2, stateTryInsert)
			newHdr = setTopHash(newHdr, 2, sig)
			if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, newHdr) {
				newEnt := &entry[K, V]{key: key, value: value}
				atomic.StorePointer(&tbl.bins[bIdx].entries[2], unsafe.Pointer(newEnt))

				finalHdr := setSlotState(newHdr, 2, stateValid)
				finalHdr = incVersion(finalHdr)
				if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, newHdr, finalHdr) {
					for {
						currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
						targetHdr := setSlotState(currHdr, 2, stateValid)
						targetHdr = incVersion(targetHdr)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
							break
						}
					}
				}
				tbl.size.add(hash, 1)
				m.checkResize(tbl)
				return
			}
			inserted = true
		}
		if inserted {
			continue
		}

		// B. Try inserting into existing overflow link buckets
		if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
			lastIdx := uint32(0)
			currLink = atomic.LoadUint64(&tbl.bins[bIdx].link)
			for currLink != 0 {
				currIdx, _ := unpackLink(currLink)
				link := &tbl.links[currIdx]
				lStates := atomic.LoadUint32(&link.states)
				stL0 := lStates & 3
				stL1 := (lStates >> 2) & 3
				stL2 := (lStates >> 4) & 3

				if stL0 == stateEmpty {
					newStates := setLinkSlotState(lStates, 0, stateTryInsert)
					atomic.StoreUint32(&link.states, newStates)

					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&link.entries[0], unsafe.Pointer(newEnt))

					finalStates := setLinkSlotState(newStates, 0, stateValid)
					atomic.StoreUint32(&link.states, finalStates)

					for {
						h := atomic.LoadUint64(&tbl.bins[bIdx].header)
						releasedH := setLock(h, false)
						releasedH = incVersion(releasedH)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
							break
						}
					}
					tbl.size.add(hash, 1)
					return
				}
				if stL1 == stateEmpty {
					newStates := setLinkSlotState(lStates, 1, stateTryInsert)
					atomic.StoreUint32(&link.states, newStates)

					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&link.entries[1], unsafe.Pointer(newEnt))

					finalStates := setLinkSlotState(newStates, 1, stateValid)
					atomic.StoreUint32(&link.states, finalStates)

					for {
						h := atomic.LoadUint64(&tbl.bins[bIdx].header)
						releasedH := setLock(h, false)
						releasedH = incVersion(releasedH)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
							break
						}
					}
					tbl.size.add(hash, 1)
					return
				}
				if stL2 == stateEmpty {
					newStates := setLinkSlotState(lStates, 2, stateTryInsert)
					atomic.StoreUint32(&link.states, newStates)

					newEnt := &entry[K, V]{key: key, value: value}
					atomic.StorePointer(&link.entries[2], unsafe.Pointer(newEnt))

					finalStates := setLinkSlotState(newStates, 2, stateValid)
					atomic.StoreUint32(&link.states, finalStates)

					for {
						h := atomic.LoadUint64(&tbl.bins[bIdx].header)
						releasedH := setLock(h, false)
						releasedH = incVersion(releasedH)
						if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
							break
						}
					}
					tbl.size.add(hash, 1)
					return
				}
				lastIdx = currIdx
				currLink = atomic.LoadUint64(&link.next)
			}

			// C. Chain new link bucket
			newLinkIdx, newLinkGen := tbl.allocLink()
			if newLinkIdx == 0 {
				// Pool exhausted, release lock and trigger resize
				for {
					h := atomic.LoadUint64(&tbl.bins[bIdx].header)
					releasedH := setLock(h, false)
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
						break
					}
				}
				m.triggerResize(tbl)
				continue
			}

			newLink := &tbl.links[newLinkIdx]
			newEnt := &entry[K, V]{key: key, value: value}
			// Atomic stores so a preempted reader holding a prior generation
			// never triggers the race detector before checking link.gen.
			atomic.StorePointer(&newLink.entries[0], unsafe.Pointer(newEnt))
			atomic.StoreUint32(&newLink.states, setLinkSlotState(0, 0, stateValid))

			packed := packLink(newLinkIdx, newLinkGen)
			if lastIdx == 0 {
				atomic.StoreUint64(&tbl.bins[bIdx].link, packed)
			} else {
				atomic.StoreUint64(&tbl.links[lastIdx].next, packed)
			}

			for {
				h := atomic.LoadUint64(&tbl.bins[bIdx].header)
				releasedH := setLock(h, false)
				releasedH = incVersion(releasedH)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
					break
				}
			}
			tbl.size.add(hash, 1)
			return
		}
	}
}

// Delete removes the key and returns its old value and success status. Uses
// CAS-based primary slot transitions and a per-bin spinlock bit for overflow
// links (not formally lock-free).
func (m *Map[K, V]) Delete(key K) (V, bool) {
	hash := m.hasher(key)
	sig := uint8(hash >> 56)

	var attempts int
	for {
		attempts++
		tbl := m.activeTable()
		bIdx := hash & tbl.capacityMask

		hdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
		binState := getBinState(hdr)

		if binState != binNormal {
			m.helpResize(tbl, int(bIdx))
			continue
		}

		if isLocked(hdr) {
			backoff(attempts)
			continue
		}

		// Unpack states and signatures
		states := hdr
		st0 := states & 3
		st1 := (states >> 2) & 3
		st2 := (states >> 4) & 3

		tophashes := hdr >> 9
		sig0 := uint8(tophashes)
		sig1 := uint8(tophashes >> 8)
		sig2 := uint8(tophashes >> 16)

		// A signature-matching slot that is mid-insert (TryInsert) or
		// mid-update (Updating) is invisible to the search below,
		// which only recognizes Valid slots. Proceeding could report
		// an existing key as not found (its version is unchanged
		// until the writer publishes). Retry until it settles.
		if ((st0 == stateTryInsert || st0 == stateUpdating) && sig0 == sig) ||
			((st1 == stateTryInsert || st1 == stateUpdating) && sig1 == sig) ||
			((st2 == stateTryInsert || st2 == stateUpdating) && sig2 == sig) {
			backoff(attempts)
			continue
		}

		// 1. Search primary bin slots (Unrolled)
		if st0 == stateValid && sig0 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[0]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				// Two-phase delete: claim the slot with stateUpdating before
				// clearing entries[0] so a concurrent Put cannot reuse the
				// slot and have its newly published pointer wiped to nil.
				claimHdr := setSlotState(hdr, 0, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, claimHdr) {
					atomic.StorePointer(&tbl.bins[bIdx].entries[0], nil)

					finalHdr := setSlotState(claimHdr, 0, stateEmpty)
					finalHdr = setTopHash(finalHdr, 0, 0)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, claimHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 0, stateEmpty)
							targetHdr = setTopHash(targetHdr, 0, 0)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					tbl.size.add(hash, -1)
					return val, true
				}
				continue
			}
		}
		if st1 == stateValid && sig1 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[1]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				claimHdr := setSlotState(hdr, 1, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, claimHdr) {
					atomic.StorePointer(&tbl.bins[bIdx].entries[1], nil)

					finalHdr := setSlotState(claimHdr, 1, stateEmpty)
					finalHdr = setTopHash(finalHdr, 1, 0)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, claimHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 1, stateEmpty)
							targetHdr = setTopHash(targetHdr, 1, 0)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					tbl.size.add(hash, -1)
					return val, true
				}
				continue
			}
		}
		if st2 == stateValid && sig2 == sig {
			ptr := (*entry[K, V])(atomic.LoadPointer(&tbl.bins[bIdx].entries[2]))
			if ptr != nil && ptr.key == key {
				val := ptr.value
				claimHdr := setSlotState(hdr, 2, stateUpdating)
				if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, claimHdr) {
					atomic.StorePointer(&tbl.bins[bIdx].entries[2], nil)

					finalHdr := setSlotState(claimHdr, 2, stateEmpty)
					finalHdr = setTopHash(finalHdr, 2, 0)
					finalHdr = incVersion(finalHdr)
					if !atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, claimHdr, finalHdr) {
						for {
							currHdr := atomic.LoadUint64(&tbl.bins[bIdx].header)
							targetHdr := setSlotState(currHdr, 2, stateEmpty)
							targetHdr = setTopHash(targetHdr, 2, 0)
							targetHdr = incVersion(targetHdr)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, currHdr, targetHdr) {
								break
							}
						}
					}
					tbl.size.add(hash, -1)
					return val, true
				}
				continue
			}
		}

		// 2. Search overflow link slots
		currLink := atomic.LoadUint64(&tbl.bins[bIdx].link)
		prevIdx := uint32(0)
		found := false
		linkStale := false
		var deletedVal V
		for currLink != 0 {
			currIdx, currGen := unpackLink(currLink)
			link := &tbl.links[currIdx]
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			lStates := atomic.LoadUint32(&link.states)
			stL0 := lStates & 3
			stL1 := (lStates >> 2) & 3
			stL2 := (lStates >> 4) & 3

			if stL0 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[0]))
				if ptr != nil && ptr.key == key {
					deletedVal = ptr.value
					// Acquire primary bin lock
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 0, stateEmpty)
						atomic.StoreUint32(&link.states, newStates)
						atomic.StorePointer(&link.entries[0], nil)

						unlinked := false
						if newStates == 0 {
							nextLink := atomic.LoadUint64(&link.next)
							if prevIdx == 0 {
								atomic.StoreUint64(&tbl.bins[bIdx].link, nextLink)
							} else {
								atomic.StoreUint64(&tbl.links[prevIdx].next, nextLink)
							}
							unlinked = true
						}

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						if unlinked {
							tbl.freeLink(currIdx)
						}
						tbl.size.add(hash, -1)
						return deletedVal, true
					}
					found = true
					break
				}
			}
			if stL1 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[1]))
				if ptr != nil && ptr.key == key {
					deletedVal = ptr.value
					// Acquire primary bin lock
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 1, stateEmpty)
						atomic.StoreUint32(&link.states, newStates)
						atomic.StorePointer(&link.entries[1], nil)

						unlinked := false
						if newStates == 0 {
							nextLink := atomic.LoadUint64(&link.next)
							if prevIdx == 0 {
								atomic.StoreUint64(&tbl.bins[bIdx].link, nextLink)
							} else {
								atomic.StoreUint64(&tbl.links[prevIdx].next, nextLink)
							}
							unlinked = true
						}

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						if unlinked {
							tbl.freeLink(currIdx)
						}
						tbl.size.add(hash, -1)
						return deletedVal, true
					}
					found = true
					break
				}
			}
			if stL2 == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[2]))
				if ptr != nil && ptr.key == key {
					deletedVal = ptr.value
					// Acquire primary bin lock
					if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, hdr, setLock(hdr, true)) {
						newStates := setLinkSlotState(lStates, 2, stateEmpty)
						atomic.StoreUint32(&link.states, newStates)
						atomic.StorePointer(&link.entries[2], nil)

						unlinked := false
						if newStates == 0 {
							nextLink := atomic.LoadUint64(&link.next)
							if prevIdx == 0 {
								atomic.StoreUint64(&tbl.bins[bIdx].link, nextLink)
							} else {
								atomic.StoreUint64(&tbl.links[prevIdx].next, nextLink)
							}
							unlinked = true
						}

						for {
							h := atomic.LoadUint64(&tbl.bins[bIdx].header)
							releasedH := setLock(h, false)
							releasedH = incVersion(releasedH)
							if atomic.CompareAndSwapUint64(&tbl.bins[bIdx].header, h, releasedH) {
								break
							}
						}
						if unlinked {
							tbl.freeLink(currIdx)
						}
						tbl.size.add(hash, -1)
						return deletedVal, true
					}
					found = true
					break
				}
			}
			nextLink := atomic.LoadUint64(&link.next)
			if atomic.LoadUint32(&link.gen) != currGen {
				linkStale = true
				break
			}
			prevIdx = currIdx
			currLink = nextLink
		}

		if found || linkStale {
			continue // Retry lock/CAS
		}

		hdr2 := atomic.LoadUint64(&tbl.bins[bIdx].header)
		if getVersion(hdr2) == getVersion(hdr) && !isLocked(hdr2) {
			var zero V
			return zero, false
		}
	}
}

// Range calls f sequentially for each key and value present in the table
// captured at call start, stopping early if f returns false.
//
// Range is weakly consistent and has no linearizable snapshot:
//   - Iteration order is unspecified.
//   - Because migration copies entries without clearing the source table,
//     pre-resize keys in the captured table remain visible even if their bin
//     becomes InTransfer or DoneTransfer during the scan.
//   - After a resize or Clear swaps to a new table, writes made to the new
//     table are not seen by an in-progress Range, and keys deleted or cleared
//     in the new table may still be visited from the captured table.
//   - Concurrent mutations in the captured table may cause keys to be missed,
//     seen updated, or visited more than once (for example, if deleted and
//     reinserted into a later slot or overflow link of the same bin).
//   - Each bin header (and each overflow link's states word) is read once
//     without version validation or retry. A slot deleted or
//     deleted-and-reinserted between the state load and the entry pointer load
//     is safely skipped (when nil) or yields the replacement entry; this is
//     memory-safe because published entries are immutable, though logically it
//     may mix pre- and post-mutation states even within a single bin (and a
//     key moved into that slot can be visited more than once).
//   - Published entries are immutable, so yielded key/value pairs are never torn.
//   - Range holds no locks, slot claims, or resize flags while invoking f:
//     f may reentrantly call Get, Put, Delete, Size, Clear, or Range on the
//     same map (subject to the weak-consistency caveats above, including
//     observing a bin migrating mid-iteration), and panics in f propagate
//     directly without wedging the map.
func (m *Map[K, V]) Range(f func(key K, value V) bool) {
	tbl := m.activeTable()
	for i := range tbl.bins {
		b := &tbl.bins[i]
		hdr := atomic.LoadUint64(&b.header)

		for s := 0; s < 3; s++ {
			if getSlotState(hdr, s) == stateValid {
				ptr := (*entry[K, V])(atomic.LoadPointer(&b.entries[s]))
				if ptr != nil {
					k := ptr.key
					v := ptr.value
					if !f(k, v) {
						return
					}
				}
			}
		}

		currLink := atomic.LoadUint64(&b.link)
		for currLink != 0 {
			currIdx, currGen := unpackLink(currLink)
			link := &tbl.links[currIdx]
			if atomic.LoadUint32(&link.gen) != currGen {
				break
			}
			lStates := atomic.LoadUint32(&link.states)
			var buf [3]entry[K, V]
			n := 0
			for s := 0; s < 3; s++ {
				if getLinkSlotState(lStates, s) == stateValid {
					ptr := (*entry[K, V])(atomic.LoadPointer(&link.entries[s]))
					if ptr != nil {
						buf[n] = *ptr
						n++
					}
				}
			}
			nextLink := atomic.LoadUint64(&link.next)
			if atomic.LoadUint32(&link.gen) != currGen {
				break
			}
			for j := 0; j < n; j++ {
				if !f(buf[j].key, buf[j].value) {
					return
				}
			}
			currLink = nextLink
		}
	}
}

// backoff performs a highly efficient progressive spin-wait without thread sleep.
func backoff(attempts int) {
	if attempts < 4 {
		for i := 0; i < attempts*10; i++ {
			// tight active spin
		}
		return
	}
	runtime.Gosched() // yield to other goroutines
}

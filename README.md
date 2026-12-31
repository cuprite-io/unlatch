# unlatch

<p align="center">
  <b>High-concurrency mutex-free hashmap for Go.</b>
</p>

<p align="center">
  <img src="assets/mascot.png" alt="unlatch Mascot" width="300" />
</p>

<p align="center">
  <code>unlatch</code> is a highly concurrent, mutex-free hashmap for Go (not formally lock-free or wait-free), designed to improve throughput as core counts increase by avoiding a single global lock, although actual scaling depends on contention, hardware, and workload and is not linear. It offers concurrent safety while keeping read overhead low under thread contention.
</p>

> **⚠️ Experimental — not production-ready**
>
> `unlatch` is under active development. Its API and semantics may change without notice. Resize, `Clear`, `Range`, and link-pool lifecycle audits are still in progress. Do not use this library in production yet.

**Known limitations:**

- `Size()` is approximate while operations are in flight; it is exact only when the map is quiescent.
- `Clear()` is safe to run concurrently with other operations and resizes (draining bins through the resize protocol) and resets capacity back to the initial bin count so prior memory can be reclaimed (pass `WithCapacity` to `New` if you repeatedly clear and refill to a large size). Like `sync.Map.Clear`, it does not take a global snapshot across bins while in flight.
- `Range()` is weakly consistent: it scans the table captured at call start (so keys already in that table remain visible even after migration, because migration copies without erasing the source table), but it will not see writes made to the new table after a resize/`Clear` swap, may still emit keys deleted or cleared after the swap, and may miss or duplicate keys mutated concurrently in the captured table.
- Every `Put`, including updates to existing keys — allocates a new heap entry.
- Memory footprint is higher than a native Go map: bins and link buckets are padded to 64 bytes, plus one heap entry per key.

---

## ✨ Key Features

- **Optimistic Reads**: Optimistic versioned read paths execute zero memory writes and take no locks. If a concurrent writer updates the bin mid-read, the read retries until it observes a stable version, so an individual read is not guaranteed to finish within a bounded number of steps under continuous contention.
- **Mutex-Free Writes**: Uses CAS-based two-phase transitions for primary slots and a fine-grained per-bin spinlock bit for overflow link chains (no `sync.Mutex`, though not formally lock-free).
- **Cache-Line Optimized Buckets**: Bins and overflow buckets are aligned and padded to 64 bytes to minimize CPU L1 cache-line fetch overhead.
- **Cooperative Resizing**: Table migration is chunked into 64-bin strides, enabling concurrent writer threads to help migrate bins cooperatively during resizes. Resizing states are localized to prevent cross-phase race conditions.
- **Boxed Atomic Entries**: Keys and values are boxed in heap-allocated entries to enable atomic pointer swaps, preventing torn reads and satisfying Go's race detector.
- **Striped Count Counters**: Minimizes write contention when tracking map sizes by sharding size updates across multiple padded stripes.

## 📊 Performance

No performance figures are published yet. A previous comparison table has been removed because its values could not be traced to a recorded run, and the hardware, Go version, `GOMAXPROCS`, and commit they were measured on were not recorded.

Benchmarks will be re-run and published — with hardware, Go version, `GOMAXPROCS`, commit, and reproduction command stated alongside the numbers, once the methodology is fixed.

## 📦 Installation

```bash
go get github.com/cuprite-io/unlatch
```

## 🚀 Quick Start

```go
package main

import (
	"fmt"
	"github.com/cuprite-io/unlatch"
)

func main() {
	// Create a new map with default options
	m := unlatch.New[string, int]()

	// Put value
	m.Put("foo", 42)

	// Get value
	if val, ok := m.Get("foo"); ok {
		fmt.Printf("foo: %d\n", val) // Prints "foo: 42"
	}

	// Delete value
	m.Delete("foo")

	// Get size
	fmt.Printf("size: %d\n", m.Size()) // Prints "size: 0"
}
```

## ⚙️ Configuration Options

You can pass configuration options when creating a map using `unlatch.New`:

```go
// Create map with initial capacity of 1024 and 50% load factor threshold
m := unlatch.New[string, int](
	unlatch.WithCapacity(1024),
	unlatch.WithLoadFactor(0.50),
)
```

## ⚖️ Design Trade-offs & Limitations

While `unlatch` is optimized for high concurrency and low latency, its architecture makes specific deliberate engineering trade-offs:

1. **Heap Allocation on Writes (Boxed Atomic Entries)**:
   - **Trade-off**: To guarantee atomic updates, prevent torn reads on multi-word types (like `string`, `slice`, or interface types), and ensure full compliance with Go's race detector without heavyweight locks, keys and values are boxed in heap-allocated `entry` structs.
   - **Impact**: Read paths remain completely zero-allocation (`0 B/op`, `0 allocs/op`), while write paths (`Put`) allocate memory for the entry container.

2. **Memory Footprint vs. Cache-Line Alignment**:
   - **Trade-off**: Primary bins and overflow buckets are explicitly aligned and padded to 64 bytes to eliminate false sharing and ensure single-cache-line fetches during lookups.
   - **Impact**: Higher base memory consumption per slot compared to standard Go maps or tightly packed lock-based structures.

3. **Weakly Consistent Sizing (`Size()`)**:
   - **Trade-off**: Map size tracking utilizes a striped atomic counter array to prevent CPU core cache coherency bottlenecks on hot write paths.
   - **Impact**: `Size()` provides an approximate, weakly consistent count rather than a strictly synchronized, point-in-time snapshot.

4. **Link Pool Exhaustion, Chain Bounds & Cooperative Resizing**:
   - **Trade-off**: Overflow chaining uses a preallocated pool of `max(capacity/8, 16) - 1` usable link buckets (3 entries each; index 0 means none). Emptied buckets are unlinked and recycled through an ABA-free free list so cross-bin churn reaches steady state instead of leaking pool capacity.
   - **Impact**: Any single bin's chain is bounded only by the current table's link pool; exhaustion triggers a cooperative table doubling even before reaching the target load factor. For a poor or adversarial (constant/colliding) hash, doubling does **not** split colliding keys — chain length grows linearly with the colliding keys (`O(k)` scans) and the primary table grows to roughly 8× the colliding key count in mostly-empty bins. Use a seeded custom hasher via `WithHasher` for untrusted key spaces.

5. **Cooperative Resize Overhead on Writers**:
   - **Trade-off**: Resizing is decentralized and cooperative (no global mutex), chunked into 64-bin strides.
   - **Impact**: Readers do not participate in migration: migrated (`DoneTransfer`) bins redirect to the next table after confirming the source table is still active (otherwise the lookup retries on the active table), while a lookup encountering a bin mid-transfer (`InTransfer`) resolves against the frozen source bin or retries if the header changes. Concurrent writers temporarily assist in migrating bins, causing a brief latency spike for write operations during active expansion. Progress is not formally lock-free: if a goroutine stalls indefinitely or panics while holding a bin lock bit, slot claim, `resizeInProgress`, or `InTransfer` bin ownership, waiting helpers and readers hang.

## 📄 License

Apache License 2.0. See the `LICENSE` file for details.

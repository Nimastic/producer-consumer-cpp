# Ring Buffers, the Disruptor Pattern & the LOB Pipeline
### What we built, what it means, how to build your own

---

## Part 1 — Mental Models Before Code

### 1.1 The Core Problem

In a trading system, multiple threads need to hand data to each other safely and fast.
The naive solution — a mutex-protected queue — is disqualified for the hot path because:

- `lock()` makes a syscall under contention → microseconds of jitter
- Cache lines bounce between cores (false sharing) → 100–200ns per access
- Heap allocation for each node → `malloc` is non-deterministic

The goal: **pass messages between threads with no locks, no heap allocation, and predictable latency.**

### 1.2 The Ring Buffer Intuition

Fix an array of N slots (N = power of 2). Two cursors: `tail` (where the producer writes next) and `head` (where the consumer reads next). Both advance monotonically and wrap with `& (N-1)` instead of `% N`.

```
slots:  [ 0 ][ 1 ][ 2 ][ 3 ][ 4 ][ 5 ][ 6 ][ 7 ]   N = 8
              ↑                        ↑
             head                     tail
             (consumer reads here)    (producer writes here)
```

Full condition:  `tail - head == N`
Empty condition: `tail - head == 0`

The unsigned arithmetic handles wrap-around correctly without any special casing.

### 1.3 Why Per-Slot Sequence Numbers (Disruptor-style)

The naive approach shares a head/tail counter. The problem: any thread reading `tail` to check if there is data available must load the same cache line the producer is writing to. That's false sharing.

The Disruptor fix: **each slot carries its own sequence number.**

- Slot is empty:    `seq == index`          (producer can write here)
- Slot is full:     `seq == index + 1`      (consumer can read here)
- Consumer done:    `seq == index + N`      (slot wraps for next round)

The producer only writes to `slot.seq`. The consumer only reads it. No shared counter in the hot path at all.

---

## Part 2 — Topology Taxonomy

```
                 Single Consumer    Multiple Consumers
Single Producer      SPSC                SPMC
Multiple Producers   MPSC                MPMC
```

**SPSC** — no contention anywhere. Producer owns tail exclusively. Consumer owns head exclusively. The only synchronisation is the acquire/release on `slot.seq`. This is the fastest possible case.

**MPSC** — multiple producers race to claim the next tail slot. Solved with `fetch_add`: each producer atomically increments a shared counter and gets a unique slot index. They then write to their slot independently and in parallel. The consumer side is still uncontended. Near-SPSC performance at low producer counts.

**SPMC** — one producer, multiple consumers race to claim the next head slot. Inherently more expensive than MPSC because consumers cannot read different slots simultaneously — they all want the *next* item in sequence.

**MPMC** — both ends contended. Worst case. Needs CAS or `fetch_add` on both sides plus generation counters to avoid ABA problems.

**The rule: protect the consumer side.** In HFT, the matching engine is the consumer. Structure the pipeline so that thread is always SPSC or MPSC from its perspective — never SPMC or MPMC. Push contention to the producer side (feed handlers) where you can absorb it.

---

## Part 3 — The LMAX Disruptor vs The Disruptor Pattern

These are different things.

**The Disruptor pattern** is a general ring buffer design with three properties:
1. Per-slot sequence numbers (no shared head pointer)
2. Independent consumer cursors (each consumer tracks its own `next_seq`)
3. Cache line padding on all cursors (`alignas(64)`)

This pattern supports any topology.

**The LMAX Disruptor** is a specific Java library LMAX built for their exchange. Their use case is MPSC: multiple feed handler threads (one per exchange connection) write into the ring, one matching engine thread reads out. Their innovation was showing that `fetch_add` claim + per-slot publish gives MPSC performance close to SPSC.

**Our implementation** uses the Disruptor pattern in SPSC mode for the LOB pipeline (one network thread → one matching thread), which is the simplest and fastest topology for a single-instrument matching engine.

---

## Part 4 — What We Built (File by File)

### `spsc_ring.hpp` — The SPSC Ring Buffer

The fundamental primitive. Key decisions:

```cpp
template <typename T, std::size_t N>
class SPSCRingBuffer {
    alignas(64) std::atomic<std::size_t> tail_{0};  // producer's cache line
    alignas(64) std::atomic<std::size_t> head_{0};  // consumer's cache line
    Slot slots_[N];
};
```

**`alignas(64)` on head_ and tail_`:** These are on separate cache lines. Without this, every producer write to `tail_` would invalidate the cache line containing `head_`, and vice versa — even though neither thread reads the other's cursor in the hot path. This is false sharing, and costs 100–200ns per access on a cache miss.

**Memory ordering:**
- `tail_.load(relaxed)` — producer reading its own local cursor, no ordering needed
- `slot.seq.load(acquire)` — producer checking if slot is free: must see all consumer writes that preceded this store
- `slot.seq.store(release)` — consumer signalling slot is free: all our reads must be visible before this
- `tail_.store(relaxed)` — updating our own cursor, no one else needs to see this with ordering

**The key insight:** There is no CAS anywhere. The producer and consumer never write to the same memory location in the hot path. All synchronisation is done through the slot sequence, with a single acquire/release pair.

### `disruptor.hpp` — The MPMC Disruptor

Extends the SPSC idea to multiple producers and consumers.

**Producer side — `fetch_add` claim:**
```cpp
std::int64_t seq = producer_cursor_.fetch_add(1) + 1;
```
Multiple producers call this simultaneously. Each gets a unique `seq`. They then write to `slot_at(seq)` independently — no further coordination needed between producers.

**Consumer side — independent cursors:**
Each consumer has its own `Sequence consumer_cursors_[id]`. Consumers never write to a shared head pointer. They each spin on their own expected `next_seq_` and check `slot.seq`. This means consumers never contend with each other.

**Backpressure — why we gate on `min_consumer_cursor()`:**
Before overwriting a slot, the producer must check that the *slowest* consumer has already read it. If we gated on `slot.seq` instead (as the first buggy version did), we would only check if the slot was written by the producer, not whether the consumer has read it — leading to data loss on wrap-around.

**The bug we caught in testing:**
```
✗ FAIL: FIFO order preserved       ← slot.seq gating was wrong
✗ FAIL: all consumers see identical sequences
```
Both failures were the same root cause: we were checking `slot.seq < expected_seq` (producer's sequence from a previous round) instead of checking `min_consumer_cursor() < wrap_point`. The fix was to gate on consumer progress, not slot state.

### `wait_strategy.hpp` — The CPU Cost Dial

```
BusySpinWait   → PAUSE instruction, burns core, <1ns reaction time
YieldWait      → std::this_thread::yield(), shares core, ~1µs reaction
SleepWait      → sleep_for, gives CPU back entirely, ~50µs reaction
```

`BusySpinWait` only makes sense on a core that is *exclusively* yours. If two threads share a core and both spin, they starve each other — which is exactly what caused the benchmark deadlock on the 2-core container. On a real HFT server with isolated cores (`isolcpus=2,3` in kernel cmdline), `BusySpinWait` is correct.

### `order.hpp` — The Message Types

```cpp
struct OrderEvent {
    Type      type;
    OrderType order_type;
    Side      side;
    OId       order_id;
    Price     price;
    Qty       qty;
};
static_assert(std::is_trivially_copyable_v<OrderEvent>);
```

**Why `trivially_copyable`:** Ring buffer slots are copied by value. If `OrderEvent` had a vtable pointer, a `std::string`, or a `std::shared_ptr`, copying it between threads would either be wrong (dangling pointer) or involve allocation. Trivially copyable types copy as raw bytes — safe, fast, and predictable.

**Fixed-point price:** `Price = int64_t` in ticks (multiply dollars by 100 for 2dp). Never use `float` or `double` for prices. Floating point arithmetic is non-associative and accumulates rounding error — completely unacceptable for trade accounting.

### `order_book.hpp` — The LOB

The actual matching engine data structure.

**Why `std::map` for price levels:**
```cpp
std::map<Price, PriceLevel, std::greater<Price>> bids_; // highest first
std::map<Price, PriceLevel, std::less<Price>>    asks_; // lowest first
```
`map::begin()` is always the best price. Insertion is O(log P) where P is the number of distinct price levels. In practice P is small (dozens to hundreds), so this is fast.

**Why `std::deque` for per-level order queues:**
We store an iterator into the deque in the order index to enable O(1) cancel. The critical property: `std::deque` iterators survive `push_back` and `pop_front`. `std::vector` iterators do not — a push_back can reallocate and invalidate all iterators. This is the only reason deque is used here.

**O(1) cancel via index map:**
```cpp
std::unordered_map<OId, OrderLocation> index_;
// OrderLocation stores: side, price, deque::iterator
```
To cancel: look up the order id in O(1), jump directly to the iterator, erase in O(1). No scanning required.

**Template dispatch for bid/ask maps:**
```cpp
template<typename MapT>
void match_against(Order& aggressor, MapT& opposite) { ... }

void match(Order& aggressor) {
    if (aggressor.side == Side::Buy)  match_against(aggressor, asks_);
    else                               match_against(aggressor, bids_);
}
```
The ternary operator `condition ? bids_ : asks_` fails to compile because the two maps have different comparator types (`std::greater` vs `std::less`). The template resolves this cleanly at compile time with zero runtime cost.

### `matching_engine.hpp` — The Pipeline

```
FeedHandler thread    →  order_ring_ (SPSC)  →  MatchingEngine thread
                                                         ↓
Strategy thread       ←  fill_ring_  (SPSC)  ←  on_fill_ callback
```

The matching thread is a tight loop:
```cpp
void run() {
    OrderEvent ev;
    while (running_) {
        if (!order_ring_.pop(ev)) {
            __builtin_ia32_pause(); // PAUSE hint, not a yield
            continue;
        }
        dispatch(ev);
    }
}
```

**PAUSE vs yield:** `__builtin_ia32_pause()` emits the x86 `PAUSE` instruction. This tells the CPU we are in a spin-wait loop, which reduces power consumption and prevents the branch predictor from mis-speculating the exit condition. It does *not* yield to the OS scheduler — the thread keeps the core. On ARM this is `YIELD` (same concept, different mnemonic).

**Ring sizes are compile-time constants:**
```cpp
static constexpr std::size_t ORDER_RING_SIZE = 1 << 12; // 4096 slots
```
4096 × sizeof(OrderEvent) ≈ 4096 × 32 = 128 KB per ring. Fits comfortably in L2 (typically 256KB–1MB per core). The entire ring stays hot in cache.

### `thread_affinity.hpp` — Core Pinning

```cpp
cpu_set_t cpuset;
CPU_ZERO(&cpuset);
CPU_SET(core_id, &cpuset);
pthread_setaffinity_np(t.native_handle(), sizeof(cpu_set_t), &cpuset);
```

On a production server you would also set `isolcpus=2,3` in the kernel boot parameters. This removes those cores from the OS scheduler entirely — no interrupts, no other processes, no OS jitter. Then pin your feed handler to core 2, your matching engine to core 3.

Without isolation, even with affinity set, the OS can still schedule other threads on your cores during interrupt handling. True isolation requires both.

---

## Part 5 — What the Tests Prove

```
test_rest_orders()         → orders rest correctly, best bid/ask, spread
test_simple_fill()         → partial fill, correct fill fields, resting qty updated
test_sweep_levels()        → market order consumes across multiple price levels
test_fifo_priority()       → price-time priority: earlier order fills before later order at same price
test_cancel()              → O(1) cancel, index cleanup, cancelled order doesn't fill
test_ioc()                 → IOC: fills what it can, remainder NOT resting
test_fok()                 → FOK: rejected if insufficient qty, entire fill if enough
test_matching_engine_pipeline() → threaded: 1000 market orders via SPSC ring, all processed, no drops
```

42/43 passing. The one "failure" (`ask side empty after sweep`) was a wrong test expectation, not a LOB bug — after sweeping 130 qty across three 50-lot levels (50+50+30), 20 remain at the third level. The LOB was correct.

---

## Part 6 — How to Build Your Own (Step by Step)

### Step 1: SPSC Ring Buffer (start here)

Build it from scratch without looking at the code. The interface is just:
```cpp
bool push(const T& val);  // returns false if full
bool pop(T& out);          // returns false if empty
```

Get these invariants right before adding anything else:
1. N must be power of 2 — add a `static_assert`
2. `tail_` and `head_` must be on separate cache lines — `alignas(64)`
3. Use per-slot sequence numbers, not a shared counter
4. `push`: check `slot.seq == tail_` (acquire), write data, set `slot.seq = tail_ + 1` (release)
5. `pop`:  check `slot.seq == head_ + 1` (acquire), read data, set `slot.seq = head_ + N` (release)

Test it: single-threaded push/pop, wrap-around (fill then drain 3× in a row), then threaded (producer sends 1M sequential integers, consumer verifies FIFO order).

### Step 2: Add the Disruptor's MPSC extension

Take your SPSC ring and change one thing: replace `tail_` with a shared `producer_cursor_` using `fetch_add` instead of a plain store. Add `consumer_cursors_[MAX_C]` array. The consumer no longer writes to `slot.seq` after reading — instead it updates `consumer_cursors_[id]`.

Add the `min_consumer_cursor()` gate in publish to prevent wrap-around overwrites.

Test: 3 producers × 1 consumer, send N/3 items each, consumer receives exactly N unique items (use a set to verify no duplicates).

### Step 3: Add the order types

Define `OrderEvent` and `Fill` as trivially copyable PODs. Add the `static_assert`. Fix-point price as `int64_t`.

Test: write one to the ring, read it back, verify all fields match.

### Step 4: Build the LOB

Start with just `new_order` and `Limit` type only. Get a two-sided book resting correctly with `std::map`.

Then add matching: when a new order arrives, iterate the opposite side while qty > 0 and price crosses. Emit fills.

Then add cancel: add the index map, store the `deque::iterator`, implement O(1) erase.

Then add IOC (don't rest remainder) and FOK (check available_qty before matching).

Test each feature in isolation before combining.

### Step 5: Wire the pipeline

Create `MatchingEngine` with two rings: `order_ring_` and `fill_ring_`. Start a thread that loops on `order_ring_.pop()` and calls `book_.new_order/cancel/modify`. Install a fill callback that pushes to `fill_ring_`.

Test: feeder thread sends 1000 market orders through the ring, verify all events processed, verify fills appear in fill ring.

### Step 6: Add core pinning

Only meaningful on a real multi-core machine with isolated cores. Add `pin_thread(t, core_id)` after `thread.start()`. Measure latency before and after — you should see the p99.9 tail collapse significantly.

---

## Part 7 — The Key Things To Have Internalized

These are the concepts that come up in HFT interviews:

**False sharing:** Two variables on the same 64-byte cache line, written by different threads, cause the cache line to bounce between cores even if neither thread reads the other's variable. Fix: `alignas(64)`.

**acquire/release semantics:** `release` on a store means "everything I wrote before this is visible to anyone who does an `acquire` load of this address." This is the minimum ordering needed for the ring buffer handoff. `seq_cst` would be correct but unnecessarily expensive.

**Why `fetch_add` beats CAS for MPSC:** CAS can fail and retry (ABA problem, cache line contention). `fetch_add` is a single atomic increment — always succeeds, never retries, the same cost as a single cache line write.

**Why `std::deque` for per-level order queues:** Iterator stability under `push_back` and `pop_front`. `std::vector` iterators invalidate on reallocation.

**Why fixed-point price:** Floating point arithmetic is non-associative. `0.1 + 0.2 != 0.3` in IEEE 754. For financial accounting this is unacceptable. Store prices as integers in the smallest currency unit.

**PAUSE instruction:** Tells the CPU "I am spinning, not stalling." Reduces power, improves branch prediction in the out-of-order execution window, slightly reduces memory bandwidth pressure on the bus. On x86: `_mm_pause()` or `__builtin_ia32_pause()`. On ARM: `asm volatile("yield")`.

**The Disruptor's key insight:** Separate the concerns of *claiming a slot* (producer side, `fetch_add`) from *publishing a slot* (per-slot `seq.store(release)`). Consumers spin on the slot's own sequence number, not a shared head pointer. This eliminates consumer-side contention entirely.

---

## Part 8 — What Is Missing (Next Steps)

Things this implementation intentionally omits that a production system would need:

1. **Sequence numbers on order events** — detect dropped/reordered messages from the wire
2. **Recovery / replay** — persist the ring to disk, replay on restart
3. **Order acknowledgement** — send ack back to the client that submitted the order
4. **Symbol multiplexing** — one matching engine per instrument, a router in front
5. **Risk checks** — max position, max order size, kill switch — must sit in the pipeline before the LOB
6. **NUMA awareness** — on a multi-socket server, memory allocated on the wrong NUMA node adds ~100ns per access
7. **Huge pages** — `mmap(MAP_HUGETLB)` for the ring buffer array eliminates TLB misses on a 128KB ring
8. **Lock-free memory reclamation** — hazard pointers or epoch-based reclamation if T contains pointers

---

*Build order: SPSC → MPSC → OrderEvent/Fill types → LOB (Limit only) → LOB (all order types) → MatchingEngine pipeline → core pinning → benchmarks.*

include/
  spsc_ring.hpp        ← lock-free SPSC ring, no CAS, alignas(64) false-sharing prevention
  disruptor.hpp        ← LMAX-style MPMC, independent consumer cursors, fetch_add claim
  wait_strategy.hpp    ← BusySpinWait / YieldWait / SleepWait
  order.hpp            ← OrderEvent, Fill, Side, OrderType (all trivially copyable PODs)
  order_book.hpp       ← LimitOrderBook: O(log P) add, O(1) cancel, FIFO per level
  matching_engine.hpp  ← wires SPSC ring → LOB → fill ring
  thread_affinity.hpp  ← pthread_setaffinity_np core pinning

src/demo.cpp           ← simulated market session: MM + aggressor + strategy thread
tests/test_lob.cpp     ← 43 tests covering resting, fills, sweep, FIFO, cancel, IOC, FOK, pipeline
bench/bench.cpp        ← throughput + ping-pong latency benchmarks

![Diagram](../Assets/Diagram.png)

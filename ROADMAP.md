# Build roadmap — ring buffer → Disruptor → LOB pipeline
> Work through each phase in order. Don't advance until every checkbox is ticked and you can explain the reasoning aloud.

---

## Phase 1 — SPSC ring buffer

**Goal:** a working lock-free single-producer single-consumer ring buffer that you built from scratch without referring to the code.

### Understand first
- [ ] Why a mutex is disqualified on the hot path (syscall cost, cache line bounce)
- [ ] Why N must be a power of 2 and how `seq & (N-1)` replaces modulo
- [ ] What a cache line is (64 bytes on x86) and what false sharing means
- [ ] The difference between `relaxed`, `acquire`, and `release` memory ordering
- [ ] Why `seq_cst` would be correct but unnecessarily expensive here

### Build
- [ ] Define the `Slot` struct with `std::atomic<size_t> seq` and `T data`
- [ ] Add `alignas(64)` to `tail_`, `head_`, and the slot array — separately
- [ ] Implement `push`: check `slot.seq == tail_` (acquire), write data, store `seq = tail_ + 1` (release)
- [ ] Implement `pop`: check `slot.seq == head_ + 1` (acquire), read data, store `seq = head_ + N` (release)
- [ ] Add the `static_assert((N & (N-1)) == 0)` power-of-2 guard
- [ ] Add `static_assert(std::is_trivially_copyable_v<T>)`

### Test
- [ ] Single-threaded: push 4 items, pop 4 items, verify FIFO order
- [ ] Single-threaded: fill to capacity, verify push returns false, drain, refill — 3× in a row (wrap-around)
- [ ] Threaded: producer sends 1 million sequential integers, consumer verifies all received in FIFO order
- [ ] Can you explain why `head_` and `tail_` need `alignas(64)` but can share a struct with `slots_[]`?

---

## Phase 2 — Wait strategies

**Goal:** understand the CPU cost dial and when each strategy is appropriate.

### Understand first
- [ ] What the x86 `PAUSE` instruction (`__builtin_ia32_pause()`) does and why it helps a spin-wait loop
- [ ] Why `BusySpinWait` requires exclusive core ownership to be safe
- [ ] What `isolcpus=` in the kernel boot parameters does
- [ ] The latency vs CPU trade-off between BusySpinWait / YieldWait / SleepWait

### Build
- [ ] Implement `BusySpinWait` with `__builtin_ia32_pause()` (x86) / `asm volatile("yield")` (ARM)
- [ ] Implement `YieldWait` with `std::this_thread::yield()`
- [ ] Implement `SleepWait<N>` with `sleep_for(microseconds(N))`
- [ ] Make `WaitStrategy` a template parameter on your ring buffer

### Test
- [ ] Swap wait strategies in a 2-thread benchmark and observe throughput change
- [ ] Understand why BusySpinWait deadlocks when thread count > core count

---

## Phase 3 — MPSC Disruptor extension

**Goal:** extend SPSC to multiple producers using `fetch_add` claim, with independent consumer cursors.

### Understand first
- [ ] Why CAS can fail and retry (ABA problem) but `fetch_add` always succeeds
- [ ] Why independent consumer cursors eliminate consumer-side contention entirely
- [ ] Why the producer must gate on `min_consumer_cursor()` and NOT on `slot.seq` after consumer reads
- [ ] What happens if you get the gating wrong (the bug we hit: data loss on wrap-around)

### Build
- [ ] Replace `tail_` with a shared `Sequence producer_cursor_` using `fetch_add` to claim slots
- [ ] Add `Sequence consumer_cursors_[MAX_CONSUMERS]` array, each `alignas(64)`
- [ ] Consumers read from their own `next_seq_` and update `consumer_cursors_[id]` after each read
- [ ] Producers gate on `min_consumer_cursor() < wrap_point` before overwriting a slot
- [ ] Consumers spin on `slot.seq.load(acquire) < next_seq_ + 1` (producer hasn't published yet)
- [ ] Add `add_consumer()` setup method that returns a `Consumer` handle

### Test
- [ ] SPSC mode (1P × 1C): 1 million items, FIFO order preserved
- [ ] Multicast (1P × 3C): each consumer sees all N items in the same order
- [ ] MPSC (3P × 1C): consumer receives exactly N unique items, no duplicates (use `std::set` to verify)
- [ ] Can you explain the difference between the slot gating bug and the correct consumer cursor gating?

---

## Phase 4 — Order types and message primitives

**Goal:** define the POD types that flow through the ring safely.

### Understand first
- [ ] Why `trivially_copyable` is required for types stored in ring buffer slots
- [ ] Why `float`/`double` must never be used for prices (IEEE 754 non-associativity)
- [ ] What fixed-point price representation means (e.g. `int64_t` in cents, price × 100)
- [ ] What each order type does: Limit, Market, IOC (Immediate-Or-Cancel), FOK (Fill-Or-Kill)

### Build
- [ ] Define `OrderEvent` as a POD struct (type, order_type, side, order_id, price, qty)
- [ ] Add `static_assert(std::is_trivially_copyable_v<OrderEvent>)`
- [ ] Define `Fill` as a POD struct (buy_order_id, sell_order_id, price, qty, is_aggressor_buy)
- [ ] Define `Price = int64_t`, `Qty = uint32_t`, `OId = uint64_t`
- [ ] Write a `price_str(Price p, int decimals)` helper for display

### Test
- [ ] Push an `OrderEvent` into the ring, pop it, verify all fields match exactly
- [ ] Verify `sizeof(OrderEvent)` is what you expect (no hidden padding surprises)

---

## Phase 5 — Limit Order Book

**Goal:** a correct two-sided book with O(log P) add, O(1) cancel, price-time priority, and all four order types.

### Understand first
- [ ] Why `std::map<Price, PriceLevel, std::greater<>>` gives best-bid at `begin()` automatically
- [ ] Why `std::deque` and NOT `std::vector` for per-level order queues (iterator stability under push_back/pop_front)
- [ ] How the index map enables O(1) cancel (store the `deque::iterator` directly)
- [ ] Price-time priority: within a price level, earlier orders fill first (FIFO)
- [ ] What IOC means: fill what you can, silently drop the remainder (do NOT rest it)
- [ ] What FOK means: check `available_qty` before matching — reject entirely if insufficient
- [ ] Why `std::deque::erase(iterator)` is O(n) but cancel is still "O(1)" in the amortized HFT sense

### Build — core
- [ ] Define `Order { OId id; Side side; Price price; Qty qty; }`
- [ ] Define `PriceLevel { std::deque<Order> orders; Qty total_qty; }` with `add()` and `fill_front()`
- [ ] Define `OrderLocation { Side side; Price price; std::deque<Order>::iterator it; }`
- [ ] Create `bids_` as `std::map<Price, PriceLevel, std::greater<Price>>`
- [ ] Create `asks_` as `std::map<Price, PriceLevel, std::less<Price>>`
- [ ] Create `index_` as `std::unordered_map<OId, OrderLocation>`

### Build — matching
- [ ] Implement `match_against<MapT>()` as a template to avoid ternary type issues between bid/ask maps
- [ ] Walk the opposite side while `aggressor.qty > 0` and price crosses
- [ ] Emit a `Fill` for each partial or full match
- [ ] Remove fully consumed resting orders from the index and the level
- [ ] Remove empty price levels from the map

### Build — order entry
- [ ] `new_order`: Market orders get synthetic worst-possible price so they always cross
- [ ] `new_order`: FOK checks `available_qty` first, rejects if insufficient
- [ ] `new_order`: after matching, Limit orders rest remaining qty — IOC/Market/FOK do not
- [ ] `cancel`: look up `index_`, erase the `deque::iterator`, remove empty level, erase from index
- [ ] `modify`: cancel then reinsert (simplest correct implementation)

### Build — queries
- [ ] `best_bid()`, `best_ask()`, `mid_price()`, `spread()` — all return `std::optional<Price>`
- [ ] `available_qty(Side aggressor_side, Price price)` — used for FOK check
- [ ] `print(int depth)` — pretty-print top N levels on each side

### Test — in order
- [ ] Resting: orders rest correctly, `best_bid`/`best_ask`/`spread` return correct values, no fills
- [ ] Simple fill: one resting ask, one aggressive buy — verify fill qty, price, order IDs
- [ ] Partial fill: resting has 100 qty, aggressor has 60 — verify 60 filled, 40 remains resting
- [ ] Sweep: market order sweeps 3 price levels — verify 3 fill events, correct prices per level
- [ ] FIFO: 3 orders at same price, buy enough to consume first 2 — verify order 1 fills before order 2
- [ ] Cancel: cancel middle order of 3 at same level — verify remaining 2 still fill correctly
- [ ] IOC: 50 qty available, IOC buys 100 — verify 50 filled, 50 NOT resting
- [ ] FOK insufficient: 50 qty available, FOK buys 100 — verify 0 fills, resting order untouched
- [ ] FOK sufficient: 100 qty available, FOK buys 100 — verify full fill

---

## Phase 6 — Matching engine pipeline

**Goal:** wire the SPSC ring into the LOB and get the full threaded pipeline working.

### Understand first
- [ ] Why the matching thread never allocates, locks, or does I/O
- [ ] Why `__builtin_ia32_pause()` in the empty-ring spin is better than a bare `while(!pop())`
- [ ] Why ring sizes (4096, 2048) should fit in L2 cache (128KB fits, L2 is typically 256KB–1MB per core)
- [ ] How the fill callback connects the LOB to the fill ring without the LOB knowing about the ring

### Build
- [ ] Create `MatchingEngine` with `order_ring_` (SPSC, OrderEvent) and `fill_ring_` (SPSC, Fill)
- [ ] Install fill callback on `LimitOrderBook` that pushes fills into `fill_ring_`
- [ ] Implement the matching thread loop: pop event → dispatch → repeat, with PAUSE on empty ring
- [ ] `start(int pin_core = -1)` launches the matching thread, optionally pins it
- [ ] `stop()` sets `running_ = false` and joins, draining remaining events first
- [ ] Feed handler API: `submit_new`, `submit_cancel`, `submit_modify` — all non-blocking
- [ ] Strategy API: `poll_fill(Fill& out)` — non-blocking

### Test
- [ ] Submit 10 resting sells via the ring, then 1000 market buy orders via the ring
- [ ] Verify `events_processed() == 1010` after stop
- [ ] Verify `ring_full_drops() == 0`
- [ ] Verify fills appear in the fill ring and can be drained via `poll_fill`

---

## Phase 7 — Thread affinity and core pinning

**Goal:** understand the OS-level setup required for true low-latency operation.

### Understand first
- [ ] What `pthread_setaffinity_np` does vs what `isolcpus=` does — and why you need both
- [ ] What kernel interrupt affinity is (`/proc/irq/*/smp_affinity`) and why it matters
- [ ] Why `BusySpinWait` is only valid on an isolated, dedicated core
- [ ] What NUMA is and why cross-socket memory access adds ~100ns

### Build
- [ ] Implement `pin_thread(std::thread& t, int core_id)` using `pthread_setaffinity_np`
- [ ] Implement `pin_this_thread(int core_id)` for calling from inside the thread
- [ ] Add `#ifdef __linux__` guards so it compiles on macOS/Windows without errors
- [ ] Call `pin_thread` after `engine.start(core_id)` in the demo

### Test (requires a real multi-core machine, not a container)
- [ ] Run ping-pong latency benchmark with and without pinning
- [ ] Observe p99.9 tail latency collapse when cores are isolated
- [ ] Try `taskset -c 2,3 ./bench` as a poor-man's alternative to `isolcpus`

---

## Phase 8 — Benchmarking

**Goal:** measure what you built and understand what the numbers mean.

### Understand first
- [ ] Why `std::chrono::steady_clock` and not `system_clock` for latency measurement
- [ ] What the ping-pong benchmark actually measures (round-trip, not one-way)
- [ ] Why p99.9 matters more than mean latency in HFT (tail latency = worst case fill time)
- [ ] What "M ops/sec" means and how to compute it from nanoseconds

### Build
- [ ] SPSC throughput: 1 producer, 1 consumer, measure M ops/sec and ns/op
- [ ] Disruptor throughput: 1P×1C, 2P×1C, 1P×2C — compare to SPSC baseline
- [ ] Ping-pong latency: SPSC A→B + B→A, measure round-trip per op, compute p50/p99/p99.9
- [ ] LOB throughput: how many `new_order` calls per second on a single thread?

### Interpret
- [ ] On a real machine with pinned cores: SPSC should be 20–50 ns/op
- [ ] Disruptor 1P×1C should be within 2× of SPSC (overhead = fetch_add + consumer cursor update)
- [ ] Disruptor with YieldWait on a shared core will be 10–50× slower — this is expected and correct
- [ ] Can you explain the numbers you see to someone in an interview?

---

## Phase 9 — What production systems add (understand, don't build yet)

These are things a real exchange matching engine needs that we intentionally omitted.

- [ ] **Sequence numbers on messages** — detect dropped/reordered packets from the wire feed
- [ ] **Replay / recovery** — persist the ring to disk, replay the event log on restart
- [ ] **Order acknowledgement** — send ack back to the client that submitted the order
- [ ] **Symbol routing** — one matching engine per instrument, a demultiplexer in front
- [ ] **Risk pre-trade checks** — max position, max order size, kill switch — must sit before the LOB in the pipeline
- [ ] **Huge pages** — `mmap(MAP_HUGETLB)` for the ring buffer array to eliminate TLB misses
- [ ] **NUMA-aware allocation** — `numa_alloc_onnode()` to keep ring memory on the same socket as the consumer core
- [ ] **Lock-free memory reclamation** — hazard pointers or epoch-based reclamation if T contains pointers
- [ ] **Hardware timestamps** — `SO_TIMESTAMPING` on the NIC for true wire-to-match latency measurement

---

## Interview readiness checklist

Before any HFT/quant dev interview, make sure you can explain these without notes:

- [ ] What false sharing is and how `alignas(64)` fixes it — with a concrete example
- [ ] Why `fetch_add` beats CAS for the MPSC producer side
- [ ] The acquire/release contract for the SPSC ring buffer handoff — what each ordering guarantees
- [ ] Why the Disruptor consumer cursor gating matters and what breaks if you use slot.seq instead
- [ ] Why `std::deque` and not `std::vector` for per-level order queues
- [ ] What IOC and FOK mean and how they differ from each other and from a Limit order
- [ ] The full pipeline: which thread owns which ring, what data flows in each direction
- [ ] What the PAUSE instruction does and when BusySpinWait is appropriate vs dangerous
- [ ] The topology taxonomy: SPSC / MPSC / SPMC / MPMC and where contention lives in each

---

## Build order summary

```
Phase 1  SPSC ring buffer          ← foundation, understand memory ordering here
Phase 2  Wait strategies           ← CPU cost dial
Phase 3  MPSC Disruptor extension  ← fetch_add, independent cursors, wrap-around gating
Phase 4  Order types               ← PODs, fixed-point price, trivially copyable
Phase 5  Limit Order Book          ← sorted maps, deque iterators, O(1) cancel
Phase 6  Matching engine           ← wire the pipeline, fill callback
Phase 7  Thread affinity           ← OS-level setup for real latency
Phase 8  Benchmarks                ← measure and interpret
Phase 9  Read about (don't build)  ← what production adds
```
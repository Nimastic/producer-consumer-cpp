# Learning Guide — SPSC Lock-Free Ring Buffer → Disruptor Pipeline
> **Philosophy:** Understand the *why* before you touch the keyboard.  
> Each phase has three sections: **Understand**, **Build**, **Verify**.  
> Do not advance until you can explain the current phase out loud without notes.  
> The reference code in `claude files/` exists for *after* you've built your version.

---

## How to use this guide

1. Read the **Understand** section. Draw diagrams on paper.
2. Answer the **Questions** at the end of each phase — verbally or in writing.  
   If you can't answer, re-read. Do not skip this.
3. Write the code from scratch in a new file. Do not copy.
4. Compile and test against the criteria in **Verify**.
5. Then — and only then — open `claude files/` to compare.
6. Note any differences. Update your own notes.

---

---

# Phase 1 — The SPSC Ring Buffer

## The Problem You're Solving

Two threads need to hand data to each other safely and fast.

The obvious solution is a mutex-protected queue. Rule it out immediately:
- `lock()` is a syscall under contention → microseconds of jitter
- A locked cache line bounces between CPU cores → 100–200 ns per access even uncontended
- Every `push_back` in a `std::queue<T>` calls `new` → heap allocation is non-deterministic

Your goal: **pass one message per iteration with no locks, no heap allocation, and deterministic latency.**

---

## Understand

### The Ring Buffer Mental Model

Fix an array of N slots. Two cursors advance monotonically:
- `tail` — where the **producer** writes next
- `head` — where the **consumer** reads next

Neither cursor ever goes backwards. When they pass N, you do **not** reset them to zero. You let them grow forever and use `seq & (N-1)` to find the physical slot index. This is the key indexing trick.

Draw this on paper:

```
physical slots:  [0][1][2][3][4][5][6][7]   (N = 8)

head = 3, tail = 6:
  slots 3, 4, 5 are full (consumer hasn't read them yet)
  slots 6, 7, 0, 1, 2 are empty (producer can write)

head = 7, tail = 9:
  tail index = 9 & 7 = 1  (wraps around — slot 1)
  head index = 7 & 7 = 7  (slot 7)
  full slots: 7, 0, 1  (the "used" region wraps the end)
```

**Full condition:** `tail - head == N`  
**Empty condition:** `tail - head == 0`  

Unsigned arithmetic handles wraparound correctly — you never need special-casing.

**Convince yourself:** if `head = 2^64 - 2` and you push 4 items, does the FIFO order still hold? What is `tail - head` after the 4th push? Work it out.

---

### Why Per-Slot Sequence Numbers?

The naive ring buffer has the producer write to `tail` and the consumer read `tail` to check for data. **This is false sharing.**

Even though the consumer only *reads* `tail` and the producer only *writes* to it, they share the same 64-byte cache line. Every producer write invalidates the cache line for the consumer. Every invalidation costs a cross-core coherence round-trip: ~100–200 ns.

The Disruptor fix: **give each slot its own sequence number**.

- The producer only writes to `slot[i].seq`
- The consumer only reads `slot[i].seq`
- Neither reads the other's `tail` or `head` cursor in the hot path

The producer's `tail` and consumer's `head` become *purely local* state. No sharing.

**Slot state machine — the heart of the algorithm:**

```
State       Condition             Who transitions it     Meaning
─────────   ─────────────────     ──────────────────     ─────────────────────────
EMPTY       slot.seq == index     Consumer (on pop)      Producer can write here
FULL        slot.seq == index+1   Producer (on push)     Consumer can read here
FREED       slot.seq == index+N   Consumer (on pop)      Next round: producer can write
```

On construction every slot starts EMPTY: `slot[i].seq = i`.

Trace through one full cycle manually (N=4):

1. Producer calls push at `tail=0`. Checks slot[0].seq == 0 ✓. Writes data. Stores slot[0].seq = 1. Advances tail to 1.
2. Consumer calls pop at `head=0`. Checks slot[0].seq == 1 ✓. Reads data. Stores slot[0].seq = **?**. Advances head to 1.
3. Producer wraps around, calls push at `tail=4`. Checks slot[0].seq == **?** before it can reuse slot 0.

**Question:** What value must the consumer store in step 2 so that the producer can reuse slot 0 in step 3? Why is it `N` and not `1`?

---

### Memory Ordering — The Part Most People Get Wrong

There are four ordering options in C++ atomics. You need to understand three:

**`relaxed`** — no ordering guarantee whatsoever. Just an atomic read or write. The compiler and CPU are free to reorder this relative to anything else. Use when you are reading/writing *your own* state that no other thread depends on.

**`acquire`** — a load with this ordering guarantees: *"I will see everything the other thread wrote before its `release` store."* Think of it as: before I proceed past this load, wait until I have a consistent view of the data that was released.

**`release`** — a store with this ordering guarantees: *"Everything I wrote above this line is now visible to anyone who does an `acquire` load of this address."* Think of it as: I am releasing a set of writes to the world.

The SPSC ring uses exactly one acquire/release pair per operation:

- **push**: loads `slot.seq` with **acquire** (to see consumer's preceding writes), stores `slot.seq` with **release** (to publish `slot.data` to the consumer)
- **pop**: loads `slot.seq` with **acquire** (to see producer's preceding writes of `slot.data`), stores `slot.seq` with **release** (to signal the slot is free)

Everything else — loading your own `tail_` or `head_` — is **relaxed** because only you write to those.

**Why not `seq_cst` everywhere?**  
It would be correct but expensive. `seq_cst` inserts a full memory fence on every operation. On x86 this costs ~10–30 ns per access because it forces a store-buffer flush. `acquire/release` only requires a compiler barrier on x86 (which has TSO — Total Store Order — by default). On ARM, `acquire/release` maps to `ldar`/`stlr`, cheaper than a full `dmb sy` barrier.

---

### False Sharing and `alignas(64)`

A cache line is 64 bytes on x86 and most ARM chips. The CPU always brings in data in 64-byte chunks. If two variables share a cache line, any write to *either* variable invalidates the line for *both* threads, even if they never read each other's variable.

This is false sharing. The fix is to pad each hot variable to its own 64-byte cache line with `alignas(64)`.

In the SPSC buffer:
- `tail_` is written constantly by the producer
- `head_` is written constantly by the consumer

If they share a cache line, every producer write invalidates the consumer's cache line. Even though the producer never reads `head_` in the hot path (and vice versa), the hardware doesn't know that. It just sees writes to the same cache line → coherence protocol → stall.

**Question:** `tail_` and `head_` both need `alignas(64)`. Do the slots need it too? Why or why not?

---

## Build

Write a file called `my_spsc_ring.hpp` containing a class `SPSCRingBuffer<T, N>`.

Interface to implement:
```
bool push(const T& val)  → returns false if full, non-blocking
bool pop(T& out)         → returns false if empty, non-blocking
std::size_t size()       (approximate — ok to be racey)
bool empty() / full()
```

Rules (enforce as `static_assert`s):
1. `N` must be a power of 2
2. `T` must be trivially copyable — look up why before you write this assert

Do not look at the reference. Do not look at the test file. Build it from the mental model above.

When done, write a separate `my_test.cpp`:
- Single-threaded: push 4 items, pop 4, assert FIFO order
- Wrap-around: fill to capacity → verify `push` returns false → drain → refill, 3× times
- Threaded: producer sends 1 million sequential `uint64_t` values, consumer verifies FIFO order and zero drops

Compiler invocation:
```bash
g++ -std=c++20 -O2 -pthread my_test.cpp -o my_test && ./my_test
```

---

## Verify

Before moving to Phase 2, you must be able to answer all of these:

1. **Why does `pop()` store `head + N` and not `head + 1` back to `slot.seq`?**
2. **Why are `tail_` and `head_` each on their own cache line?**
3. **What goes wrong if you use `relaxed` ordering for `slot.seq.load` in `push()`?**
4. **Draw the state machine for a slot with N=4 across two full producer/consumer cycles.**
5. **What does `static_assert(std::is_trivially_copyable_v<T>)` protect against?**
   *Hint: think std::string, std::shared_ptr, anything with a vtable.*

---
---

# Phase 2 — Wait Strategies

## The Problem You're Solving

Your non-blocking `push` and `pop` return `false` when the ring is full/empty. Any real producer or consumer needs to loop and retry. What does that loop do between retries?

The answer determines your latency, your CPU usage, and whether your system deadlocks on a machine with fewer cores than threads.

---

## Understand

### The Three Strategies

**BusySpinWait:** loop with a `PAUSE` instruction inside. The thread never yields to the OS. It holds the CPU core exclusively and retries as fast as the hardware allows.

- Reaction time: < 1 ns
- CPU cost: one full core, always at 100%
- Danger: if thread count > core count, two BusySpin threads on the same core starve each other. Neither makes progress. Effective deadlock.

**YieldWait:** call `std::this_thread::yield()` inside the loop. This calls `sched_yield()` on Linux, which deschedules the current thread and lets the OS pick another thread to run.

- Reaction time: ~1–10 µs (depends on OS tick and scheduler queue depth)
- CPU cost: shares the core with other threads
- Safe on shared cores. Correct for demos and benchmarks without CPU isolation.

**SleepWait:** call `sleep_for(1µs)` or similar. Completely returns the CPU to the OS.

- Reaction time: ~50–200 µs (OS tick granularity; `sleep_for(1µs)` often sleeps for 50µs+)
- CPU cost: minimal
- Use for background monitoring, not hot paths.

---

### The PAUSE Instruction

`__builtin_ia32_pause()` on x86 / `asm volatile("yield")` on ARM.

This is **not** `std::this_thread::yield()`. It does not deschedule the thread at all. It is a hardware hint that says: *"I am in a spin-wait loop, not a stall."*

Without PAUSE, a tight spin loop causes the CPU's out-of-order execution engine to speculatively execute many iterations ahead, filling the reorder buffer (ROB) with pending loads. When the spin finally exits, all those speculative states must be flushed — a ~15 cycle penalty. PAUSE prevents this overspeculation.

Bonus: on Hyper-Threaded CPUs, PAUSE signals the physical core to give more execution resources to the sibling logical thread.

---

### Why BusySpinWait Deadlocks on Shared Cores

Imagine 2 physical cores, 3 BusySpin threads:
- Thread A (producer) on Core 0
- Thread B (consumer) on Core 0 — shares with A
- Thread C (another consumer) on Core 1

Thread B spins checking for data from A. Thread A spins waiting for B to consume the full ring. The OS schedules A and B on the same core alternately but neither makes enough progress. The producer fills the ring and spins; the consumer can't get CPU to drain it.

This is exactly what happened in the bench described in `claudenotes.md` — the 2-core container with 3 BusySpin threads caused an effective deadlock.

---

## Build

Write a header `my_wait_strategy.hpp` with three strategy structs:
- `BusySpinWait`
- `YieldWait`  
- `SleepWait<int Microseconds>`

Each has a single method: `void wait() noexcept`.

Then extend your `SPSCRingBuffer<T, N>` to accept a `WaitStrategy` template parameter (default to `BusySpinWait`). Add two blocking methods that use it:
- `void push_blocking(const T& val)` — loops calling `push`, waiting between retries
- `void pop_blocking(T& out)` — loops calling `pop`, waiting between retries

---

## Verify

1. **In what scenario is `BusySpinWait` the wrong choice even on a low-latency server?**
2. **Why does `sleep_for(1µs)` often sleep for 100µs?**
3. **If you benchmark throughput with `BusySpinWait` on a 2-core machine with 2 threads, what do you expect vs 3 threads?**
4. **What is the difference between `__builtin_ia32_pause()` and `std::this_thread::yield()`?**

---
---

# Phase 3 — Disruptor-Style MPSC Extension

## The Problem You're Solving

Your SPSC ring is the fastest possible case: one writer, one reader, no contention anywhere. Now you want **multiple producers** — e.g. multiple network feed handler threads writing into a single matching engine. How do you extend SPSC without breaking the no-CAS, no-lock guarantee?

---

## Understand

### The SPSC → MPSC Delta

In SPSC, the producer has exclusive ownership of `tail_`. It reads it with `relaxed`, writes it with `relaxed`. Safe because no one else touches it.

In MPSC, multiple producers race to **claim** the next tail slot. You need an atomic increment that gives each producer a unique slot index. Two operations to consider:

**Option A — CAS loop:**
```
do {
  old = tail.load(relaxed)
} while (!tail.compare_exchange_weak(old, old + 1))
```
Under high contention, multiple threads read the same `old`, only one CAS succeeds, the rest retry. With K producers, average K/2 retries per claim. Throughput degrades O(K²) under contention.

**Option B — `fetch_add`:**
```
seq = tail.fetch_add(1)  →  atomic increment, returns OLD value, always succeeds
```
Every thread's `fetch_add` succeeds on the first try. No retries. No ABA problem. Each thread gets a unique sequence number. Throughput scales linearly with producers.

**Why `fetch_add` beats CAS:** it is a single read-modify-write instruction. The hardware serializes all `fetch_add`s on the same cache line, but each one completes and returns immediately — no retry loop.

---

### Independent Consumer Cursors

In SPSC, one consumer owned `head_` and had exclusive write access to it.

In the Disruptor pattern, there can be **multiple independent consumers** — each sees ALL events (unlike a load-balancing queue where each event goes to only one consumer). Each consumer tracks its own read position (`next_seq`). They never share a counter.

This means:
- Consumers never contend with each other
- Consumer A at position 5000, Consumer B at position 4999 — they proceed independently
- The producer must not lap the **slowest** consumer

The producer gate is: before writing to slot at sequence `seq`, check that `min_consumer_cursor() >= seq - N`. If the slowest consumer is behind by a full ring, spin.

---

### The Wrap-Around Bug (Do Not Make This Mistake)

When you first implement the MPSC producer gate, you might be tempted to check:

```
"slot.seq at the target index indicates the slot is free"
```

**This is wrong.** In the Disruptor, consumers do NOT write back to `slot.seq`. The producer is the sole writer of `slot.seq`. So `slot.seq` only tells you about the producer's last write — not whether the consumer has read the data.

If you gate on `slot.seq`, on wraparound you will see your own previous write and conclude the slot is free — then overwrite data the consumer hasn't read yet. Silent data loss.

The correct gate: producers track consumer progress through `consumer_cursors_[id]`, which each consumer updates after every read. Gate on `min(consumer_cursors_)`.

---

### Slot State Machine — What Changes

In SPSC: consumer writes `slot.seq = head + N` after reading (to signal "free").  
In Disruptor: consumer writes **nothing** to `slot.seq`. It only updates its own cursor.

Producer gate comparison:

| What        | SPSC ring     | Disruptor ring           |
|-------------|---------------|--------------------------|
| Free slot?  | `slot.seq == tail` | `min_consumer >= seq - N` |
| Published?  | `slot.seq == head + 1` | `slot.seq >= next_seq + 1` |
| After read  | Consumer writes `slot.seq = head + N` | Consumer writes `consumer_cursors_[id] = next_seq` |

---

## Build

Extend your SPSC ring into a new file `my_disruptor.hpp`. Changes:

1. Replace `tail_` (exclusive producer cursor) with a shared `producer_cursor_` using `fetch_add` to claim.
2. Add `consumer_cursors_[MAX_CONSUMERS]` array — each entry padding to a full cache line.
3. Add an `add_consumer()` method that returns a `Consumer` handle. Call this once during setup before any threads start.
4. The `Consumer` handle owns its own `next_seq` cursor. Its `pop()` checks `slot.seq >= next_seq + 1` and updates `consumer_cursors_[id]` after reading.
5. The producer's `publish()` gates on `min_consumer_cursor() >= seq - N` before writing to the slot.

Test cases to implement (no hints on how to code them):
- 1P × 1C: 1 million items, verify FIFO order (should match SPSC behaviour)
- 1P × 3C (multicast): each consumer sees all N items in the same order
- 3P × 1C (MPSC): consumer receives exactly N unique items, zero duplicates — verify with a `std::set<uint64_t>`

---

## Verify

1. **Why does `fetch_add` give each producer a unique slot without a retry loop?**
2. **Why can't the producer gate on `slot.seq` instead of `consumer_cursors_`?**
3. **In multicast mode (1P × 3C), if consumer C1 is slow, what happens to consumer C0?**
   *Hint: think about who controls the producer gate.*
4. **If you remove `alignas(64)` from `consumer_cursors_[MAX_CONSUMERS]`, what is the performance impact?**
5. **Draw the sequence of writes and reads for 3P × 1C with N=8 and 12 total publishes.**

---
---

# Phase 4 — Pipeline Message Types

## The Problem You're Solving

Your ring buffer is generic (`template <typename T>`). Now you need to define the actual messages that will flow through it in an order-processing pipeline: `OrderEvent` (instructions from the network to the matching engine) and `Fill` (trade reports from the matching engine back to the strategy layer).

The design constraint is strict: these types **must be safe to copy across threads via a ring buffer slot**.

---

## Understand

### Why Trivially Copyable Is Non-Negotiable

A ring buffer slot copies your type by value. If your type is not trivially copyable:

- `std::string` — contains a pointer to heap-allocated character data. Copy gives you two pointers to the same heap allocation. One thread frees it; the other has a dangling pointer. Crash.
- `std::shared_ptr<T>` — reference counting requires atomic increments. Cross-thread copies without proper synchronisation will corrupt the refcount. Crash or leak.
- Any class with a vtable (virtual functions) — the vtable pointer points into the originating thread's memory segment. Cross-process or cross-heap copies give a dangling vtable. Crash.

Trivially copyable means: copy as raw bytes, no special constructor/destructor, no indirection. Exactly what ring buffer slots do.

### Fixed-Point Price

Never use `float` or `double` for prices. IEEE 754 floating point is non-associative:

```
0.1 + 0.2 ≠ 0.3   (in IEEE 754)
```

This means `(a + b) + c` can differ from `a + (b + c)`. For financial accounting — where the sum of all fills must exactly equal the order quantity, and P&L must be reproducible to the cent — this is unacceptable.

Use `int64_t` in the smallest currency unit you care about. If you trade to 2 decimal places, store prices as integer cents (price × 100). If you trade to 4 decimal places, store as integer basis points (price × 10000). All arithmetic is exact integer arithmetic.

---

## Build

Write `my_order.hpp` with:

1. Type aliases: `Price = int64_t`, `Qty = uint32_t`, `OId = uint64_t`
2. Enums: `Side` (Buy/Sell), `OrderType` (Limit/Market/IOC/FOK)
3. `OrderEvent` struct — must carry everything the matching engine needs: event type, order type, side, order id, price, qty. Add explicit padding bytes if needed to control layout.
4. `Fill` struct — must carry everything the strategy layer needs: buyer order id, seller order id, fill price, fill qty, which side was aggressor.
5. A `static_assert` that both structs are trivially copyable.
6. A `price_str(Price p, int decimals)` helper for display purposes.

Then write a small test that:
- Constructs one `OrderEvent` and one `Fill`
- Pushes each into an `SPSCRingBuffer<OrderEvent, 16>` and pops it back
- Asserts every field matches exactly

---

## Verify

1. **What happens at the binary level when you copy a `std::string` across threads via a ring slot?**
2. **Why is `0.1 + 0.2 ≠ 0.3` in IEEE 754? How does fixed-point prevent this?**
3. **What is the size of your `OrderEvent` struct? Use `sizeof()` and check for unexpected padding.**
4. **What does IOC (Immediate-Or-Cancel) mean? How does it differ from FOK (Fill-Or-Kill)?**
5. **Why does a Market order need a "synthetic worst-possible price" in the matching engine?**

---
---

# Phase 5 — The Pipeline and Latency Instrumentation

## The Problem You're Solving

You have a ring buffer. You have message types. Now wire them into a pipeline:

```
[Feed Handler Thread]  →  order_ring  →  [Matching Engine Thread]
                                                    │
                                              fill_ring
                                                    │
                                         [Strategy Thread]
```

And instrument it: measure the latency of each stage with `std::chrono::steady_clock`.

---

## Understand

### The Three-Thread Pipeline

**Feed handler thread (producer):** receives market data, creates `OrderEvent`s, pushes into `order_ring`. Never blocks — if the ring is full, it either drops or spins briefly. Represents an inbound network thread.

**Matching engine thread (consumer + producer):** tight loop: pop from `order_ring`, apply to the order book, push `Fill`s into `fill_ring`. This thread must never allocate, never lock, never do I/O. It is the hot critical path.

**Strategy thread (consumer):** polls `fill_ring` for fills. Runs trading logic. Can be slower — the fill ring is a buffer absorbing burst.

### The Matching Thread Loop Pattern

```
while (running) {
    if (!order_ring.pop(event)) {
        // nothing to do — emit PAUSE, try again
        continue;
    }
    dispatch(event);  // apply to book
}
```

Why PAUSE and not `yield()` here? Because this thread must react in nanoseconds. Yielding would add microseconds of OS scheduling latency. On a dedicated, isolated core, PAUSE is the correct choice.

Why not a blocking pop? Because blocking introduces condition variable overhead (futex call). The matching engine must be OS-bypass.

---

### Why `steady_clock`

`std::chrono::system_clock` represents wall-clock time and can jump backwards due to NTP adjustments. During a benchmark or latency measurement, a backwards jump would give a negative duration — the measurement is corrupted.

`std::chrono::steady_clock` is guaranteed to be monotonically non-decreasing. It is the only correct clock for measuring elapsed time or latency.

Use `duration_cast<nanoseconds>` to get nanosecond-resolution integers. Compute percentiles (p50, p99, p99.9) over a sample of thousands of measurements.

---

### Pipeline Stage Latency Measurement

To measure latency across pipeline stages, embed a timestamp in the message itself:

```
struct OrderEvent {
    ...
    uint64_t enqueue_time_ns;  // set by producer: Clock::now() before push
};
```

In the matching engine, when you pop the event, compute:
```
uint64_t dequeue_time_ns = Clock::now();
uint64_t pipeline_latency = dequeue_time_ns - event.enqueue_time_ns;
```

This gives you **single-direction** latency from enqueue to dequeue — more useful than ping-pong round-trip for pipeline stages that have asymmetric work.

Collect a histogram of these latencies. Report p50, p99, p99.9.

---

## Build

Write `my_pipeline.hpp` (or `.cpp`) with:

1. A `MatchingEngine` class that owns:
   - An `order_ring` (SPSCRingBuffer<OrderEvent, 4096>)
   - A `fill_ring` (SPSCRingBuffer<Fill, 2048>)
   - A `std::thread` running the matching loop
   - A `bool running_` atomic to stop the thread
   - A counter `events_processed_` (atomic uint64)
2. `start(int pin_core = -1)` — launches the thread, optionally pins it
3. `stop()` — sets `running_ = false`, joins the thread, drains remaining events
4. Producer API: `submit_new(...)`, `submit_cancel(...)` — non-blocking, return false if ring full
5. Consumer API: `poll_fill(Fill& out)` — non-blocking

Add timestamp-based latency measurement:
- Add `uint64_t enqueue_ns` to `OrderEvent`
- Set it in `submit_new` with `steady_clock::now()`
- In the matching loop, compute `dequeue_ns - enqueue_ns` per event
- Accumulate into a `std::vector<uint64_t>` latency histogram
- Add `print_latency_histogram()` method that prints p50/p99/p99.9

Test:
- Submit 10 resting sells, then 1000 market buys
- Assert `events_processed() == 1010` after `stop()`
- Print the latency histogram and explain the numbers

---

## Verify

1. **Why must the matching engine thread never call `malloc`, lock a mutex, or do I/O?**
2. **Why is `steady_clock` and not `system_clock` used for latency measurement?**
3. **What does it mean when p99.9 is 100× larger than p50?**
   *Hint: think about what the OS does to threads occasionally.*
4. **Why is the fill ring smaller than the order ring (2048 vs 4096 slots)?**
5. **What happens to the matching engine if the strategy thread stops polling fills and the fill ring fills up?**

---
---

# Phase 6 — Thread Affinity and Core Pinning

## The Problem You're Solving

You've built a low-latency pipeline. But on a standard Linux server, the OS scheduler is free to move your threads between cores. Every core migration costs a full L1/L2 cache warm-up: 10–100 µs of elevated latency. You need to nail each thread to a specific core.

---

## Understand

### `pthread_setaffinity_np` vs `isolcpus`

**`pthread_setaffinity_np`** tells the OS scheduler: *"prefer to run this thread on these cores."* It is a hint. The OS can still schedule interrupts, system threads, and other processes on those cores. Your thread won't be migrated, but the cores are not exclusively yours.

**`isolcpus=2,3`** in the Linux kernel boot parameters (in `/etc/default/grub`) physically removes cores 2 and 3 from the scheduler's pool. No process, no interrupt, no kernel thread runs there unless explicitly pinned. Combined with affinity pinning, those cores are truly exclusive.

For real production HFT: you need both.

For development on a laptop: affinity pinning alone will help noticeably. You can observe a p99.9 tail latency reduction of 10–50× with pinning vs without, even without kernel isolation.

### On macOS

macOS does not expose `pthread_setaffinity_np` in the same way. Use `thread_policy_set` with `THREAD_AFFINITY_POLICY`. Thread affinity on macOS is a hint to place related threads near each other; it is less strong than Linux affinity.

For your learning: write the Linux version, guard it with `#ifdef __linux__`, and note that macOS requires a different API.

---

## Build

Write `my_thread_affinity.hpp` with:

1. `void pin_thread(std::thread& t, int core_id)` — pins the given thread to a specific CPU core using `pthread_setaffinity_np`
2. `void pin_this_thread(int core_id)` — pins the calling thread from within that thread
3. `#ifdef __linux__` guards so the file compiles cleanly on macOS (compile to a no-op on non-Linux)

Call `pin_thread` in your `MatchingEngine::start(int pin_core)` after launching the thread.

---

## Verify

1. **What is the difference between `pthread_setaffinity_np` and `sched_setaffinity`?**
2. **Why does a cache-cold core migration cost 10–100 µs?**
3. **Can you pin two threads to the same physical core? What happens?**
4. **What is NUMA and why does a cross-socket memory access add ~100 ns?**
   *Hint: Non-Uniform Memory Access — different physical memory banks attached to different CPU sockets.*

---
---

# Phase 7 — Benchmarking and Interpretation

## The Problem You're Solving

Now you measure. A benchmark without interpretation is just numbers. You need to understand what each number means and what would change it.

---

## Understand

### What to Measure

**Throughput** — how many operations per second, measured end-to-end. Expressed as M ops/sec or ns/op. Measure by timing from first push to last pop across N operations.

**Ping-pong latency** — producer sends a value, consumer echoes it back, producer measures round-trip. Divide by 2 to estimate one-way latency. This is the standard way to measure lock-free queue latency when you can't embed timestamps in messages.

**Pipeline stage latency** — embed a timestamp in the message (Phase 5 approach). More accurate for asymmetric pipelines. Gives true one-way latency.

### Percentiles Matter More Than Mean

In HFT, the tail latency determines your worst-case fill time. A system with mean 50 ns but p99.9 = 5000 ns is worse for trading than one with mean 200 ns and p99.9 = 600 ns for most strategies.

Report at minimum: p50, p99, p99.9. Always sort the raw samples and index: `samples[N * 999 / 1000]`.

### Expected Numbers

On a modern laptop without core pinning:
- SPSC throughput: 50–300 M ops/sec
- Ping-pong p50: 200–2000 ns
- Ping-pong p99.9: 5000–50000 ns (OS jitter spikes)

On a dedicated server with isolated cores:
- SPSC throughput: 200–800 M ops/sec  
- Ping-pong p50: 20–80 ns
- Ping-pong p99.9: 200–500 ns (much tighter tail)

The ratio p99.9 / p50 tells you about OS interference. > 10× means the OS is preempting your threads. < 3× means your cores are well isolated.

---

## Build

Write a `my_bench.cpp` with three benchmarks:

1. **SPSC Throughput:** 1 producer thread, 1 consumer thread. Send 2 million `uint64_t` values. Measure from first push to last pop. Report M ops/sec and ns/op.

2. **Disruptor Throughput:** template it for configurable producer/consumer counts. Run 1P×1C, 2P×1C, 1P×2C. Compare each to the SPSC baseline and explain the delta.

3. **SPSC Ping-Pong Latency:** two SPSC rings A→B and B→A. Producer sends, consumer echoes, producer measures round-trip with `steady_clock`. Do 100,000 iterations. Compute and print p50, p99, p99.9, and worst-case.

Report format:
```
SPSC throughput:    X.X M ops/sec   (Y.Y ns/op)
Disruptor 1P×1C:    X.X M ops/sec   (Y.Y ns/op)
Disruptor 2P×1C:    X.X M ops/sec   (Y.Y ns/op)

Ping-pong latency (N=100000):
  p50    =  XXX ns
  p99    =  XXX ns
  p99.9  =  XXX ns
  worst  =  XXX ns
```

---

## Verify

1. **Why is Disruptor 1P×1C slower than SPSC?** What is the overhead?
2. **Why might 2P×1C throughput be lower than 1P×1C?**
3. **If you run the benchmark on a machine with 4 cores and pin each thread, what changes in the numbers?**
4. **The Disruptor 1P×2C benchmark: does total throughput (events seen by all consumers combined) scale with consumer count? Should it?**
5. **Can you explain all of these numbers in a 10-minute interview segment?**

---
---

# Reference Material

The `claude files/` directory contains a complete working implementation. Use it as follows:

- **After** finishing Phase 1: read `spsc_ring.hpp` and compare with your version
- **After** Phase 2: read `wait_strategy.hpp`
- **After** Phase 3: read `disruptor.hpp` — pay special attention to the comment explaining why `min_consumer_cursor()` and not `slot.seq`
- **After** Phase 4: read `order.hpp`
- **After** Phase 5: read `matching_engine.hpp`
- **After** Phase 6: read `thread_affinity.hpp`
- **After** Phase 7: read `bench.cpp` — compare benchmark structure with yours

`claudenotes.md` contains a full written explanation of every design decision. Read it after you have finished all phases. It will make a lot more sense after you have built everything yourself.

---

# Interview Readiness — Final Checklist

Before any HFT/quant dev interview, explain all of these without notes:

- [ ] What false sharing is and how `alignas(64)` fixes it — with concrete numeric impact
- [ ] The full slot state machine: EMPTY → FULL → FREED in terms of `seq` values
- [ ] Why `pop()` stores `head + N` to `slot.seq` and not `head + 1`
- [ ] The acquire/release contract for the ring buffer handoff — what each ordering guarantees and why `relaxed` is correct for own-cursor reads
- [ ] Why `fetch_add` beats CAS for the MPSC producer claim
- [ ] The Disruptor consumer cursor gating — what breaks if you use `slot.seq` instead
- [ ] Why `std::deque` and not `std::vector` for per-level order queues in an LOB *(for when you have your LOB ready)*
- [ ] What IOC and FOK mean and how they differ from Limit
- [ ] Why `steady_clock` and not `system_clock` for latency measurement
- [ ] The topology matrix: SPSC / MPSC / SPMC / MPMC — where contention lives in each
- [ ] The PAUSE instruction: what it does, why it helps, when BusySpinWait is dangerous

---

*Build order: Phase 1 → 2 → 3 → 4 → 5 → 6 → 7. Do not skip phases. The insight compounds.*

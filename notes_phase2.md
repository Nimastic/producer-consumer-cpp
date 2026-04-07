# Phase 2 Notes — Wait Strategies

## The problem

Your `push()` and `pop()` return `false` immediately when the ring is full/empty.
Any real producer or consumer needs to loop and retry. The wait strategy decides
what happens inside that loop between retries.

```cpp
while (!ring.pop(val)) {
    // ← what goes here?
}
```

The answer is your wait strategy. It's a dial between fastest reaction and least CPU waste.

---

## The three strategies

### BusySpinWait — stand at the door all day

```cpp
struct BusySpinWait {
    void wait() noexcept {
        asm volatile("yield" ::: "memory");  // ARM (Apple Silicon)
        // __builtin_ia32_pause();           // x86 (Intel/AMD)
    }
};
```

- **Never yields to the OS.** The thread stays on the CPU core constantly.
- **Reaction time:** < 1 ns — the moment data arrives, you see it on the next iteration.
- **CPU cost:** one full core at 100%, always.
- **When to use:** only when this thread has an EXCLUSIVE dedicated core.
  On a real HFT server: `isolcpus=2,3` in kernel boot params removes those cores
  from the OS scheduler. Nothing else runs there. Your matching engine thread
  gets the entire core to itself.
- **When NOT to use:** when thread count > core count. Two threads spinning on the
  same core starve each other — neither makes progress. Effective deadlock.

---

### YieldWait — check every few minutes

```cpp
struct YieldWait {
    void wait() noexcept {
        std::this_thread::yield();  // sched_yield() on Linux
    }
};
```

- **Deschedules the thread.** OS runs something else, then comes back to you.
- **Reaction time:** ~1–50 µs depending on how busy the OS scheduler is.
- **CPU cost:** shares the core with other threads.
- **When to use:** dev environment, benchmarks, any situation with shared cores.
  Safe default when you don't have isolated cores.
- **Why it matters for HFT:** 50 µs is a long time. A market order could be filled
  and a price level swept in that window. So YieldWait is for testing only —
  never the hot path in production.

---

### SleepWait — set an alarm and nap

```cpp
struct SleepWait {
    void wait() noexcept {
        std::this_thread::sleep_for(std::chrono::microseconds(1));
    }
};
```

- **Fully gives up the CPU** for the requested duration.
- **Reaction time:** ~50–200 µs. Even `sleep_for(1µs)` sleeps for 50–200µs in
  practice because OS timer resolution is coarser than 1µs.
- **CPU cost:** minimal — core is free for other work.
- **When to use:** background consumers, monitoring threads, anything
  non-latency-critical. Never on a hot path.

---

## Comparison table

| Strategy     | Reaction time | CPU cost    | Safe on shared core? |
|--------------|--------------|-------------|---------------------|
| BusySpinWait | < 1 ns       | 100% 1 core | ✗ dangerous         |
| YieldWait    | 1–50 µs      | shared      | ✓ safe              |
| SleepWait    | 50–200 µs    | near zero   | ✓ safe              |

---

## The PAUSE / YIELD instruction — why it matters

A bare empty spin loop is actually worse than using PAUSE/YIELD:

```cpp
// BAD — bare loop
while (!ring.pop(val)) {}

// BETTER — with hint
while (!ring.pop(val)) { asm volatile("yield" ::: "memory"); }
```

**Why?** The CPU's out-of-order execution engine speculatively runs hundreds of
loop iterations ahead to "predict" the exit. It fills the reorder buffer (ROB)
with pending operations. When the loop finally exits, all those speculative
operations must be flushed — that's a ~15 cycle penalty every time.

The PAUSE/YIELD instruction tells the CPU: *"I am spinning, not stalling. Do not
speculate ahead."* This eliminates the flush penalty and also reduces power draw.

On Apple Silicon (ARM): `asm volatile("yield" ::: "memory")`  
On Intel/AMD (x86): `__builtin_ia32_pause()`  
They are the same concept, different architecture mnemonics.

---

## Platform guard — why we need `#ifdef`

x86 and ARM are different CPU architectures. x86-only intrinsics like
`__builtin_ia32_pause()` don't exist on ARM chips (your Mac). We use a
preprocessor guard to pick the right instruction at compile time:

```cpp
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__) || defined(__arm__)
    asm volatile("yield" ::: "memory");
#endif
```

This is called a **platform guard**. Common pattern in any cross-platform
systems code. The compiler evaluates `#if` at compile time and only includes
the block that matches your hardware.

---

## How wait strategy plugs into the ring buffer

The blocking wrapper calls the strategy between retries:

```cpp
template <typename WaitStrategy = YieldWait>
void push_blocking(const T& val) {
    WaitStrategy wait;
    while (!push(val))   // non-blocking push — returns false if full
        wait.wait();     // strategy decides what to do while waiting
}
```

`YieldWait` as the default means: safe for everyone by default.  
Anyone who needs maximum performance on a dedicated core can override:

```cpp
ring.push_blocking<BusySpinWait>(val);  // explicit — only if you own the core
```

The non-blocking `push()`/`pop()` are unchanged. Blocking adds a wrapper.

---

## Summary — Phase 2 complete

| What               | Where                       | Why                                     |
|--------------------|-----------------------------|-----------------------------------------|
| `BusySpinWait`     | `wait_strategy.hpp`         | Fastest, dedicated core only            |
| `YieldWait`        | `wait_strategy.hpp`         | Safe default for shared cores           |
| `SleepWait`        | `wait_strategy.hpp`         | Background tasks, not hot path          |
| `push_blocking`    | `spsc_ring.hpp`             | Wraps push in retry loop with strategy  |
| `pop_blocking`     | `spsc_ring.hpp`             | Wraps pop in retry loop with strategy   |
| Platform guard     | `#if defined(__x86_64__)…`  | Same concept, different CPU instruction |

---

## Why YieldWait is the default — laptop vs HFT server

### On a laptop (shared cores)

Your machine runs dozens of threads across shared cores — browser, IDE, your
producer thread, your consumer thread, all competing.

**With YieldWait (default):**
- Consumer calls `yield()` when ring is empty
- OS pauses it, runs something else, comes back in ~1–50 µs
- Safe — nothing deadlocks, cores are shared fairly

**With BusySpinWait on a laptop:**
- Consumer spins at 100% on some core
- OS might schedule the producer on the SAME core
- Producer can't make progress — consumer is eating the core
- Ring never fills → consumer spins forever → **deadlock**

YieldWait as the default **saves you from accidentally breaking it on a normal machine.**

---

### On an HFT server (isolated cores)

The server runs `isolcpus=2,3` at kernel boot — cores 2 and 3 are removed from
the OS scheduler entirely. Only your pinned threads run there.

**With YieldWait here:**
- Consumer sees empty ring, calls `yield()`
- OS has nothing else to schedule on that isolated core
- Comes back immediately but still added ~1–10 µs overhead
- Wasted latency for no reason

**With BusySpinWait here:**
- Consumer sees empty ring, does PAUSE and checks again
- Nanoseconds later producer writes a message
- Consumer sees it on the very next iteration
- **< 1 µs reaction time**

---

### The conclusion

`YieldWait` as default = *"safe for everyone out of the box."*

`BusySpinWait` = opt-in when you know you have a dedicated isolated core:
```cpp
ring.push_blocking<BusySpinWait>(val);  // you asked for it explicitly
```

The dangerous option requires a conscious choice. The safe option is the default.
This is good API design.

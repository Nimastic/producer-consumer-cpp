# Phase 1 Notes — SPSC Ring Buffer

## How to compile and run the test

```bash
cd /Users/jerielchan/Documents/Nimastic/Producer-Consumer-Cpp
g++ -std=c++20 -O2 -pthread test_spsc.cpp -o test_spsc && ./test_spsc
```

---

## Memory Ordering — why each operation uses what it uses

### The one-sentence rule
> `release` goes on the store that **signals "I'm done writing"**.  
> `acquire` goes on the load that **receives that signal**.  
> They must be on the **same variable** to form a pair.

---

### The relay race analogy

Think of two runners passing a baton:

```
Runner A (producer)   →   hands baton   →   Runner B (consumer)

A does work
A store(RELEASE) ─────────────────────────► B load(ACQUIRE)
                                             B does work
```

- `RELEASE` = "I've finished writing. Here's the baton (new tail_ value)."  
- `ACQUIRE` = "I've got the baton. Now I'm allowed to read what A wrote."

The **baton** in the ring buffer is `tail_`.  
Producer releases it. Consumer acquires it.

---

### PUSH — producer's job

```cpp
const std::size_t t = tail_.load(std::memory_order_relaxed);
```
**relaxed** — only the producer ever writes `tail_`. No other thread sends a signal
through `tail_` to the producer. No ordering needed. Just read our own counter.

```cpp
if (t - head_.load(std::memory_order_relaxed) == N)
    return false;
```
**relaxed** — reading `head_` to check if the ring is full. Approximate is fine here.
Worst case: we think it's full when it's actually not → we return false one time too early.
That's a harmless spurious miss, not a correctness bug.

```cpp
slots_[t & (N - 1)] = val;
tail_.store(t + 1, std::memory_order_release);
```
**release** — we just wrote `val` into the slot. The `release` on `tail_.store` is the
baton handoff. It guarantees: *"everything I wrote above this line (including slot data)
is visible to any thread that does an acquire load on tail_."*

Without `release`, the CPU could reorder the slot write to AFTER the tail_ update.
The consumer would see the new tail_ value but read garbage from the slot.

---

### POP — consumer's job

```cpp
const std::size_t h = head_.load(std::memory_order_relaxed);
```
**relaxed** — only the consumer ever writes `head_`. Same reason as producer and `tail_`.
Just reading our own counter.

```cpp
if (tail_.load(std::memory_order_acquire) - h == 0)
    return false;
```
**acquire** — this is where the baton is received. When we see `tail_` has advanced,
the `acquire` guarantees: *"I now see everything the producer wrote before its release store."*
That means `slots_[h & (N-1)]` is guaranteed to contain the value the producer wrote.

Without `acquire`, the CPU could read the slot data BEFORE seeing the updated tail_.
We'd read stale/garbage data even though the producer already wrote it.

```cpp
out = slots_[h & (N - 1)];
head_.store(h + 1, std::memory_order_relaxed);
```
**relaxed** — we advance our own cursor. Nobody else reads `head_` with an acquire in
this simple version, so no ordering is needed. Just updating our own counter.

---

## The full picture

```
PRODUCER                                    CONSUMER

tail_.load(relaxed)   ← own cursor         head_.load(relaxed)   ← own cursor
head_.load(relaxed)   ← full check?        tail_.load(ACQUIRE)   ← baton received?
slots_[t&(N-1)] = val ← write data         out = slots_[h&(N-1)] ← read data (safe now)
tail_.store(RELEASE)  ← hand baton ──────► head_.store(relaxed)  ← advance own cursor
```

Only one acquire/release pair exists. It's on `tail_`.
That single pair synchronises all the data written to the slot.

---

## What the slot index formula does

```cpp
slots_[t & (N - 1)]
```

`t` is the cursor — it grows forever (0, 1, 2, ... 8, 9, 10 ...).
`N` is the array size (e.g. 8). Array indices must stay in `[0, N-1]`.

`t & (N-1)` = `t % N` using a bitmask instead of division.
Works because N is a power of 2 — `(N-1)` is always all-ones in binary:

```
N = 8  →  N-1 = 0b0111

t =  0  →  0 & 7 = 0
t =  7  →  7 & 7 = 7
t =  8  →  8 & 7 = 0   ← wraps back to slot 0
t = 15  → 15 & 7 = 7
t = 16  → 16 & 7 = 0   ← wraps again
```

---

## Summary — Phase 1 complete

| What | Code | Why |
|------|------|-----|
| Fixed array | `T slots_[N]` | No heap, no allocation |
| Power-of-2 guard | `static_assert((N & (N-1)) == 0)` | Enables bitmask indexing |
| Trivially copyable guard | `static_assert(is_trivially_copyable_v<T>)` | No heap pointers in slots |
| Separate cache lines | `alignas(64)` on `tail_` and `head_` | Prevents false sharing |
| Slot index | `cursor & (N-1)` | Wrap-around without modulo |
| Full | `tail_ - head_ == N` | Producer is one lap ahead |
| Empty | `tail_ - head_ == 0` | Cursors at same position |
| Handoff | `tail_.store(RELEASE)` → `tail_.load(ACQUIRE)` | The baton |

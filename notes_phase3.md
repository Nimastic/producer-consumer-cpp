# Phase 3 Notes — MPSC Disruptor Extension

## The Problem

SPSC is incredibly fast but limited to **one** producer. In real systems, you often have multiple network threads (feed handlers) receiving orders and pushing them to a single matching engine thread. 

We need to extend our ring buffer to support **Multiple Producers, Single Consumer (MPSC)** without adding locks or ruining performance.

---

## What changes from SPSC to MPSC?

The fundamental array structure, slot indexing (`t & (N-1)`), and the consumer's behavior remain exactly the same. The only thing that changes is **how producers get their slot index**.

| SPSC | MPSC Disruptor |
|------|---------------|
| 1 `tail_` cursor owned exclusively by 1 producer. | 1 `producer_cursor_` **shared** by ALL producers. |
| Producer reads `tail_`, writes data, writes new `tail_`. | Producers **claim** a ticket from `producer_cursor_` using `fetch_add`. |
| 1 `head_` cursor owned by 1 consumer. | 1 `consumer_cursor_` owned by 1 consumer. |

---

## `fetch_add` vs CAS (Compare-And-Swap)

If multiple producers share a cursor, they need a safe way to claim the next available index without stepping on each other.

### The CAS Approach (Slow under contention)
CAS relies on a retry loop: "Read the cursor. Do some math. Update the cursor ONLY IF it hasn't changed since I read it."
If 10 producers try to CAS at the exact same moment, exactly **one** succeeds. The other 9 fail, reload the new value, and try again. Under heavy load, this wastes massive amounts of CPU cycles on failed retries.

### The `fetch_add` Approach (Fast, NO retries)
`fetch_add(1)` is a magic hardware instruction. It atomically adds 1 to the cursor and returns the **old** value. 
If 3 producers call it at the exact same time:
- Producer A instantly gets `0`
- Producer B instantly gets `1`
- Producer C instantly gets `2`

Every producer gets a guaranteed, unique sequence number instantly. There is no loop, and it never fails. It gives us O(1) lock-free claiming.

---

## The Per-Slot Sequence Number (`seq`)

**Why can't the consumer just check `producer_cursor_` to know if data is ready?**

Because MPSC breaks the timing assumptions! 
1. Producer A calls `fetch_add` and claims slot `0`. `producer_cursor_` is now `1`.
2. Producer B calls `fetch_add` and claims slot `1`. `producer_cursor_` is now `2`.
3. Producer B is fast and writes its data to slot `1` immediately.
4. Producer A got suspended by the OS and hasn't written to slot `0` yet.

If the consumer looks at `producer_cursor_`, it sees `2` and assumes slots `0` and `1` are full. It tries to read slot `0` and gets garbage because Producer A hasn't written yet.

### The Solution: Independent `seq` per Slot
We stop relying on global cursors to signal data readiness. Instead, every single slot gets its own atomic `seq`.
- Producer A claims index `t`.
- Producer A writes data to its slot.
- Producer A stores `t + 1` into the slot's `seq` with `release`. This signals: *"THIS specific slot is ready."*
- The consumer checks the next slot's `seq` with `acquire`.

The consumer doesn't care which producer wrote the slot or in what order they finished. It just waits for the next slot to say "I'm ready".

---

## The Slot State Machine

This is the exact same concept as Phase 1, but now managed by the producers claiming indices rather than a single producer advancing a tail.

`slots[index].seq` tracks what "round" the slot is in.

| State | Condition | Who updates? | What it means |
|-------|-----------|--------------|---------------|
| **EMPTY** | `slot.seq == t` | Consumer | Consumer finished reading from the previous round (or initial state). Producer can safely write here. |
| **FULL** | `slot.seq == t + 1` | Producer | Producer finished writing data. Consumer can safely read here. |
| **FREED** | `slot.seq == t + N`| Consumer | Consumer finished reading. It sets the `seq` to what the producer will look for in the *next* wrap-around round. |

### The Perpetual Spin Loop
When a producer claims index `t`, it MUST wait until `slot.seq == t`.
```cpp
while (slot.seq.load(std::memory_order_acquire) != t) {
    // Spin! (Or use a wait strategy)
}
```
If the consumer is keeping up, `seq` will already equal `t`. If producers are much faster than the consumer and lap the ring, `seq` will still hold old data. The producer handles this by spinning here until the consumer reads the old data and updates `seq`. This forms a natural backpressure mechanism.

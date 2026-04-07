#pragma once
// ═══════════════════════════════════════════════════════════════════════════
//  STEP 1 (ANNOTATED) — SPSC Lock-Free Ring Buffer
//
//  Read this AFTER you have written your own version in step1_spsc_ring.hpp
//  Every design choice is annotated with WHY — these are the concepts that
//  come up in HFT interviews.
// ═══════════════════════════════════════════════════════════════════════════

#include <atomic>
#include <cstddef>
#include <optional>
#include <type_traits>

namespace learn {

// ── CACHE_LINE ────────────────────────────────────────────────────────────
// x86 uses 64-byte cache lines. ARM Cortex-A also uses 64. Most production
// HFT code hardcodes 64 rather than using std::hardware_destructive_
// interference_size (which isn't always available pre-C++17 and sometimes
// has wrong values on some platforms).
static constexpr std::size_t CACHE_LINE = 64;

template <typename T, std::size_t N>
class SPSCRingBuffer {

    // ── STATIC ASSERTIONS ─────────────────────────────────────────────────

    // WHY power-of-2: index = seq & (N-1) is 1 CPU cycle (AND instruction).
    // index = seq % N requires an integer division instruction (~20–30 cycles
    // on modern x86). In a tight loop processing 10M events/sec this matters.
    static_assert((N & (N - 1)) == 0, "N must be a power of 2");

    // WHY trivially copyable: the ring buffer copies T by value into the slot.
    // If T had a vtable pointer, copying it between threads would give a
    // dangling pointer to the originating thread's virtual dispatch table.
    // If T had a std::string or std::shared_ptr, copy involves heap allocation
    // or reference counting — both are non-deterministic and slow.
    // Trivially copyable = copy as raw bytes. Safe, fast, predictable.
    static_assert(std::is_trivially_copyable_v<T>,
                  "T must be trivially copyable to live safely in ring slots");

    // ── SLOT ──────────────────────────────────────────────────────────────
    //
    // WHY alignas(CACHE_LINE) on Slot:
    //   Without this, two adjacent slots share a cache line. If the producer
    //   is writing to slot[0] and the consumer is reading slot[1], they are
    //   writing to the SAME cache line → false sharing → 100-200ns per access.
    //   With alignment each slot occupies its own 64-byte cache line.
    //
    // SLOT STATE MACHINE (this is the heart of the algorithm):
    //
    //   State         Condition on seq      Meaning
    //   ─────────     ─────────────────     ────────────────────────────────
    //   EMPTY         seq == index           Producer can write here
    //   FULL          seq == index + 1       Consumer can read here
    //   CONSUMED      seq == index + N       Next round: producer can write
    //
    //   The index of a slot = seq & (N-1).
    //   On construction, slot[i].seq = i  → all slots start EMPTY.
    //
    struct alignas(CACHE_LINE) Slot {
        std::atomic<std::size_t> seq{0};
        T data;
    };

    // ── CURSORS ───────────────────────────────────────────────────────────
    //
    // WHY alignas(CACHE_LINE) on EACH cursor separately:
    //   The producer writes tail_ frequently. The consumer writes head_
    //   frequently. If they shared a cache line, each write by one thread
    //   would invalidate the cache line for the other thread (false sharing),
    //   even though they NEVER read each other's cursor in the hot path.
    //
    //   This is the most important layout decision in the whole file.
    //   Without it: ~200ns per push/pop on a cold cache line.
    //   With it: ~5-20ns per push/pop (L1 cache hit).
    //
    // WHY relaxed reads of our own cursor:
    //   The producer is the ONLY writer of tail_. Only it reads tail_ in the
    //   hot path. There is no ordering needed — it's reading its own local
    //   state. Same for consumer and head_.
    //
    alignas(CACHE_LINE) std::atomic<std::size_t> tail_{0}; // producer's cursor
    alignas(CACHE_LINE) std::atomic<std::size_t> head_{0}; // consumer's cursor
    Slot slots_[N];

public:
    SPSCRingBuffer() noexcept {
        // Initialize each slot's sequence to its physical index.
        // This puts all slots in the EMPTY state (seq == index).
        // relaxed: constructor runs single-threaded, no ordering needed.
        for (std::size_t i = 0; i < N; ++i)
            slots_[i].seq.store(i, std::memory_order_relaxed);
    }

    // Non-copyable: atomics can't be copied. Non-movable: slots_ is a stack array.
    SPSCRingBuffer(const SPSCRingBuffer&)            = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;

    // ── PUSH ──────────────────────────────────────────────────────────────
    // Called exclusively by the PRODUCER thread. Returns false if full.
    //
    // The 5-line protocol:
    //   1. Load our local cursor (relaxed — we own it)
    //   2. Compute the slot index from the cursor
    //   3. Check if the slot is EMPTY: seq == tail_  (ACQUIRE the consumer's release)
    //   4. Write the data
    //   5. Mark slot FULL: store seq = tail_+1  (RELEASE so consumer can see our data)
    //   6. Advance our cursor (relaxed — no ordering needed for the cursor itself)
    //
    bool push(const T& val) noexcept {
        // Step 1: read our local producer cursor.
        // relaxed: we are the only writer of tail_, so we always see our own last write.
        const std::size_t t = tail_.load(std::memory_order_relaxed);

        // Step 2: find the physical slot.
        // seq & (N-1) = seq % N, because N is a power of 2.
        Slot& slot = slots_[t & (N - 1)];

        // Step 3: check EMPTY condition.
        // The slot is empty when seq == t (the sequence equals our cursor value).
        // If seq != t, the buffer is FULL (seq == t - N + 1 would also be the
        // previous-round value, but unsigned arithmetic means seq < t means full).
        //
        // WHY ACQUIRE here:
        //   We need to see the consumer's write to slot.seq when it freed this slot
        //   (the consumer stored seq = head_ + N, which is a RELEASE store).
        //   The acquire/release pair ensures that when we see seq == t, we also
        //   see any data the consumer read from the slot before freeing it.
        //   In SPSC this mostly doesn't matter (the slot has no shared data we
        //   need from the consumer side), but the acquire is still REQUIRED to
        //   prevent the CPU from reordering our data write BEFORE the seq check.
        if (slot.seq.load(std::memory_order_acquire) != t)
            return false; // full

        // Step 4: write the data into the slot.
        // No memory ordering needed here — it's a plain data write. The ordering
        // is enforced by the release store in step 5.
        slot.data = val;

        // Step 5: mark the slot as FULL by storing (t + 1).
        // WHY RELEASE:
        //   This ensures that slot.data is visible to the consumer BEFORE the
        //   consumer sees seq == t+1. Without release, the CPU (or compiler)
        //   could reorder the data write AFTER the seq store, and the consumer
        //   might read garbage data even though it sees the "full" signal.
        //   RELEASE = "everything I wrote above this line is now visible."
        slot.seq.store(t + 1, std::memory_order_release);

        // Step 6: advance our cursor.
        // relaxed: the cursor is only read by us. The consumer never reads tail_.
        tail_.store(t + 1, std::memory_order_relaxed);
        return true;
    }

    // ── POP ───────────────────────────────────────────────────────────────
    // Called exclusively by the CONSUMER thread. Returns false if empty.
    //
    // The symmetric 5-line protocol:
    //   1. Load our local cursor (relaxed — we own it)
    //   2. Compute the slot index
    //   3. Check if slot is FULL: seq == head_+1  (ACQUIRE the producer's release)
    //   4. Read the data
    //   5. Mark slot EMPTY for next round: store seq = head_+N  (RELEASE)
    //   6. Advance our cursor (relaxed)
    //
    bool pop(T& out) noexcept {
        // Step 1 & 2.
        const std::size_t h = head_.load(std::memory_order_relaxed);
        Slot& slot = slots_[h & (N - 1)];

        // Step 3: check FULL condition.
        // The slot is full when seq == h + 1 (producer incremented it by 1 in push).
        // WHY ACQUIRE: mirrors the producer's RELEASE on slot.seq in push().
        //   We need to see the data the producer wrote BEFORE it stored seq=t+1.
        if (slot.seq.load(std::memory_order_acquire) != h + 1)
            return false; // empty

        // Step 4: read the data.
        out = std::move(slot.data);

        // Step 5: signal that the slot is free for the NEXT round.
        // WHY h + N and not h + 1?
        //   The same physical slot (at index h & (N-1)) will be reused after N
        //   more events. When the producer wraps around and tries to write to
        //   this slot again, it will check: seq == new_tail (which is h + N).
        //   Storing h + N now sets the seq to exactly what the producer will
        //   check for in the next round. This is the "generation counter" trick.
        //
        //   If we stored h + 1 instead: the producer would see seq == h+1 when
        //   the slot was FULL (not free). It would spin forever. Deadlock.
        //
        // WHY RELEASE: producer needs to see this write when gating on seq.
        slot.seq.store(h + N, std::memory_order_release);

        // Step 6: advance our cursor.
        head_.store(h + 1, std::memory_order_relaxed);
        return true;
    }

    // Optional: convenience overload returning std::optional
    std::optional<T> pop() noexcept {
        T val;
        if (pop(val)) return val;
        return std::nullopt;
    }

    // ── INTROSPECTION ─────────────────────────────────────────────────────
    // Note: these are approximate — by the time you read them, the values
    // may have changed. Only use for monitoring, not for flow control.
    std::size_t size() const noexcept {
        // Unsigned subtraction wraps correctly even at rollover.
        // acquire both: we want a consistent snapshot.
        const std::size_t t = tail_.load(std::memory_order_acquire);
        const std::size_t h = head_.load(std::memory_order_acquire);
        return t - h;
    }

    bool empty()    const noexcept { return size() == 0; }
    bool full()     const noexcept { return size() == N; }
    static constexpr std::size_t capacity() noexcept { return N; }
};

} // namespace learn

// ═══════════════════════════════════════════════════════════════════════════
//  INTERVIEW QUESTIONS — answer these without notes before moving to Step 2:
//
//  Q1: Why does pop() store (h + N) and not (h + 1)?
//  Q2: Why are tail_ and head_ each on their OWN 64-byte cache line?
//  Q3: What goes wrong if you use seq_cst instead of acquire/release?
//      (Answer: still correct, but 2-4x slower due to full memory fence)
//  Q4: What goes wrong if you use relaxed for the slot.seq load in push()?
//      (Answer: the CPU can reorder our data write BEFORE the seq check,
//       so we might overwrite a slot the consumer hasn't read yet)
//  Q5: Can you use this ring buffer if T = std::string? Why not?
//      (Answer: not trivially copyable — std::string has a heap pointer
//       and a size field. Copying across threads gives a dangling pointer)
// ═══════════════════════════════════════════════════════════════════════════

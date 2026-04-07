#pragma once
#include <atomic>
#include <cstddef>
#include <type_traits>

template <typename T, std::size_t N>
class MPSCRingBuffer {

    static_assert((N & (N - 1)) == 0, "N must be a power of 2");
    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");

    // ── Slot — defined INSIDE the class so it shares T ───────────────────
    // Each slot has its own sequence number.
    //
    // Slot state machine (same idea as Phase 1, but now PRODUCERS manage seq):
    //   seq == index          → slot is empty, producer can claim and write here
    //   seq == index + 1      → slot is published, consumer can read here
    //   seq == index + N      → consumer is done, slot wraps for the next round
    //
    // Why per-slot seq instead of a shared cursor?
    //   In MPSC, fetch_add claims a slot BEFORE writing data to it.
    //   Multiple producers write to different slots simultaneously.
    //   The consumer can't check producer_cursor_ to know if data is ready —
    //   a producer might have claimed slot 5 but not finished writing yet.
    //   Per-slot seq lets each producer signal "this specific slot is ready"
    //   independently of all other producers.
    struct Slot {
        T data;
        std::atomic<std::size_t> seq{0};
    };

    // ── Data ─────────────────────────────────────────────────────────────
    Slot slots_[N];
    // Slot must be defined above this line — C++ reads top-to-bottom.

    alignas(64) std::atomic<std::size_t> producer_cursor_{0};
    // SHARED between all producers. Each producer claims the next value
    // via fetch_add. No two producers ever get the same slot index.

    alignas(64) std::atomic<std::size_t> consumer_cursor_{0};
    // Owned exclusively by the single consumer.
    // Producer reads this to check if it would overwrite unconsumed data.

public:

    // Constructor: set each slot's seq to its index (puts all slots in EMPTY state)
    MPSCRingBuffer() {
        for (std::size_t i = 0; i < N; ++i)
            slots_[i].seq.store(i, std::memory_order_relaxed);
    }

    // ── PUSH (safe to call from MULTIPLE producer threads simultaneously) ──
    bool push(const T& val) {
        // Step 1: claim a unique slot index via fetch_add.
        // All producers call this at the same time — each gets a different t.
        // fetch_add is atomic: returns the old value and increments in one step.
        const std::size_t t = producer_cursor_.fetch_add(1, std::memory_order_relaxed);

        Slot& slot = slots_[t & (N - 1)];

        // Step 2: wait for the slot to be EMPTY (seq == t).
        // If seq != t, the consumer hasn't finished with this slot from a
        // previous round yet — spin until it does.
        // WHY acquire: we need to see the consumer's release store to seq.
        while (slot.seq.load(std::memory_order_acquire) != t)
            {} // spin

        // Step 3: write data into our claimed slot.
        slot.data = val;

        // Step 4: signal the consumer that this slot is FULL.
        // Store seq = t + 1 with release so consumer sees our data write.
        slot.seq.store(t + 1, std::memory_order_release);
        return true;
    }

    // ── POP (single consumer thread only) ─────────────────────────────────
    bool pop(T& out) {
        // Step 1: read our own cursor (consumer owns this exclusively).
        const std::size_t h = consumer_cursor_.load(std::memory_order_relaxed);

        Slot& slot = slots_[h & (N - 1)];

        // Step 2: check if the slot is FULL (seq == h + 1).
        // If not, the producer hasn't published this slot yet — return false.
        // WHY acquire: we need to see the producer's data write before reading it.
        if (slot.seq.load(std::memory_order_acquire) != h + 1)
            return false; // empty

        // Step 3: read the data.
        out = slot.data;

        // Step 4: mark slot as free for the NEXT round.
        // seq = h + N means: "free, ready for the producer to use in round 2"
        // WHY h + N: same reason as Phase 1 — same physical slot reused each round.
        slot.seq.store(h + N, std::memory_order_release);

        // Step 5: advance our cursor.
        consumer_cursor_.store(h + 1, std::memory_order_relaxed);
        return true;
    }
};
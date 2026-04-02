#pragma once
#include <atomic>
#include <cstddef>
#include <optional>
#include <type_traits>

// ─────────────────────────────────────────────────────────────────────────────
//  SPSCRingBuffer<T, N>
//
//  Single-Producer Single-Consumer lock-free ring buffer.
//
//  Key design decisions:
//  · N must be a power-of-2  →  index = seq & (N-1) is cheaper than modulo
//  · Each slot carries its own sequence number (Disruptor-style) so the
//    producer and consumer can determine full/empty without sharing a counter
//  · head_ and tail_ are on separate cache lines (alignas(64)) to eliminate
//    false sharing between the producer core and consumer core
//  · Acquire/release on the slot sequence is the only barrier needed;
//    no CAS, no mutex in the hot path
//
//  Memory ordering cheat-sheet used here:
//    relaxed  – load/store with no ordering constraints (local reads)
//    acquire  – "I see everything the releasing thread wrote before its store"
//    release  – "everything I wrote is visible before this store"
// ─────────────────────────────────────────────────────────────────────────────

namespace lmax {

static constexpr std::size_t CACHE_LINE = 64;

template <typename T, std::size_t N>
class SPSCRingBuffer {
    static_assert((N & (N - 1)) == 0, "N must be a power of 2");
    static_assert(std::is_nothrow_copy_assignable_v<T> ||
                  std::is_nothrow_move_assignable_v<T>,
                  "T must be nothrow copy- or move-assignable");

    // ── Slot ──────────────────────────────────────────────────────────────
    // seq encodes state:
    //   seq == index        → slot is empty, ready for producer
    //   seq == index + 1    → slot is full, ready for consumer
    //   seq == index + N    → consumer finished, slot wraps for next round
    struct alignas(CACHE_LINE) Slot {
        std::atomic<std::size_t> seq{0};
        T data;
    };

    // Separate cache lines for producer and consumer cursors
    alignas(CACHE_LINE) std::atomic<std::size_t> tail_{0}; // producer writes here
    alignas(CACHE_LINE) std::atomic<std::size_t> head_{0}; // consumer reads here
    Slot slots_[N];

public:
    SPSCRingBuffer() noexcept {
        for (std::size_t i = 0; i < N; ++i)
            slots_[i].seq.store(i, std::memory_order_relaxed);
    }

    // Non-copyable, non-movable (contains atomics)
    SPSCRingBuffer(const SPSCRingBuffer&)            = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;

    // ── push ──────────────────────────────────────────────────────────────
    // Returns false if the buffer is full (non-blocking).
    // Only call from the single producer thread.
    bool push(const T& val) noexcept {
        const std::size_t t = tail_.load(std::memory_order_relaxed);
        Slot& slot          = slots_[t & (N - 1)];

        // seq == t means slot is empty and ready
        if (slot.seq.load(std::memory_order_acquire) != t)
            return false; // buffer full

        slot.data = val;
        // Release: consumer will acquire this and see slot.data
        slot.seq.store(t + 1, std::memory_order_release);
        tail_.store(t + 1, std::memory_order_relaxed);
        return true;
    }

    bool push(T&& val) noexcept {
        const std::size_t t = tail_.load(std::memory_order_relaxed);
        Slot& slot          = slots_[t & (N - 1)];
        if (slot.seq.load(std::memory_order_acquire) != t)
            return false;
        slot.data = std::move(val);
        slot.seq.store(t + 1, std::memory_order_release);
        tail_.store(t + 1, std::memory_order_relaxed);
        return true;
    }

    // ── pop ───────────────────────────────────────────────────────────────
    // Returns false if the buffer is empty (non-blocking).
    // Only call from the single consumer thread.
    bool pop(T& out) noexcept {
        const std::size_t h = head_.load(std::memory_order_relaxed);
        Slot& slot          = slots_[h & (N - 1)];

        // seq == h + 1 means slot is full and ready
        if (slot.seq.load(std::memory_order_acquire) != h + 1)
            return false; // buffer empty

        out = std::move(slot.data);
        // Release: producer will acquire this and know the slot is free again
        // h + N advances the sequence to the next round
        slot.seq.store(h + N, std::memory_order_release);
        head_.store(h + 1, std::memory_order_relaxed);
        return true;
    }

    std::optional<T> pop() noexcept {
        T val;
        if (pop(val)) return val;
        return std::nullopt;
    }

    // ── Introspection ─────────────────────────────────────────────────────
    // Approximate (stale by the time you read it)
    std::size_t size() const noexcept {
        const std::size_t t = tail_.load(std::memory_order_acquire);
        const std::size_t h = head_.load(std::memory_order_acquire);
        return t - h; // unsigned wrap handles the case correctly
    }

    bool empty() const noexcept { return size() == 0; }
    bool full()  const noexcept { return size() == N; }

    static constexpr std::size_t capacity() noexcept { return N; }
};

} // namespace lmax

#pragma once
// tells the compiler: only include this file once per compilation unit

#include <atomic>
// std::atomic<T> — thread-safe reads/writes without a mutex
#include <cstddef>
// std::size_t — unsigned integer, big enough for any array index
#include <type_traits>
// std::is_trivially_copyable_v<T> — compile-time type check

template <typename T, std::size_t N>
class SPSCRingBuffer {

    // ── Compile-time guards ──────────────────────────────────────────────
    static_assert((N & (N - 1)) == 0, "N must be a power of 2");
    // Why: index = cursor & (N-1) only works when N is a power of 2.
    // e.g. N=8: (N-1)=0b0111 — masks off everything above bit 2.
    // e.g. N=10: (N-1)=0b1001 — not a clean mask, gives wrong indices.

    static_assert(std::is_trivially_copyable_v<T>, "T must be trivially copyable");
    // Why: the ring copies T into a slot by value.
    // If T contains a heap pointer (like std::string), both threads end up
    // pointing at the same heap block — one frees it, the other crashes.

    // ── Data ────────────────────────────────────────────────────────────
    T slots_[N];
    // Fixed array of N slots. No heap. Never grows.
    // To find the physical slot for cursor c: slots_[c & (N-1)]

    alignas(64) std::atomic<std::size_t> tail_{0};
    // Producer's cursor. ONLY the producer reads/writes tail_.
    // alignas(64) = own 64-byte cache line. Prevents false sharing with head_.

    alignas(64) std::atomic<std::size_t> head_{0};
    // Consumer's cursor. ONLY the consumer reads/writes head_.
    // alignas(64) = own cache line. Separate from tail_.

public:

    // ── PUSH (producer calls this) ───────────────────────────────────────
    // Returns false immediately if the buffer is full. Never blocks.
    bool push(const T& val) {
        const std::size_t t = tail_.load(std::memory_order_relaxed);  // read own cursor

        if (t - head_.load(std::memory_order_relaxed) == N)           // full?
            return false;

        slots_[t & (N - 1)] = val;                                    // write to slot

        tail_.store(t + 1, std::memory_order_release);                // SIGNAL: slot is ready
        return true;
    }

    // ── POP (consumer calls this) ────────────────────────────────────────
    // Returns false immediately if the buffer is empty. Never blocks.
    bool pop(T& out) {
        const std::size_t h = head_.load(std::memory_order_relaxed);  // read own cursor

        if (tail_.load(std::memory_order_acquire) - h == 0)           // RECEIVE signal, empty?
            return false;

        out = slots_[h & (N - 1)];                                    // read from slot

        head_.store(h + 1, std::memory_order_relaxed);                // advance own cursor
        return true;
    }
};


// A to B baton passing in a relay race
// A does work -> push to store.(release) into buffer
// B receives by load.(acquire) from buffer -> does work
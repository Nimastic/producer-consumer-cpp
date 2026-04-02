#pragma once
#include <atomic>
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>
#include "wait_strategy.hpp"

// ─────────────────────────────────────────────────────────────────────────────
//  Disruptor<T, N, MaxConsumers, WaitStrategy>
//
//  A simplified but faithful implementation of the LMAX Disruptor pattern.
//
//  Core ideas vs naive MPMC ring buffer:
//
//  1. PRODUCER CLAIM
//     Producers atomically fetch-add on a shared cursor to claim a slot index.
//     Multiple producers can be writing to different slots simultaneously.
//
//  2. PER-SLOT SEQUENCE (no shared head pointer)
//     Each slot has its own atomic sequence number. A consumer checks whether
//     its expected sequence has been published into that slot — it never
//     updates a shared head, so consumers don't contend with each other.
//
//  3. INDEPENDENT CONSUMER CURSORS
//     Each consumer tracks its own read position. A consumer can lap others
//     without waiting — unless you add a dependency chain (not shown here).
//     The ring blocks a producer only when it would overwrite a slot that
//     the slowest consumer hasn't yet read.
//
//  4. FALSE SHARING ELIMINATION
//     Cursors, the ring buffer array, and each slot sequence are all padded
//     to a full cache line.
//
//  Sequence state machine for slot at index i (same as SPSC but multi-round):
//    seq == i          → empty, ready for producer to claim
//    seq == i + 1      → published, ready for consumers to read
//    after consumer k: → consumer signals locally (no slot write needed)
//    next round:       → producer sees seq == i + N → slot is free again
//
// ─────────────────────────────────────────────────────────────────────────────

namespace lmax {

static constexpr std::size_t MAX_CONSUMERS = 16;

// ── Sequence ──────────────────────────────────────────────────────────────────
// A padded atomic counter. Padding prevents false sharing between
// the producer cursor, consumer cursors, and slot sequences.
struct alignas(CACHE_LINE) Sequence {
    std::atomic<std::int64_t> value{-1};

    std::int64_t get(std::memory_order mo = std::memory_order_acquire) const noexcept {
        return value.load(mo);
    }
    void set(std::int64_t v, std::memory_order mo = std::memory_order_release) noexcept {
        value.store(v, mo);
    }
    std::int64_t fetch_add(std::int64_t delta,
                           std::memory_order mo = std::memory_order_acq_rel) noexcept {
        return value.fetch_add(delta, mo);
    }
};

// ── Disruptor ─────────────────────────────────────────────────────────────────
template <
    typename T,
    std::size_t N,
    typename WaitStrategy = BusySpinWait
>
class Disruptor {
    static_assert((N & (N - 1)) == 0, "N must be a power of 2");

    // ── Slot ──────────────────────────────────────────────────────────────
    struct alignas(CACHE_LINE) Slot {
        std::atomic<std::int64_t> seq{0}; // published sequence
        T data;
    };

    // ── State ─────────────────────────────────────────────────────────────
    Slot             slots_[N];
    Sequence         producer_cursor_;        // highest claimed sequence
    std::size_t      num_consumers_{0};

    // Each consumer has its own cursor (what it has read up to)
    // Stored as raw Sequence objects in an array so we can iterate in O(1)
    alignas(CACHE_LINE) Sequence consumer_cursors_[MAX_CONSUMERS];

    WaitStrategy wait_;

    // ── Helpers ───────────────────────────────────────────────────────────
    static constexpr std::int64_t mask() noexcept {
        return static_cast<std::int64_t>(N) - 1;
    }

    Slot& slot_at(std::int64_t seq) noexcept {
        return slots_[seq & mask()];
    }

    // Minimum sequence across all registered consumers.
    // Producers must not advance past this to avoid overwriting unread data.
    std::int64_t min_consumer_cursor() const noexcept {
        std::int64_t min = std::numeric_limits<std::int64_t>::max();
        for (std::size_t i = 0; i < num_consumers_; ++i)
            min = std::min(min, consumer_cursors_[i].get());
        return min;
    }

public:
    // ── Consumer handle ───────────────────────────────────────────────────
    // Lightweight view handed to each consumer thread. Non-owning.
    class Consumer {
        Disruptor*  ring_;
        std::size_t id_;
        std::int64_t next_seq_{0}; // next sequence this consumer expects

    public:
        Consumer(Disruptor* ring, std::size_t id) noexcept
            : ring_{ring}, id_{id} {}

        // Try to read the next event. Returns false if none available.
        bool pop(T& out) noexcept {
            Slot& s = ring_->slot_at(next_seq_);
            // Wait until the slot's published sequence matches what we expect
            if (s.seq.load(std::memory_order_acquire) < next_seq_ + 1)
                return false;
            out = s.data;
            ring_->consumer_cursors_[id_].set(next_seq_);
            ++next_seq_;
            return true;
        }

        // Blocking pop — spins until an event is available
        T pop_blocking() noexcept {
            T val;
            while (!pop(val))
                ring_->wait_.wait();
            return val;
        }

        std::int64_t cursor() const noexcept { return next_seq_ - 1; }
    };

    // ── Setup ─────────────────────────────────────────────────────────────
    Disruptor() noexcept {
        // Init slot sequences to their index (same as SPSC)
        for (std::size_t i = 0; i < N; ++i)
            slots_[i].seq.store(static_cast<std::int64_t>(i),
                                std::memory_order_relaxed);
        producer_cursor_.set(-1, std::memory_order_relaxed);
    }

    Disruptor(const Disruptor&)            = delete;
    Disruptor& operator=(const Disruptor&) = delete;

    // Call once during setup (single-threaded) to register a consumer.
    // Returns a Consumer handle to pass to the consumer thread.
    Consumer add_consumer() {
        if (num_consumers_ >= MAX_CONSUMERS)
            throw std::runtime_error("Too many consumers");
        std::size_t id = num_consumers_++;
        consumer_cursors_[id].set(-1, std::memory_order_relaxed);
        return Consumer{this, id};
    }

    // ── Producer API ──────────────────────────────────────────────────────
    // Blocking publish (spins if ring full). Safe to call from multiple
    // producer threads simultaneously.
    //
    // Why gate on min_consumer_cursor() and NOT on slot.seq?
    //
    //   In the SPSC ring, the consumer wrote back to slot.seq after reading,
    //   which let the producer know the slot was free.  In the Disruptor,
    //   consumers NEVER touch slot.seq — the producer owns it exclusively.
    //   So the producer must track consumer progress via the independent
    //   consumer_cursors_ array.  Once every consumer has read past
    //   (seq - N), the slot at (seq & mask) is safe to overwrite.
    bool publish(const T& val) noexcept {
        std::int64_t seq = producer_cursor_.fetch_add(1) + 1;

        // Wait until the slowest consumer has cleared the slot we are about
        // to overwrite.  Initial consumer cursor = -1, so this passes freely
        // for the first N publishes.
        const std::int64_t wrap_point = seq - static_cast<std::int64_t>(N);
        while (min_consumer_cursor() < wrap_point)
            wait_.wait();

        Slot& s  = slot_at(seq);
        s.data   = val;
        s.seq.store(seq + 1, std::memory_order_release);
        return true;
    }

    bool publish(T&& val) noexcept {
        std::int64_t seq = producer_cursor_.fetch_add(1) + 1;
        const std::int64_t wrap_point = seq - static_cast<std::int64_t>(N);
        while (min_consumer_cursor() < wrap_point)
            wait_.wait();
        Slot& s  = slot_at(seq);
        s.data   = std::move(val);
        s.seq.store(seq + 1, std::memory_order_release);
        return true;
    }

    // ── Introspection ─────────────────────────────────────────────────────
    std::size_t num_consumers() const noexcept { return num_consumers_; }
    static constexpr std::size_t capacity() noexcept { return N; }
};

} // namespace lmax

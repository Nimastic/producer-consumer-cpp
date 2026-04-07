#pragma once
// ═══════════════════════════════════════════════════════════════════════════
//  STEP 3 — Disruptor-Style MPSC Extension (annotated)
//
//  Goal: extend SPSC to multiple producers using `fetch_add` claim.
//
//  Key new concepts vs SPSC:
//    1. Shared producer_cursor_ claimed via fetch_add (no CAS needed)
//    2. Per-consumer independent cursors (consumers don't share a head)
//    3. Wrap-around gating: producer checks min_consumer_cursor()
//       BEFORE overwriting a slot (not slot.seq — consumers don't write it)
//
//  STATE TRANSITION (same state machine, different role assignments):
//    SPSC:       producer writes seq, consumer reads then writes seq (frees slot)
//    Disruptor:  producer writes seq, consumer NEVER writes seq
//                → producer must gate on consumer_cursors_ instead
//
//  WHY THIS MATTERS:
//    In the Disruptor, consumers are independent readers — they DON'T
//    coordinate with each other through a shared counter. Each consumer
//    tracks its own position. The producer must ensure it doesn't lap the
//    SLOWEST consumer.
// ═══════════════════════════════════════════════════════════════════════════

#include <atomic>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include "step2_wait_strategy.hpp"

namespace learn {

// ── Sequence ──────────────────────────────────────────────────────────────
// A padded atomic int64 used for producer and consumer cursors.
//
// WHY alignas(CACHE_LINE):
//   Each cursor is written by a different thread.
//   Without padding, all cursors share a cache line → false sharing.
//   Every producer write to producer_cursor_ would invalidate the cache
//   line holding consumer_cursors_[0], [1], etc., and vice versa.
//
// WHY int64 (signed) instead of size_t (unsigned):
//   The LMAX Disruptor uses int64 starting from -1. This makes the initial
//   state (no items published) expressible as -1, and the first item is at
//   sequence 0. Comparisons are simpler with signed arithmetic.
//
struct alignas(CACHE_LINE) Sequence {
    std::atomic<std::int64_t> value{-1};

    std::int64_t get(std::memory_order mo = std::memory_order_acquire) const noexcept {
        return value.load(mo);
    }
    void set(std::int64_t v, std::memory_order mo = std::memory_order_release) noexcept {
        value.store(v, mo);
    }

    // fetch_add: atomically increment and return OLD value.
    // Used by producers to claim a slot: each gets a unique sequence number.
    // WHY acq_rel: producers need to see each other's previous claims.
    std::int64_t fetch_add(std::int64_t delta,
                           std::memory_order mo = std::memory_order_acq_rel) noexcept {
        return value.fetch_add(delta, mo);
    }
};

// ── Disruptor ─────────────────────────────────────────────────────────────
static constexpr std::size_t MAX_CONSUMERS = 16;

template <
    typename T,
    std::size_t N,
    typename WaitStrategy = YieldWait  // YieldWait default: safer for multi-thread demos
>
class Disruptor {
    static_assert((N & (N - 1)) == 0, "N must be a power of 2");
    static_assert(std::is_trivially_copyable_v<T>);

    // ── Slot ──────────────────────────────────────────────────────────────
    // Same structure as SPSC, but consumers NEVER write to slot.seq.
    // Only the producer writes seq after publishing.
    // Consumers signal their progress through consumer_cursors_ instead.
    struct alignas(CACHE_LINE) Slot {
        std::atomic<std::int64_t> seq{0};
        T data;
    };

    Slot        slots_[N];
    Sequence    producer_cursor_;                       // claimed sequence (highest claimed)
    std::size_t num_consumers_{0};

    // WHY array of Sequence (each alignas(64)):
    //   Each consumer cursor is updated frequently by ITS consumer thread.
    //   Padding prevents false sharing between consumer cursors.
    //   Also prevents false sharing between consumer cursors and producer_cursor_.
    alignas(CACHE_LINE) Sequence consumer_cursors_[MAX_CONSUMERS];

    WaitStrategy wait_;

    // ── Helpers ───────────────────────────────────────────────────────────
    static constexpr std::int64_t mask() noexcept {
        return static_cast<std::int64_t>(N) - 1;
    }

    Slot& slot_at(std::int64_t seq) noexcept {
        return slots_[seq & mask()];
    }

    // THE KEY GATE: find the slowest consumer.
    //
    // WHY min_consumer_cursor() and NOT slot.seq:
    //   In the SPSC ring, when a consumer finished reading a slot, it wrote
    //   back to slot.seq to signal "free". The producer could then check
    //   slot.seq to know the slot was available.
    //
    //   In the Disruptor, consumers NEVER write to slot.seq. The producer
    //   is the SOLE writer of slot.seq. So the producer cannot check slot.seq
    //   to determine if a consumer has finished — that information would
    //   show our OWN previous write, not the consumer's progress.
    //
    //   Instead, each consumer updates its own consumer_cursors_[id] after
    //   reading. The producer checks that ALL consumers have advanced past
    //   (seq - N) before overwriting the slot at that position.
    //
    //   THE BUG WE CAUGHT (from claudenotes.md):
    //   The first version of this code gated on slot.seq < expected_seq.
    //   This was wrong: slot.seq tracks producer writes, not consumer reads.
    //   On wrap-around, the producer would overwrite a slot the consumer
    //   hadn't read yet → data loss, FIFO violations.
    //
    std::int64_t min_consumer_cursor() const noexcept {
        std::int64_t min = std::numeric_limits<std::int64_t>::max();
        for (std::size_t i = 0; i < num_consumers_; ++i)
            min = std::min(min, consumer_cursors_[i].get());
        return min;
    }

public:
    // ── Consumer handle ───────────────────────────────────────────────────
    //
    // THE KEY INSIGHT:
    //   Each consumer has its own next_seq_ cursor. Consumers are fully
    //   independent — they NEVER contend with each other. There is no
    //   shared head pointer being CAS'd or fetch_add'd by consumers.
    //
    //   Consumer 0 might be at sequence 5000.
    //   Consumer 1 might be at sequence 4999.
    //   They proceed at their own pace.
    //
    //   The PRODUCER is constrained: it cannot publish sequence N+minCursor
    //   until ALL consumers have read past minCursor.
    //
    class Consumer {
        Disruptor*   ring_;
        std::size_t  id_;
        std::int64_t next_seq_{0}; // next sequence this consumer expects

    public:
        Consumer(Disruptor* ring, std::size_t id) noexcept
            : ring_{ring}, id_{id} {}

        // Non-blocking pop. Returns false if no event available yet.
        bool pop(T& out) noexcept {
            Slot& s = ring_->slot_at(next_seq_);

            // WHY check seq < next_seq_ + 1 (not seq == next_seq_ + 1):
            //   Multiple producers may publish non-consecutively. We check
            //   >= rather than == to handle the case where a slow producer
            //   publishes out of order (rare but possible with fetch_add +
            //   concurrent writes). The strict equality check from SPSC
            //   is still correct for most cases.
            if (s.seq.load(std::memory_order_acquire) < next_seq_ + 1)
                return false; // not published yet

            out = s.data;

            // Update OUR cursor — this is what the producer reads in
            // min_consumer_cursor() to determine if it can overwrite.
            // WHY release: producer needs to see this update immediately.
            ring_->consumer_cursors_[id_].set(next_seq_);
            ++next_seq_;
            return true;
        }

        // Blocking pop with wait strategy
        T pop_blocking() noexcept {
            T val;
            while (!pop(val))
                ring_->wait_.wait();
            return val;
        }

        std::int64_t cursor() const noexcept { return next_seq_ - 1; }
    };

    // ── Constructor ───────────────────────────────────────────────────────
    Disruptor() noexcept {
        // Same as SPSC: initialize slot[i].seq = i (EMPTY state).
        for (std::size_t i = 0; i < N; ++i)
            slots_[i].seq.store(static_cast<std::int64_t>(i), std::memory_order_relaxed);

        // Producer cursor starts at -1. First publish increments to 0.
        producer_cursor_.set(-1, std::memory_order_relaxed);
    }

    Disruptor(const Disruptor&)            = delete;
    Disruptor& operator=(const Disruptor&) = delete;

    // ── Setup (single-threaded, before starting any threads) ──────────────
    Consumer add_consumer() {
        if (num_consumers_ >= MAX_CONSUMERS)
            throw std::runtime_error("Too many consumers registered");
        std::size_t id = num_consumers_++;
        consumer_cursors_[id].set(-1, std::memory_order_relaxed);
        return Consumer{this, id};
    }

    // ── Producer API ──────────────────────────────────────────────────────
    //
    // MULTI-PRODUCER CLAIM PROTOCOL:
    //
    //   Step 1: Atomically claim a sequence number via fetch_add.
    //           Multiple producers call this simultaneously.
    //           Each gets a UNIQUE sequence number. No two producers ever
    //           get the same sequence. No retry. No ABA problem.
    //
    //   WHY fetch_add beats CAS here:
    //     CAS (compare-and-swap) for claiming a sequence would be:
    //       do { old = cursor; } while (!CAS(cursor, old, old+1));
    //     Under high contention, multiple threads read the same old value,
    //     only ONE CAS succeeds, everyone else retries → O(N) retries per slot.
    //     fetch_add is a single atomic read-modify-write. Always succeeds.
    //     No retries. O(1) per producer.
    //
    //   Step 2: Wait for slowest consumer to clear the slot we'll overwrite.
    //           wrap_point = seq - N.
    //           If min_consumer_cursor() < wrap_point, the slowest consumer
    //           hasn't read the slot at (seq & mask) yet → spin.
    //
    //   Step 3: Write data to the slot.
    //
    //   Step 4: Publish by storing seq+1 to slot.seq (release).
    //           Consumers check slot.seq >= their next_seq + 1 to detect publish.
    //
    bool publish(const T& val) noexcept {
        // Step 1: claim — atomic fetch_add returns the OLD value.
        std::int64_t seq = producer_cursor_.fetch_add(1) + 1;

        // Step 2: wait for slowest consumer to clear the slot.
        const std::int64_t wrap_point = seq - static_cast<std::int64_t>(N);
        while (min_consumer_cursor() < wrap_point)
            wait_.wait(); // spin with chosen wait strategy

        // Step 3: write
        Slot& s = slot_at(seq);
        s.data  = val;

        // Step 4: publish with release ordering
        s.seq.store(seq + 1, std::memory_order_release);
        return true;
    }

    bool publish(T&& val) noexcept {
        std::int64_t seq = producer_cursor_.fetch_add(1) + 1;
        const std::int64_t wrap_point = seq - static_cast<std::int64_t>(N);
        while (min_consumer_cursor() < wrap_point)
            wait_.wait();
        Slot& s = slot_at(seq);
        s.data  = std::move(val);
        s.seq.store(seq + 1, std::memory_order_release);
        return true;
    }

    std::size_t num_consumers() const noexcept { return num_consumers_; }
    static constexpr std::size_t capacity() noexcept { return N; }
};

} // namespace learn

// ═══════════════════════════════════════════════════════════════════════════
//  INTERVIEW QUESTIONS:
//
//  Q1: Why can't consumers use a shared head pointer with fetch_add
//      (like producers use fetch_add on producer_cursor_)?
//      (Answer: they CAN — that's MPSC. But then they're not "independent
//       consumers each seeing ALL events" — they're load-balancing consumers
//       each seeing SOME events. The Disruptor supports both models.)
//
//  Q2: Why does the consumer check seq < next_seq_+1 (less-than)
//      instead of seq != next_seq_+1 (not-equal)?
//      (Answer: with multiple producers publishing at different speeds,
//       seq might jump ahead by more than 1. Less-than is safer.)
//
//  Q3: What is the wraparound bug that was caught in testing?
//      (Answer: gating on slot.seq instead of min_consumer_cursor.
//       slot.seq only reflects the producer's last write, not whether
//       the consumer has read it. The producer could overwrite unconsumed data.)
//
//  Q4: What is the minimum sequence number for the first published event? Why?
//      (Answer: 0. producer_cursor_ starts at -1. fetch_add(1)+1 = 0.)
//
//  Q5: Can you have a Disruptor with 0 consumers? What happens?
//      (Answer: min_consumer_cursor() returns INT64_MAX → wrap_point check
//       always passes → producer can overwrite any slot freely. Data is lost
//       but the producer doesn't deadlock. This is a design choice.)
// ═══════════════════════════════════════════════════════════════════════════

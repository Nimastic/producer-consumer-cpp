#pragma once
#include <atomic>
#include <thread>
#include <functional>
#include <cstdio>

#include "spsc_ring.hpp"
#include "order_book.hpp"
#include "order.hpp"
#include "thread_affinity.hpp"

// ─────────────────────────────────────────────────────────────────────────────
//  MatchingEngine
//
//  Wires together the SPSC ring buffer and the LimitOrderBook into the
//  canonical single-threaded matching engine pattern used in HFT:
//
//  ┌─────────────────┐    SPSC ring     ┌────────────────────┐
//  │  FeedHandler    │  ─ OrderEvent ─► │  MatchingEngine    │
//  │  (net thread)   │                  │  (matching thread) │
//  └─────────────────┘                  └─────────┬──────────┘
//                                                 │  SPSC ring
//                                                 ▼
//                                        ┌──────────────────┐
//                                        │  Strategy / Risk │
//                                        │  (fill thread)   │
//                                        └──────────────────┘
//
//  The matching thread never allocates memory, takes a lock, or does I/O.
//  It just: read event → apply to book → maybe emit fill.
//
//  Ring sizes are powers of 2. Default 4096 = 4K slots, each 32 bytes
//  → 128 KB per ring, comfortably in L2.
// ─────────────────────────────────────────────────────────────────────────────

namespace lob {

static constexpr std::size_t ORDER_RING_SIZE = 1 << 12; // 4096 slots
static constexpr std::size_t FILL_RING_SIZE  = 1 << 11; // 2048 slots

class MatchingEngine {
    // ── Rings ─────────────────────────────────────────────────────────────
    lmax::SPSCRingBuffer<OrderEvent, ORDER_RING_SIZE> order_ring_;
    lmax::SPSCRingBuffer<Fill,       FILL_RING_SIZE>  fill_ring_;

    // ── State ─────────────────────────────────────────────────────────────
    LimitOrderBook book_;
    std::atomic<bool> running_{false};
    std::thread matching_thread_;

    // Stats
    std::atomic<uint64_t> events_processed_{0};
    std::atomic<uint64_t> ring_full_drops_{0};

    // ── Matching thread loop ───────────────────────────────────────────────
    void run() {
        OrderEvent ev;
        while (running_.load(std::memory_order_relaxed)) {
            if (!order_ring_.pop(ev)) {
                // Empty ring — emit a PAUSE hint rather than burning pure cycles
#if defined(__x86_64__)
                __builtin_ia32_pause();
#endif
                continue;
            }

            dispatch(ev);
            events_processed_.fetch_add(1, std::memory_order_relaxed);
        }

        // Drain remaining events before exit
        while (order_ring_.pop(ev)) {
            dispatch(ev);
            events_processed_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void dispatch(const OrderEvent& ev) {
        switch (ev.type) {
        case OrderEvent::Type::NewOrder:
            book_.new_order(ev.order_id, ev.side, ev.order_type,
                            ev.price, ev.qty);
            break;
        case OrderEvent::Type::Cancel:
            book_.cancel(ev.order_id);
            break;
        case OrderEvent::Type::Modify:
            book_.modify(ev.order_id, ev.price, ev.new_qty);
            break;
        }
    }

public:
    explicit MatchingEngine() {
        // Install fill callback: push fills into fill ring
        book_ = LimitOrderBook{
            [this](const Fill& f) {
                // Best-effort: if fill ring is full, drop (shouldn't happen
                // in a properly sized system)
                if (!fill_ring_.push(f))
                    ring_full_drops_.fetch_add(1, std::memory_order_relaxed);
            },
            [](OId id, const char* reason) {
                std::fprintf(stderr, "[LOB] reject order=%lu: %s\n", id, reason);
            }
        };
    }

    ~MatchingEngine() { stop(); }

    // ── Lifecycle ─────────────────────────────────────────────────────────

    // Start the matching thread. Optionally pin to a CPU core.
    void start(int pin_core = -1) {
        running_.store(true, std::memory_order_release);
        matching_thread_ = std::thread([this]{ run(); });
        if (pin_core >= 0)
            lmax::pin_thread(matching_thread_, pin_core);
    }

    void stop() {
        running_.store(false, std::memory_order_release);
        if (matching_thread_.joinable())
            matching_thread_.join();
    }

    // ── Feed handler API (producer side) ──────────────────────────────────
    // Call from the network/feed thread. Non-blocking — returns false if ring full.

    bool submit(const OrderEvent& ev) {
        return order_ring_.push(ev);
    }

    bool submit_new(OId id, Side side, OrderType otype, Price price, Qty qty) {
        return order_ring_.push(OrderEvent{
            .type       = OrderEvent::Type::NewOrder,
            .order_type = otype,
            .side       = side,
            .order_id   = id,
            .price      = price,
            .qty        = qty,
        });
    }

    bool submit_cancel(OId id) {
        return order_ring_.push(OrderEvent{
            .type     = OrderEvent::Type::Cancel,
            .order_id = id,
        });
    }

    bool submit_modify(OId id, Price new_price, Qty new_qty) {
        return order_ring_.push(OrderEvent{
            .type     = OrderEvent::Type::Modify,
            .order_id = id,
            .price    = new_price,
            .new_qty  = new_qty,
        });
    }

    // ── Strategy API (consumer side) ──────────────────────────────────────
    // Call from the strategy/risk thread. Non-blocking.

    bool poll_fill(Fill& out) {
        return fill_ring_.pop(out);
    }

    // ── Introspection (call only when matching thread is idle/stopped) ─────
    const LimitOrderBook& book() const { return book_; }
    LimitOrderBook&       book()       { return book_; }

    uint64_t events_processed() const {
        return events_processed_.load(std::memory_order_relaxed);
    }
    uint64_t ring_full_drops() const {
        return ring_full_drops_.load(std::memory_order_relaxed);
    }
};

} // namespace lob

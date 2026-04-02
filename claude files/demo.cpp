#include <cstdio>
#include <thread>
#include <chrono>
#include <random>
#include <atomic>
#include <vector>

#include "../include/matching_engine.hpp"

// ─────────────────────────────────────────────────────────────────────────────
//  Simulated market session
//
//  Demonstrates the full pipeline:
//    FeedHandler thread  → SPSC ring → MatchingEngine thread
//                                    → fill ring → Strategy thread
//
//  Three participants:
//    · Market maker: posts bids and asks around a mid-price, cancels stale ones
//    · Aggressive trader: sends market orders that cross the spread
//    · Strategy thread: polls fills and tracks P&L
// ─────────────────────────────────────────────────────────────────────────────

using namespace std::chrono_literals;

int main() {
    std::printf("══════════════════════════════════════════════════\n");
    std::printf("  Simulated Market Session\n");
    std::printf("  Instrument: XYZ   Mid: 100.00\n");
    std::printf("══════════════════════════════════════════════════\n\n");

    lob::MatchingEngine engine;
    engine.start();

    std::atomic<bool> session_running{true};
    std::atomic<uint64_t> total_fills{0};
    std::atomic<int64_t>  total_fill_value{0};

    std::atomic<lob::OId> next_id{1};
    auto new_id = [&]{ return next_id.fetch_add(1, std::memory_order_relaxed); };

    // ── Strategy thread: drains fill ring, tracks P&L ─────────────────────
    std::thread strategy([&]{
        lob::Fill f;
        while (session_running.load(std::memory_order_relaxed) ||
               engine.poll_fill(f)) {
            if (engine.poll_fill(f)) {
                total_fills.fetch_add(1, std::memory_order_relaxed);
                total_fill_value.fetch_add(
                    (int64_t)f.price * f.qty, std::memory_order_relaxed);
            }
        }
    });

    // ── Market maker: posts two-sided quotes ──────────────────────────────
    std::thread market_maker([&]{
        std::mt19937 rng(42);
        std::uniform_int_distribution<int> spread_dist(50, 150); // 0.50 to 1.50
        std::uniform_int_distribution<int> qty_dist(50, 200);
        std::uniform_int_distribution<int> drift_dist(-10, 10);

        lob::Price mid = 10000; // 100.00 in fixed-point cents
        lob::OId   bid_id = 0, ask_id = 0;

        for (int round = 0; round < 20 && session_running; ++round) {
            // Drift the mid price slightly
            mid = std::max<lob::Price>(9000,
                  std::min<lob::Price>(11000, mid + drift_dist(rng)));

            int half_spread = spread_dist(rng) / 2;
            lob::Price bid_px = mid - half_spread;
            lob::Price ask_px = mid + half_spread;
            lob::Qty   qty    = (lob::Qty)qty_dist(rng);

            // Cancel previous quotes
            if (bid_id) while (!engine.submit_cancel(bid_id)) {}
            if (ask_id) while (!engine.submit_cancel(ask_id)) {}

            bid_id = new_id();
            ask_id = new_id();

            while (!engine.submit_new(bid_id, lob::Side::Buy,
                                      lob::OrderType::Limit, bid_px, qty)) {}
            while (!engine.submit_new(ask_id, lob::Side::Sell,
                                      lob::OrderType::Limit, ask_px, qty)) {}

            std::this_thread::sleep_for(2ms);
        }

        // Cancel any remaining quotes
        if (bid_id) while (!engine.submit_cancel(bid_id)) {}
        if (ask_id) while (!engine.submit_cancel(ask_id)) {}
    });

    // ── Aggressive trader: sends market orders ─────────────────────────────
    std::thread aggressor([&]{
        std::mt19937 rng(99);
        std::uniform_int_distribution<int> qty_dist(1, 50);
        std::uniform_int_distribution<int> side_dist(0, 1);

        for (int i = 0; i < 30 && session_running; ++i) {
            lob::Side side = side_dist(rng) ? lob::Side::Buy : lob::Side::Sell;
            lob::Qty  qty  = (lob::Qty)qty_dist(rng);

            while (!engine.submit_new(new_id(), side,
                                      lob::OrderType::Market, 0, qty)) {}
            std::this_thread::sleep_for(1ms);
        }
    });

    market_maker.join();
    aggressor.join();
    std::this_thread::sleep_for(20ms); // drain ring
    session_running.store(false, std::memory_order_release);
    engine.stop();
    strategy.join();

    // ── Final book state ──────────────────────────────────────────────────
    engine.book().print(5);

    std::printf("══════════════════════════════════════════════════\n");
    std::printf("  Session Summary\n");
    std::printf("══════════════════════════════════════════════════\n");
    std::printf("  Events processed : %lu\n",  engine.events_processed());
    std::printf("  Fills generated  : %lu\n",  total_fills.load());
    std::printf("  Ring drops       : %lu\n",  engine.ring_full_drops());
    if (total_fills > 0)
        std::printf("  Avg fill price   : %.2f\n",
                    (double)total_fill_value.load() /
                    total_fills.load() / 100.0);
    std::printf("══════════════════════════════════════════════════\n");
    return 0;
}

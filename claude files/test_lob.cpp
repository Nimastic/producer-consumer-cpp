#include <cassert>
#include <cstdio>
#include <vector>
#include <thread>
#include <chrono>

#include "../include/order_book.hpp"
#include "../include/matching_engine.hpp"

int passed = 0, failed = 0;

#define CHECK(cond, msg) \
    do { if (cond) { std::printf("  ✓ %s\n", msg); ++passed; } \
         else { std::printf("  ✗ FAIL: %s  [%s:%d]\n", msg, __FILE__, __LINE__); ++failed; } \
    } while(0)

// ─────────────────────────────────────────────────────────────────────────────
//  Helpers
// ─────────────────────────────────────────────────────────────────────────────

struct FillLog {
    std::vector<lob::Fill> fills;
    void operator()(const lob::Fill& f) { fills.push_back(f); }
    void clear() { fills.clear(); }
};

lob::LimitOrderBook make_book(FillLog& log) {
    return lob::LimitOrderBook{[&](const lob::Fill& f){ log(f); }};
}

// ─────────────────────────────────────────────────────────────────────────────
//  1. Basic limit order resting
// ─────────────────────────────────────────────────────────────────────────────

void test_rest_orders() {
    std::printf("\n── Resting limit orders ─────────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    // Bids
    book.new_order(1, lob::Side::Buy,  lob::OrderType::Limit, 10000, 100); // 100.00
    book.new_order(2, lob::Side::Buy,  lob::OrderType::Limit,  9900, 200); // 99.00
    book.new_order(3, lob::Side::Buy,  lob::OrderType::Limit, 10000,  50); // same level

    // Asks
    book.new_order(4, lob::Side::Sell, lob::OrderType::Limit, 10100, 100); // 101.00
    book.new_order(5, lob::Side::Sell, lob::OrderType::Limit, 10200,  80); // 102.00

    CHECK(book.best_bid() == 10000,  "best bid = 100.00");
    CHECK(book.best_ask() == 10100,  "best ask = 101.00");
    CHECK(book.spread()   == 100,    "spread = 1.00");
    CHECK(book.bid_levels() == 2,    "2 bid price levels");
    CHECK(book.ask_levels() == 2,    "2 ask price levels");
    CHECK(log.fills.empty(),         "no fills (no crossing)");
}

// ─────────────────────────────────────────────────────────────────────────────
//  2. Simple fill (buy crosses ask)
// ─────────────────────────────────────────────────────────────────────────────

void test_simple_fill() {
    std::printf("\n── Simple fill ──────────────────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    // Resting ask: sell 100 @ 10000
    book.new_order(1, lob::Side::Sell, lob::OrderType::Limit, 10000, 100);
    // Aggressive buy: buy 60 @ 10000 → should fill 60
    book.new_order(2, lob::Side::Buy,  lob::OrderType::Limit, 10000,  60);

    CHECK(log.fills.size() == 1,           "one fill event");
    CHECK(log.fills[0].qty == 60,          "fill qty = 60");
    CHECK(log.fills[0].price == 10000,     "fill price = 100.00");
    CHECK(log.fills[0].is_aggressor_buy,   "aggressor = buy");
    CHECK(log.fills[0].buy_order_id == 2,  "buy order id = 2");
    CHECK(log.fills[0].sell_order_id == 1, "sell order id = 1");

    // Resting ask should have 40 remaining
    CHECK(book.best_ask() == 10000,        "ask still resting at 100.00");
    CHECK(!book.has_order(2),              "aggressive buy fully consumed");
}

// ─────────────────────────────────────────────────────────────────────────────
//  3. Full consumption across multiple levels
// ─────────────────────────────────────────────────────────────────────────────

void test_sweep_levels() {
    std::printf("\n── Sweep multiple levels ────────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    book.new_order(1, lob::Side::Sell, lob::OrderType::Limit, 10000,  50);
    book.new_order(2, lob::Side::Sell, lob::OrderType::Limit, 10100,  50);
    book.new_order(3, lob::Side::Sell, lob::OrderType::Limit, 10200,  50);

    // Buy 130 @ market — sweeps all 3 levels
    book.new_order(4, lob::Side::Buy, lob::OrderType::Market, 0, 130);

    CHECK(log.fills.size() == 3,   "3 fill events (one per level)");
    CHECK(log.fills[0].price == 10000, "first fill at best ask");
    CHECK(log.fills[1].price == 10100, "second fill at next level");
    CHECK(log.fills[2].price == 10200, "third fill");
    CHECK(book.ask_levels() == 0,      "ask side empty after sweep");

    lob::Qty total_filled = 0;
    for (auto& f : log.fills) total_filled += f.qty;
    CHECK(total_filled == 130,  "total filled qty = 130");
}

// ─────────────────────────────────────────────────────────────────────────────
//  4. Price-time priority (FIFO within a level)
// ─────────────────────────────────────────────────────────────────────────────

void test_fifo_priority() {
    std::printf("\n── FIFO priority within price level ────────────\n");
    FillLog log;
    auto book = make_book(log);

    // 3 sell orders at the same price, in order 1, 2, 3
    book.new_order(1, lob::Side::Sell, lob::OrderType::Limit, 10000, 30);
    book.new_order(2, lob::Side::Sell, lob::OrderType::Limit, 10000, 30);
    book.new_order(3, lob::Side::Sell, lob::OrderType::Limit, 10000, 30);

    // Buy enough to consume first two
    book.new_order(4, lob::Side::Buy, lob::OrderType::Limit, 10000, 60);

    CHECK(log.fills.size() == 2,          "2 fills");
    CHECK(log.fills[0].sell_order_id == 1, "order 1 filled first (FIFO)");
    CHECK(log.fills[1].sell_order_id == 2, "order 2 filled second");
    CHECK(book.has_order(3),               "order 3 still resting");
}

// ─────────────────────────────────────────────────────────────────────────────
//  5. Cancel
// ─────────────────────────────────────────────────────────────────────────────

void test_cancel() {
    std::printf("\n── Cancel O(1) ──────────────────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    book.new_order(1, lob::Side::Buy, lob::OrderType::Limit, 10000, 100);
    book.new_order(2, lob::Side::Buy, lob::OrderType::Limit, 10000,  50);
    book.new_order(3, lob::Side::Buy, lob::OrderType::Limit,  9900, 200);

    CHECK(book.cancel(2),        "cancel order 2 → true");
    CHECK(!book.has_order(2),    "order 2 no longer in book");
    CHECK(book.has_order(1),     "order 1 still in book");
    CHECK(!book.cancel(9999),    "cancel unknown id returns false");
    CHECK(book.cancel_count() == 1, "cancel count = 1");

    // Order 1 should still fill
    book.new_order(4, lob::Side::Sell, lob::OrderType::Limit, 10000, 100);
    CHECK(log.fills.size() == 1 && log.fills[0].buy_order_id == 1,
          "order 1 filled after order 2 cancelled");
}

// ─────────────────────────────────────────────────────────────────────────────
//  6. IOC order
// ─────────────────────────────────────────────────────────────────────────────

void test_ioc() {
    std::printf("\n── IOC (Immediate-Or-Cancel) ────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    book.new_order(1, lob::Side::Sell, lob::OrderType::Limit, 10000, 50);
    // IOC buy 100 @ 10000 — only 50 available, fills 50, cancels rest
    book.new_order(2, lob::Side::Buy, lob::OrderType::IOC, 10000, 100);

    CHECK(log.fills.size() == 1,     "one fill");
    CHECK(log.fills[0].qty == 50,    "partial fill = 50");
    CHECK(!book.has_order(2),        "IOC remainder not resting");
    CHECK(book.ask_levels() == 0,    "ask side empty");
    CHECK(book.bid_levels() == 0,    "bid side empty (IOC doesn't rest)");
}

// ─────────────────────────────────────────────────────────────────────────────
//  7. FOK order
// ─────────────────────────────────────────────────────────────────────────────

void test_fok() {
    std::printf("\n── FOK (Fill-Or-Kill) ───────────────────────────\n");
    FillLog log;
    auto book = make_book(log);

    book.new_order(1, lob::Side::Sell, lob::OrderType::Limit, 10000, 50);

    // FOK buy 100 — only 50 available, entire order rejected
    book.new_order(2, lob::Side::Buy, lob::OrderType::FOK, 10000, 100);
    CHECK(log.fills.empty(),    "FOK rejected: no fills");
    CHECK(!book.has_order(2),   "FOK order not resting");
    CHECK(book.has_order(1),    "resting sell still in book");

    // FOK buy 50 — exactly enough, should fill
    book.new_order(3, lob::Side::Buy, lob::OrderType::FOK, 10000, 50);
    CHECK(log.fills.size() == 1,  "FOK filled: 1 fill");
    CHECK(log.fills[0].qty == 50, "fill qty = 50");
}

// ─────────────────────────────────────────────────────────────────────────────
//  8. Full pipeline: MatchingEngine (SPSC → LOB → fills)
// ─────────────────────────────────────────────────────────────────────────────

void test_matching_engine_pipeline() {
    std::printf("\n── MatchingEngine pipeline (threaded) ───────────\n");

    lob::MatchingEngine engine;
    engine.start(); // no core pinning in this env

    // Feed handler thread: submit 1000 orders
    constexpr int N = 1000;
    std::thread feeder([&]{
        // Build a book with resting sells at prices 100–110
        for (int i = 0; i < 10; ++i)
            while (!engine.submit_new(i+1, lob::Side::Sell,
                                      lob::OrderType::Limit,
                                      10000 + i*100, 100)) {}

        // Send aggressive buys that will generate fills
        for (int i = 0; i < N; ++i)
            while (!engine.submit_new(1000 + i, lob::Side::Buy,
                                      lob::OrderType::Market, 0, 1)) {}
    });

    feeder.join();

    // Give matching thread time to drain the ring
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    engine.stop();

    uint64_t fills_received = 0;
    lob::Fill f;
    while (engine.poll_fill(f)) ++fills_received;

    CHECK(engine.events_processed() == N + 10,  "all events processed");
    CHECK(engine.ring_full_drops() == 0,         "no ring overflows");
    CHECK(fills_received > 0,                    "fills emitted into fill ring");

    std::printf("    events=%lu  fills=%lu  drops=%lu\n",
                engine.events_processed(), fills_received,
                engine.ring_full_drops());
}

// ─────────────────────────────────────────────────────────────────────────────
//  main
// ─────────────────────────────────────────────────────────────────────────────

int main() {
    std::printf("══════════════════════════════════════════════════\n");
    std::printf("  LOB + MatchingEngine Test Suite\n");
    std::printf("══════════════════════════════════════════════════\n");

    test_rest_orders();
    test_simple_fill();
    test_sweep_levels();
    test_fifo_priority();
    test_cancel();
    test_ioc();
    test_fok();
    test_matching_engine_pipeline();

    std::printf("\n══════════════════════════════════════════════════\n");
    std::printf("  Results: %d passed, %d failed\n", passed, failed);
    std::printf("══════════════════════════════════════════════════\n");
    return failed > 0 ? 1 : 0;
}

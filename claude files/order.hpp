#pragma once
#include <cstdint>
#include <string>

// ─────────────────────────────────────────────────────────────────────────────
//  Core order primitives
//
//  These are the types that flow through the SPSC ring from the feed handler
//  thread into the matching engine thread. Kept POD-like (trivially copyable)
//  so they can live in ring buffer slots with zero allocation.
// ─────────────────────────────────────────────────────────────────────────────

namespace lob {

// Fixed-point price: store as int64 in ticks (e.g. price * 100 for 2dp)
using Price = int64_t;
using Qty   = uint32_t;
using OId   = uint64_t;   // order id

enum class Side : uint8_t { Buy = 0, Sell = 1 };

enum class OrderType : uint8_t {
    Limit  = 0,   // rests on the book at a specific price
    Market = 1,   // crosses immediately at best available price
    IOC    = 2,   // Immediate-Or-Cancel: fill what you can, cancel rest
    FOK    = 3,   // Fill-Or-Kill: fill entire qty or cancel
};

// ── OrderEvent ────────────────────────────────────────────────────────────────
// The message type written by the feed handler and read by the matching engine.
// Must be trivially copyable (no vtable, no heap pointers) to live safely in
// a lock-free ring buffer slot.
struct OrderEvent {
    enum class Type : uint8_t {
        NewOrder = 0,
        Cancel   = 1,
        Modify   = 2,   // cancel-replace (simplest: cancel + reinsert)
    };

    Type      type      = Type::NewOrder;
    OrderType order_type = OrderType::Limit;
    Side      side      = Side::Buy;
    uint8_t   _pad[1]   = {};     // explicit padding for clarity

    OId       order_id  = 0;
    Price     price     = 0;      // ignored for Market orders
    Qty       qty       = 0;
    Qty       new_qty   = 0;      // only for Modify
};

static_assert(std::is_trivially_copyable_v<OrderEvent>,
              "OrderEvent must be trivially copyable for ring buffer safety");

// ── Fill ─────────────────────────────────────────────────────────────────────
// Emitted by the matching engine when two orders cross.
// Written into a second SPSC ring back toward the strategy/risk layer.
struct Fill {
    OId   buy_order_id;
    OId   sell_order_id;
    Price price;
    Qty   qty;
    bool  is_aggressor_buy; // true if the incoming order was a Buy
};

static_assert(std::is_trivially_copyable_v<Fill>);

// ── Helpers ───────────────────────────────────────────────────────────────────
inline const char* side_str(Side s) {
    return s == Side::Buy ? "BUY" : "SELL";
}

inline std::string price_str(Price p, int decimals = 2) {
    int64_t factor = 1;
    for (int i = 0; i < decimals; ++i) factor *= 10;
    return std::to_string(p / factor) + "." +
           std::to_string(std::abs(p % factor)).substr(0, decimals);
}

} // namespace lob

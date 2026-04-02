#pragma once
#include <map>
#include <deque>
#include <unordered_map>
#include <functional>
#include <optional>
#include <limits>
#include <vector>
#include <cstdio>
#include <cstdlib>

#include "order.hpp"

// ─────────────────────────────────────────────────────────────────────────────
//  LimitOrderBook
//
//  Two-sided book: bids sorted descending, asks sorted ascending.
//
//  Complexity:
//    Add    : O(log P)  P = distinct price levels
//    Cancel : O(1)      via index map + stable deque iterator
//    Match  : O(M)      M = fills generated
//    Best   : O(1)      map.begin()
//
//  std::deque iterators survive push_back and pop_front — that is the
//  only reason we use deque over vector for per-level order queues.
// ─────────────────────────────────────────────────────────────────────────────

namespace lob {

// ── Order (resting on the book) ───────────────────────────────────────────────
struct Order {
    OId   id;
    Side  side;
    Price price;
    Qty   qty;
};

// ── PriceLevel ────────────────────────────────────────────────────────────────
struct PriceLevel {
    std::deque<Order> orders;
    Qty total_qty = 0;

    void add(const Order& o) {
        orders.push_back(o);
        total_qty += o.qty;
    }

    // Partially fill the front order. Returns true if fully consumed.
    bool fill_front(Qty fill_qty) {
        orders.front().qty -= fill_qty;
        total_qty          -= fill_qty;
        return orders.front().qty == 0;
    }
};

// ── OrderLocation — enables O(1) cancel ───────────────────────────────────────
struct OrderLocation {
    Side  side;
    Price price;
    std::deque<Order>::iterator it;

    OrderLocation() = default;
    OrderLocation(Side s, Price p, std::deque<Order>::iterator i)
        : side{s}, price{p}, it{i} {}
};

// ── Callbacks ─────────────────────────────────────────────────────────────────
using FillCallback   = std::function<void(const Fill&)>;
using RejectCallback = std::function<void(OId, const char*)>;

// ── LimitOrderBook ────────────────────────────────────────────────────────────
class LimitOrderBook {
    std::map<Price, PriceLevel, std::greater<Price>> bids_; // highest first
    std::map<Price, PriceLevel, std::less<Price>>    asks_; // lowest first
    std::unordered_map<OId, OrderLocation>           index_;

    FillCallback   on_fill_;
    RejectCallback on_reject_;

    uint64_t fill_count_   = 0;
    uint64_t order_count_  = 0;
    uint64_t cancel_count_ = 0;

    // ── Internal helpers ──────────────────────────────────────────────────

    static bool crosses(Side aggressor_side, Price agg_px, Price rest_px) {
        return aggressor_side == Side::Buy ? agg_px >= rest_px
                                           : agg_px <= rest_px;
    }

    // Template dispatch avoids ternary between map types with different comparators
    template<typename MapT>
    void match_against(Order& aggressor, MapT& opposite) {
        while (aggressor.qty > 0 && !opposite.empty()) {
            auto  level_it   = opposite.begin();
            Price resting_px = level_it->first;

            if (!crosses(aggressor.side, aggressor.price, resting_px))
                break;

            PriceLevel& level = level_it->second;
            while (aggressor.qty > 0 && !level.orders.empty()) {
                Order& resting  = level.orders.front();
                Qty    fill_qty = std::min(aggressor.qty, resting.qty);

                Fill f;
                f.price            = resting_px;
                f.qty              = fill_qty;
                f.is_aggressor_buy = (aggressor.side == Side::Buy);
                f.buy_order_id     = f.is_aggressor_buy ? aggressor.id : resting.id;
                f.sell_order_id    = f.is_aggressor_buy ? resting.id  : aggressor.id;
                if (on_fill_) on_fill_(f);
                ++fill_count_;

                aggressor.qty -= fill_qty;

                if (level.fill_front(fill_qty)) {
                    index_.erase(resting.id);
                    level.orders.pop_front();
                }
            }
            if (level.orders.empty())
                opposite.erase(level_it);
        }
    }

    void match(Order& aggressor) {
        if (aggressor.side == Side::Buy)  match_against(aggressor, asks_);
        else                               match_against(aggressor, bids_);
    }

    template<typename MapT>
    void rest_in(MapT& side_map, const Order& o) {
        auto& level = side_map[o.price];
        level.add(o);
        auto it = std::prev(level.orders.end());
        index_.emplace(std::piecewise_construct,
                       std::forward_as_tuple(o.id),
                       std::forward_as_tuple(o.side, o.price, it));
    }

    void rest(const Order& o) {
        if (o.side == Side::Buy) rest_in(bids_, o);
        else                      rest_in(asks_, o);
    }

    template<typename MapT>
    void cancel_in(MapT& side_map, const OrderLocation& loc) {
        auto level_it = side_map.find(loc.price);
        if (level_it == side_map.end()) return;
        PriceLevel& level = level_it->second;
        level.total_qty  -= loc.it->qty;
        level.orders.erase(loc.it);
        if (level.orders.empty())
            side_map.erase(level_it);
    }

public:
    explicit LimitOrderBook(FillCallback   fill_cb   = {},
                            RejectCallback reject_cb = {})
        : on_fill_{std::move(fill_cb)}
        , on_reject_{std::move(reject_cb)}
    {}

    // ── Public API ────────────────────────────────────────────────────────

    void new_order(OId id, Side side, OrderType otype, Price price, Qty qty) {
        if (index_.count(id)) {
            if (on_reject_) on_reject_(id, "duplicate order id");
            return;
        }
        ++order_count_;

        Order aggressor{id, side, price, qty};

        if (otype == OrderType::Market)
            aggressor.price = (side == Side::Buy)
                              ? std::numeric_limits<Price>::max()
                              : std::numeric_limits<Price>::min();

        if (otype == OrderType::FOK) {
            if (available_qty(side, price) < qty) {
                if (on_reject_) on_reject_(id, "FOK: insufficient liquidity");
                return;
            }
        }

        match(aggressor);

        if (aggressor.qty > 0 && otype == OrderType::Limit)
            rest(aggressor);
    }

    bool cancel(OId id) {
        auto it = index_.find(id);
        if (it == index_.end()) return false;
        const OrderLocation& loc = it->second;
        if (loc.side == Side::Buy) cancel_in(bids_, loc);
        else                        cancel_in(asks_, loc);
        index_.erase(it);
        ++cancel_count_;
        return true;
    }

    bool modify(OId id, Price new_price, Qty new_qty) {
        auto it = index_.find(id);
        if (it == index_.end()) return false;
        Side side = it->second.side;
        cancel(id);
        new_order(id, side, OrderType::Limit, new_price, new_qty);
        return true;
    }

    // ── Queries ───────────────────────────────────────────────────────────

    std::optional<Price> best_bid() const {
        if (bids_.empty()) return std::nullopt;
        return bids_.begin()->first;
    }
    std::optional<Price> best_ask() const {
        if (asks_.empty()) return std::nullopt;
        return asks_.begin()->first;
    }
    std::optional<Price> mid_price() const {
        auto b = best_bid(), a = best_ask();
        if (!b || !a) return std::nullopt;
        return (*b + *a) / 2;
    }
    std::optional<Price> spread() const {
        auto b = best_bid(), a = best_ask();
        if (!b || !a) return std::nullopt;
        return *a - *b;
    }

    Qty available_qty(Side aggressor_side, Price price) const {
        Qty total = 0;
        if (aggressor_side == Side::Buy) {
            for (auto& [px, lvl] : asks_) {
                if (px > price) break;
                total += lvl.total_qty;
            }
        } else {
            for (auto& [px, lvl] : bids_) {
                if (px < price) break;
                total += lvl.total_qty;
            }
        }
        return total;
    }

    bool        has_order(OId id) const { return index_.count(id) > 0; }
    uint64_t    fill_count()      const { return fill_count_;  }
    uint64_t    order_count()     const { return order_count_; }
    uint64_t    cancel_count()    const { return cancel_count_;}
    std::size_t bid_levels()      const { return bids_.size(); }
    std::size_t ask_levels()      const { return asks_.size(); }

    // ── Pretty print ──────────────────────────────────────────────────────
    void print(int depth = 5) const {
        std::printf("\n╔══════════════════════════════╗\n");
        std::printf("║         ORDER BOOK           ║\n");
        std::printf("╠══════════════════════════════╣\n");

        std::vector<std::pair<Price,Qty>> ask_rows;
        int n = 0;
        for (auto& [px, lvl] : asks_) {
            if (n++ >= depth) break;
            ask_rows.push_back({px, lvl.total_qty});
        }
        for (auto it = ask_rows.rbegin(); it != ask_rows.rend(); ++it)
            std::printf("║  ASK  %8s  qty: %6u  ║\n",
                        price_str(it->first).c_str(), it->second);
        if (ask_rows.empty())
            std::printf("║  ASK  (empty)                ║\n");

        auto sp = spread();
        if (sp) std::printf("║── spread: %-6s ────────────║\n",
                             price_str(*sp).c_str());
        else    std::printf("║── (no spread) ─────────────║\n");

        n = 0;
        for (auto& [px, lvl] : bids_) {
            if (n++ >= depth) break;
            std::printf("║  BID  %8s  qty: %6u  ║\n",
                        price_str(px).c_str(), lvl.total_qty);
        }
        if (bids_.empty())
            std::printf("║  BID  (empty)                ║\n");

        std::printf("╚══════════════════════════════╝\n");
        std::printf("  orders: %lu  fills: %lu  cancels: %lu\n\n",
                    order_count_, fill_count_, cancel_count_);
    }
};

} // namespace lob

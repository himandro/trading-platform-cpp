#pragma once
// OrderBook: single-instrument, price-time priority limit order book and matching engine.
// Same behaviour and events as the Java engine; the C++ version shows the same ideas in their natural form.
//
// Design
//   * Single-threaded. One thread owns a book; feed it from a queue. No locks, no atomics on the hot path.
//   * Prices are integer ticks in [min_price, max_price]. Each side is a dense array indexed by price ("ladder"),
//     so reaching any level is O(1). A two-level bitset finds the next best level when one empties.
//   * Orders live in one pre-allocated array (a pool) and are addressed by 32-bit indices, not pointers.
//     Each price level is a doubly linked FIFO through those indices: append and cancel are O(1).
//   * Order id -> index lookup is an open-addressing hash map (flat arrays, no per-entry allocation).
//   * Events go to a Listener given as a template parameter: calls are inlined, no virtual dispatch.
//   * Trades execute at the resting (maker) order's price.
//   * After construction nothing is allocated unless the pool or the id map has to grow beyond its pre-size.
//
// Memory: per price level and side 8 (qty) + 4 (count) + 4 (head) + 4 (tail) = 20 bytes, so a 200,001-tick book
// takes ~8 MB; plus 32 bytes per resting order.

#include "tp/engine/level_bitset.hpp"
#include "tp/engine/types.hpp"
#include "tp/hash_map.hpp"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tp::engine {

template <typename Listener = MatchListener>
class OrderBook {
public:
    OrderBook(std::int64_t min_price, std::int64_t max_price, std::size_t expected_orders, Listener& listener)
        : min_price_(min_price), max_price_(max_price), n_levels_(levels(min_price, max_price)),
          bids_(n_levels_, true), asks_(n_levels_, false), index_(expected_orders), listener_(listener) {
        orders_.reserve(expected_orders);
        grow_pool(expected_orders);
    }

    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;

    // ------------------------------------------------------------------------------------------------ commands

    // New order. Events: accepted or rejected; then trades; then a cancel for a MARKET/IOC remainder,
    // or the order rests (LIMIT, POST_ONLY). `price` is ignored for MARKET orders.
    void submit(std::int64_t id, Side side, OrderType type, std::int64_t price, std::int64_t qty) {
        if (id == 0) return listener_.on_rejected(id, RejectReason::InvalidOrderId);
        if (index_.get(id) != IdIndexMap::MISSING) return listener_.on_rejected(id, RejectReason::DuplicateOrderId);
        if (qty <= 0) return listener_.on_rejected(id, RejectReason::InvalidQuantity);

        std::int32_t limit;
        if (type == OrderType::Market) {
            limit = side == Side::Buy ? n_levels_ - 1 : 0; // the worst price: crosses everything
        } else {
            if (price < min_price_ || price > max_price_) return listener_.on_rejected(id, RejectReason::InvalidPrice);
            limit = static_cast<std::int32_t>(price - min_price_);
        }

        BookSide& opp = side == Side::Buy ? asks_ : bids_;
        if (type == OrderType::PostOnly && opp.crosses(limit)) return listener_.on_rejected(id, RejectReason::PostOnlyWouldCross);
        if (type == OrderType::FOK && !has_liquidity(opp, limit, qty)) return listener_.on_rejected(id, RejectReason::FokNotFillable);

        listener_.on_accepted(id, side, type, price, qty);
        const std::int64_t remaining = match(id, side, opp, limit, qty);
        if (remaining > 0) {
            if (type == OrderType::Limit || type == OrderType::PostOnly) {
                rest(id, side, limit, remaining);
            } else {
                listener_.on_cancelled(id, remaining, CancelReason::Unfilled);
            }
        }
    }

    // Cancels a resting order. Returns false if it isn't resting (unknown, filled or already cancelled).
    bool cancel(std::int64_t id) {
        const std::int32_t h = index_.remove(id);
        if (h == IdIndexMap::MISSING) return false;
        const Order o = orders_[h];
        BookSide& own = o.buy ? bids_ : asks_;
        unlink(own, h);
        release(h);
        listener_.on_cancelled(id, o.remaining, CancelReason::User);
        level_changed(own, o.buy ? Side::Buy : Side::Sell, o.level);
        return true;
    }

    // Amends a resting order. Reducing the quantity at the same price keeps time priority. Any price change or
    // quantity increase is a cancel/replace: priority is lost and the order may trade if the new price crosses.
    // `new_qty` is the new remaining quantity. Returns false if not resting or the arguments are invalid.
    bool modify(std::int64_t id, std::int64_t new_price, std::int64_t new_qty) {
        const std::int32_t h = index_.get(id);
        if (h == IdIndexMap::MISSING || new_qty <= 0 || new_price < min_price_ || new_price > max_price_) return false;
        const std::int32_t new_level = static_cast<std::int32_t>(new_price - min_price_);
        Order& o = orders_[h];
        const Side side = o.buy ? Side::Buy : Side::Sell;
        BookSide& own = o.buy ? bids_ : asks_;

        if (new_level == o.level && new_qty <= o.remaining) { // reduce in place
            own.level_qty[new_level] -= o.remaining - new_qty;
            o.remaining = new_qty;
            listener_.on_modified(id, new_price, new_qty);
            level_changed(own, side, new_level);
            return true;
        }

        const std::int32_t old_level = o.level;
        unlink(own, h);
        index_.remove(id);
        release(h);
        listener_.on_modified(id, new_price, new_qty);
        level_changed(own, side, old_level);
        const std::int64_t remaining = match(id, side, side == Side::Buy ? asks_ : bids_, new_level, new_qty);
        if (remaining > 0) rest(id, side, new_level, remaining);
        return true;
    }

    // ------------------------------------------------------------------------------------------------ queries

    std::int64_t best_bid() const noexcept { return bids_.best < 0 ? NO_PRICE : min_price_ + bids_.best; }
    std::int64_t best_ask() const noexcept { return asks_.best < 0 ? NO_PRICE : min_price_ + asks_.best; }

    std::int64_t depth_at(Side side, std::int64_t price) const noexcept {
        if (price < min_price_ || price > max_price_) return 0;
        return (side == Side::Buy ? bids_ : asks_).level_qty[static_cast<std::size_t>(price - min_price_)];
    }

    std::int32_t orders_at(Side side, std::int64_t price) const noexcept {
        if (price < min_price_ || price > max_price_) return 0;
        return (side == Side::Buy ? bids_ : asks_).level_count[static_cast<std::size_t>(price - min_price_)];
    }

    // Remaining quantity of a resting order, or 0.
    std::int64_t remaining_qty(std::int64_t id) const noexcept {
        const std::int32_t h = index_.get(id);
        return h == IdIndexMap::MISSING ? 0 : orders_[h].remaining;
    }

    std::size_t resting_orders() const noexcept { return index_.size(); }
    std::int64_t min_price() const noexcept { return min_price_; }
    std::int64_t max_price() const noexcept { return max_price_; }

    // Visits every level of a side best-first: fn(price, total_qty, order_count). Returns the number of levels.
    template <typename Fn>
    std::int32_t for_each_level(Side side, Fn&& fn) const {
        const BookSide& s = side == Side::Buy ? bids_ : asks_;
        std::int32_t n = 0;
        for (std::int32_t l = s.best; l >= 0; l = s.is_bid ? s.levels.prev_set(l - 1) : s.levels.next_set(l + 1)) {
            fn(min_price_ + l, s.level_qty[l], s.level_count[l]);
            ++n;
        }
        return n;
    }

private:
    static constexpr std::int32_t NIL = -1;

    struct Order {                 // 32 bytes: two fit in a cache line
        std::int64_t id;
        std::int64_t remaining;
        std::int32_t level;        // price - min_price
        std::int32_t prev;         // neighbours in the level's FIFO (NIL = none); `next` also links the free list
        std::int32_t next;
        bool buy;
    };

    struct BookSide {
        BookSide(std::int32_t n, bool bid)
            : is_bid(bid), level_qty(n, 0), level_count(n, 0), head(n, NIL), tail(n, NIL), levels(n) {}

        // Would an incoming order with this limit trade against this side?
        bool crosses(std::int32_t limit) const noexcept {
            return best >= 0 && (is_bid ? best >= limit : best <= limit);
        }

        bool is_bid;
        std::int32_t best = -1;    // best non-empty level, -1 if the side is empty
        std::vector<std::int64_t> level_qty;
        std::vector<std::int32_t> level_count, head, tail;
        LevelBitset levels;        // non-empty levels
    };

    static std::int32_t levels(std::int64_t min_price, std::int64_t max_price) {
        if (max_price < min_price) throw std::invalid_argument("max_price < min_price");
        const std::int64_t n = max_price - min_price + 1;
        if (n > (1 << 28)) throw std::invalid_argument("price range too large for a dense ladder");
        return static_cast<std::int32_t>(n);
    }

    // ---- hot path

    std::int64_t match(std::int64_t taker_id, Side taker_side, BookSide& opp, std::int32_t limit, std::int64_t qty) {
        std::int64_t remaining = qty;
        while (remaining > 0 && opp.crosses(limit)) {
            const std::int32_t lvl = opp.best;
            const std::int64_t px = min_price_ + lvl;
            std::int32_t maker = opp.head[lvl];
            std::int64_t filled_at_level = 0;
            do {
                Order& m = orders_[maker];
                const std::int64_t fill = std::min(remaining, m.remaining);
                const std::int64_t maker_left = m.remaining - fill;
                remaining -= fill;
                filled_at_level += fill;
                listener_.on_trade(taker_id, m.id, taker_side, px, fill, remaining, maker_left);
                if (maker_left != 0) {          // maker partly filled: stays first in the queue
                    m.remaining = maker_left;
                    break;
                }
                const std::int32_t next = m.next; // maker fully filled: remove it
                index_.remove(m.id);
                release(maker);
                --opp.level_count[lvl];
                maker = next;
            } while (maker != NIL && remaining > 0);

            opp.level_qty[lvl] -= filled_at_level;
            opp.head[lvl] = maker;
            if (maker == NIL) {
                opp.tail[lvl] = NIL;
                level_emptied(opp, lvl);
            } else {
                orders_[maker].prev = NIL;
            }
            level_changed(opp, opposite(taker_side), lvl);
        }
        return remaining;
    }

    void rest(std::int64_t id, Side side, std::int32_t level, std::int64_t qty) {
        const std::int32_t h = acquire();
        Order& o = orders_[h];
        o.id = id;
        o.remaining = qty;
        o.level = level;
        o.buy = side == Side::Buy;
        o.next = NIL;
        BookSide& own = o.buy ? bids_ : asks_;
        o.prev = own.tail[level];               // append at the back of the level's FIFO
        if (o.prev == NIL) own.head[level] = h;
        else orders_[o.prev].next = h;
        own.tail[level] = h;
        own.level_qty[level] += qty;
        if (own.level_count[level]++ == 0) {     // level was empty
            own.levels.set(level);
            if (own.best < 0 || (own.is_bid ? level > own.best : level < own.best)) own.best = level;
        }
        index_.put(id, h);
        level_changed(own, side, level);
    }

    void unlink(BookSide& s, std::int32_t h) {
        const Order& o = orders_[h];
        if (o.prev == NIL) s.head[o.level] = o.next;
        else orders_[o.prev].next = o.next;
        if (o.next == NIL) s.tail[o.level] = o.prev;
        else orders_[o.next].prev = o.prev;
        s.level_qty[o.level] -= o.remaining;
        if (--s.level_count[o.level] == 0) level_emptied(s, o.level);
    }

    void level_emptied(BookSide& s, std::int32_t level) {
        s.levels.clear(level);
        if (level == s.best) s.best = s.is_bid ? s.levels.prev_set(level - 1) : s.levels.next_set(level + 1);
    }

    bool has_liquidity(const BookSide& s, std::int32_t limit, std::int64_t qty) const {
        std::int64_t available = 0;
        for (std::int32_t l = s.best; l >= 0 && (s.is_bid ? l >= limit : l <= limit);
             l = s.is_bid ? s.levels.prev_set(l - 1) : s.levels.next_set(l + 1)) {
            available += s.level_qty[l];
            if (available >= qty) return true;
        }
        return false;
    }

    void level_changed(const BookSide& s, Side side, std::int32_t level) {
        listener_.on_level_changed(side, min_price_ + level, s.level_qty[level], s.level_count[level]);
    }

    // ---- order pool: a free list threaded through Order::next

    std::int32_t acquire() {
        if (free_head_ == NIL) grow_pool(orders_.size()); // only if the pre-size was too small
        const std::int32_t h = free_head_;
        free_head_ = orders_[h].next;
        return h;
    }

    void release(std::int32_t h) noexcept {
        orders_[h].next = free_head_;
        free_head_ = h;
    }

    void grow_pool(std::size_t extra) {
        const std::size_t old = orders_.size();
        orders_.resize(old + std::max<std::size_t>(extra, 64));
        for (std::size_t i = orders_.size(); i-- > old;) release(static_cast<std::int32_t>(i));
    }

    const std::int64_t min_price_, max_price_;
    const std::int32_t n_levels_;
    BookSide bids_, asks_;
    std::vector<Order> orders_;
    std::int32_t free_head_ = NIL;
    IdIndexMap index_;
    Listener& listener_;
};

} // namespace tp::engine

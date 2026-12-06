#pragma once
// Order-book vocabulary. Same names and meanings as the Java engine (com.trading.exchange.engine).

#include <cstdint>
#include <limits>

namespace tp::engine {

enum class Side : std::uint8_t { Buy, Sell };

constexpr Side opposite(Side s) noexcept { return s == Side::Buy ? Side::Sell : Side::Buy; }

enum class OrderType : std::uint8_t {
    Limit,    // rests on the book after matching whatever crosses
    Market,   // matches at any price; the unfilled remainder is cancelled (price ignored)
    IOC,      // immediate-or-cancel: matches up to the limit price, remainder cancelled
    FOK,      // fill-or-kill: fills completely up to the limit price, or is rejected with no trades
    PostOnly, // maker-only: rejected if it would cross, otherwise rests
};

enum class RejectReason : std::uint8_t {
    InvalidOrderId,     // id 0
    DuplicateOrderId,   // an order with this id is resting
    InvalidQuantity,    // qty <= 0
    InvalidPrice,       // outside [min_price, max_price]
    FokNotFillable,     // not enough liquidity within the limit
    PostOnlyWouldCross, // would trade immediately
};

enum class CancelReason : std::uint8_t {
    User,     // explicit cancel request
    Unfilled, // remainder of a MARKET or IOC order
};

inline constexpr std::int64_t NO_PRICE = std::numeric_limits<std::int64_t>::min();

// Event callbacks of the order book. Derive from this and "override" (hide) the ones you need: the book is a
// template on the listener type, so calls are resolved at compile time and inlined (no virtual calls).
// Callbacks must not call back into the book.
struct MatchListener {
    void on_accepted(std::int64_t /*id*/, Side, OrderType, std::int64_t /*price*/, std::int64_t /*qty*/) {}
    void on_rejected(std::int64_t /*id*/, RejectReason) {}
    // Trade at the maker's price; remaining quantities are after this fill.
    void on_trade(std::int64_t /*taker_id*/, std::int64_t /*maker_id*/, Side /*taker_side*/, std::int64_t /*price*/,
                  std::int64_t /*qty*/, std::int64_t /*taker_remaining*/, std::int64_t /*maker_remaining*/) {}
    void on_cancelled(std::int64_t /*id*/, std::int64_t /*cancelled_qty*/, CancelReason) {}
    void on_modified(std::int64_t /*id*/, std::int64_t /*new_price*/, std::int64_t /*new_qty*/) {}
    // A price level's new totals after any change (rest, cancel, amend, each level touched by matching).
    void on_level_changed(Side, std::int64_t /*price*/, std::int64_t /*total_qty*/, std::int32_t /*order_count*/) {}
};

} // namespace tp::engine

#pragma once
// A listener that records every event as text, for exact event-sequence assertions.

#include "tp/engine/order_book.hpp"

#include <map>
#include <string>
#include <vector>

namespace tp::test {

using namespace tp::engine;

inline const char* name(Side s) { return s == Side::Buy ? "BUY" : "SELL"; }

inline const char* name(RejectReason r) {
    switch (r) {
        case RejectReason::InvalidOrderId: return "INVALID_ORDER_ID";
        case RejectReason::DuplicateOrderId: return "DUPLICATE_ORDER_ID";
        case RejectReason::InvalidQuantity: return "INVALID_QUANTITY";
        case RejectReason::InvalidPrice: return "INVALID_PRICE";
        case RejectReason::FokNotFillable: return "FOK_NOT_FILLABLE";
        case RejectReason::PostOnlyWouldCross: return "POST_ONLY_WOULD_CROSS";
    }
    return "?";
}

struct BookLog : MatchListener {
    std::vector<std::string> events;       // everything except level changes
    std::vector<std::string> level_events; // level changes only
    std::map<std::pair<int, std::int64_t>, std::pair<std::int64_t, std::int32_t>> levels; // mirror from level events

    void on_accepted(std::int64_t id, Side, OrderType, std::int64_t, std::int64_t) {
        events.push_back("A" + std::to_string(id));
    }
    void on_rejected(std::int64_t id, RejectReason r) {
        events.push_back("R" + std::to_string(id) + ":" + name(r));
    }
    void on_trade(std::int64_t taker, std::int64_t maker, Side side, std::int64_t px, std::int64_t qty,
                  std::int64_t taker_left, std::int64_t maker_left) {
        events.push_back("T" + std::to_string(taker) + "x" + std::to_string(maker) + ":" + name(side) + ":" +
                         std::to_string(px) + "x" + std::to_string(qty) + ":" + std::to_string(taker_left) + "/" +
                         std::to_string(maker_left));
    }
    void on_cancelled(std::int64_t id, std::int64_t qty, CancelReason r) {
        events.push_back("C" + std::to_string(id) + ":" + std::to_string(qty) + (r == CancelReason::User ? ":USER" : ":UNFILLED"));
    }
    void on_modified(std::int64_t id, std::int64_t px, std::int64_t qty) {
        events.push_back("M" + std::to_string(id) + ":" + std::to_string(px) + "x" + std::to_string(qty));
    }
    void on_level_changed(Side side, std::int64_t px, std::int64_t qty, std::int32_t count) {
        level_events.push_back(std::string("L") + name(side) + ":" + std::to_string(px) + "=" + std::to_string(qty) +
                               "/" + std::to_string(count));
        const auto key = std::make_pair(side == Side::Buy ? 0 : 1, px);
        if (qty == 0) levels.erase(key);
        else levels[key] = {qty, count};
    }

    std::vector<std::string> take() {
        auto e = std::move(events);
        events.clear();
        return e;
    }
    std::vector<std::string> take_levels() {
        auto e = std::move(level_events);
        level_events.clear();
        return e;
    }
};

} // namespace tp::test

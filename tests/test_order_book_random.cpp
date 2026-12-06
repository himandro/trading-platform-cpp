// Randomized test: the optimized OrderBook against a deliberately simple reference book built on std::map and
// std::deque. After every operation the two must have produced the same events and hold the same levels.

#include "book_log.hpp"
#include "test.hpp"

#include <algorithm>
#include <deque>
#include <functional>
#include <map>
#include <random>

using namespace tp::engine;
using tp::test::BookLog;

namespace {

// The rules written as plainly as possible.
class ReferenceBook {
public:
    std::vector<std::string> events;

    void submit(std::int64_t id, Side side, OrderType type, std::int64_t price, std::int64_t qty) {
        if (id == 0) return reject(id, "INVALID_ORDER_ID");
        if (resting(id)) return reject(id, "DUPLICATE_ORDER_ID");
        if (qty <= 0) return reject(id, "INVALID_QUANTITY");
        if (type != OrderType::Market && (price < 1 || price > 1000)) return reject(id, "INVALID_PRICE");
        const std::int64_t limit = type == OrderType::Market ? (side == Side::Buy ? 1000 : 1) : price;
        if (type == OrderType::PostOnly && crosses(side, limit)) return reject(id, "POST_ONLY_WOULD_CROSS");
        if (type == OrderType::FOK && available(side, limit) < qty) return reject(id, "FOK_NOT_FILLABLE");
        events.push_back("A" + std::to_string(id));
        const std::int64_t left = match(id, side, limit, qty);
        if (left > 0) {
            if (type == OrderType::Limit || type == OrderType::PostOnly) book(side)[limit].push_back({id, left});
            else events.push_back("C" + std::to_string(id) + ":" + std::to_string(left) + ":UNFILLED");
        }
    }

    bool cancel(std::int64_t id) {
        for (Side s : {Side::Buy, Side::Sell}) {
            for (auto it = book(s).begin(); it != book(s).end(); ++it) {
                auto& q = it->second;
                for (auto o = q.begin(); o != q.end(); ++o) {
                    if (o->id != id) continue;
                    events.push_back("C" + std::to_string(id) + ":" + std::to_string(o->qty) + ":USER");
                    q.erase(o);
                    if (q.empty()) book(s).erase(it);
                    return true;
                }
            }
        }
        return false;
    }

    bool modify(std::int64_t id, std::int64_t price, std::int64_t qty) {
        if (qty <= 0 || price < 1 || price > 1000) return false;
        for (Side s : {Side::Buy, Side::Sell}) {
            for (auto it = book(s).begin(); it != book(s).end(); ++it) {
                auto& q = it->second;
                for (auto o = q.begin(); o != q.end(); ++o) {
                    if (o->id != id) continue;
                    events.push_back("M" + std::to_string(id) + ":" + std::to_string(price) + "x" + std::to_string(qty));
                    if (it->first == price && qty <= o->qty) { // reduce in place, keep priority
                        o->qty = qty;
                        return true;
                    }
                    q.erase(o);
                    if (q.empty()) book(s).erase(it);
                    const std::int64_t left = match(id, s, price, qty);
                    if (left > 0) book(s)[price].push_back({id, left});
                    return true;
                }
            }
        }
        return false;
    }

    // "BUY:price=qty/count" for every level, best first
    std::vector<std::string> levels() {
        std::vector<std::string> out;
        for (auto it = bids_.rbegin(); it != bids_.rend(); ++it) out.push_back(level("BUY", it->first, it->second));
        for (auto it = asks_.begin(); it != asks_.end(); ++it) out.push_back(level("SELL", it->first, it->second));
        return out;
    }

private:
    struct O {
        std::int64_t id, qty;
    };
    std::map<std::int64_t, std::deque<O>> bids_, asks_;

    std::map<std::int64_t, std::deque<O>>& book(Side s) { return s == Side::Buy ? bids_ : asks_; }

    static std::string level(const char* side, std::int64_t px, const std::deque<O>& q) {
        std::int64_t total = 0;
        for (const auto& o : q) total += o.qty;
        return std::string(side) + ":" + std::to_string(px) + "=" + std::to_string(total) + "/" + std::to_string(q.size());
    }

    void reject(std::int64_t id, const char* why) { events.push_back("R" + std::to_string(id) + ":" + why); }

    bool resting(std::int64_t id) {
        for (auto* b : {&bids_, &asks_})
            for (auto& [px, q] : *b)
                for (auto& o : q)
                    if (o.id == id) return true;
        return false;
    }

    bool crosses(Side side, std::int64_t limit) {
        if (side == Side::Buy) return !asks_.empty() && asks_.begin()->first <= limit;
        return !bids_.empty() && bids_.rbegin()->first >= limit;
    }

    std::int64_t available(Side side, std::int64_t limit) {
        std::int64_t sum = 0;
        if (side == Side::Buy) {
            for (auto& [px, q] : asks_) if (px <= limit) for (auto& o : q) sum += o.qty;
        } else {
            for (auto& [px, q] : bids_) if (px >= limit) for (auto& o : q) sum += o.qty;
        }
        return sum;
    }

    std::int64_t match(std::int64_t id, Side side, std::int64_t limit, std::int64_t qty) {
        auto& opp = book(opposite(side));
        while (qty > 0 && crosses(side, limit)) {
            auto it = side == Side::Buy ? opp.begin() : std::prev(opp.end());
            auto& q = it->second;
            while (qty > 0 && !q.empty()) {
                O& m = q.front();
                const std::int64_t fill = std::min(qty, m.qty);
                qty -= fill;
                m.qty -= fill;
                events.push_back("T" + std::to_string(id) + "x" + std::to_string(m.id) + ":" + tp::test::name(side) + ":" +
                                 std::to_string(it->first) + "x" + std::to_string(fill) + ":" + std::to_string(qty) + "/" +
                                 std::to_string(m.qty));
                if (m.qty == 0) q.pop_front();
            }
            if (q.empty()) opp.erase(it);
        }
        return qty;
    }
};

std::vector<std::string> engine_levels(OrderBook<BookLog>& book) {
    std::vector<std::string> out;
    for (Side s : {Side::Buy, Side::Sell}) {
        book.for_each_level(s, [&](std::int64_t px, std::int64_t q, std::int32_t n) {
            out.push_back(std::string(tp::test::name(s)) + ":" + std::to_string(px) + "=" + std::to_string(q) + "/" + std::to_string(n));
        });
    }
    return out;
}

std::vector<std::string> mirror_levels(const BookLog& log) {
    std::vector<std::string> bids, asks;
    for (const auto& [key, v] : log.levels) {
        auto s = std::string(key.first == 0 ? "BUY" : "SELL") + ":" + std::to_string(key.second) + "=" +
                 std::to_string(v.first) + "/" + std::to_string(v.second);
        (key.first == 0 ? bids : asks).push_back(s);
    }
    std::reverse(bids.begin(), bids.end()); // best (highest) bid first
    bids.insert(bids.end(), asks.begin(), asks.end());
    return bids;
}

} // namespace

TEST_CASE("book random: same events and levels as the reference, plus level-event mirror") {
    int mismatches = 0;
    for (std::uint64_t seed = 1; seed <= 40 && mismatches == 0; ++seed) {
        BookLog log;
        OrderBook<BookLog> book(1, 1000, 16, log); // tiny pre-size: exercises pool and map growth
        ReferenceBook ref;
        std::mt19937_64 rng(seed);
        std::int64_t next_id = 1;
        for (int step = 0; step < 3'000; ++step) {
            const int op = static_cast<int>(rng() % 10);
            const Side side = rng() % 2 ? Side::Buy : Side::Sell;
            const std::int64_t px = 480 + static_cast<std::int64_t>(rng() % 40);
            const std::int64_t qty = 1 + static_cast<std::int64_t>(rng() % 50);
            const std::int64_t some_id = 1 + static_cast<std::int64_t>(rng() % static_cast<std::uint64_t>(next_id));
            bool a = false, b = false;
            if (op < 5) {
                const OrderType types[] = {OrderType::Limit, OrderType::Limit, OrderType::Market, OrderType::IOC,
                                           OrderType::FOK, OrderType::PostOnly};
                const OrderType t = types[rng() % 6];
                const std::int64_t id = rng() % 50 == 0 ? some_id : next_id++; // sometimes a duplicate id
                book.submit(id, side, t, px, qty);
                ref.submit(id, side, t, px, qty);
            } else if (op < 8) {
                a = book.cancel(some_id);
                b = ref.cancel(some_id);
            } else {
                a = book.modify(some_id, px, qty);
                b = ref.modify(some_id, px, qty);
            }
            const bool same = a == b && log.events == ref.events && engine_levels(book) == ref.levels() &&
                              mirror_levels(log) == ref.levels();
            if (!same) {
                std::printf("  seed %llu step %d: engine and reference differ\n", static_cast<unsigned long long>(seed), step);
                ++mismatches;
                break;
            }
            log.events.clear();
            ref.events.clear();
        }
    }
    CHECK_EQ(mismatches, 0);
}

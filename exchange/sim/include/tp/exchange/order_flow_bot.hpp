#pragma once
// OrderFlowBot: synthetic market participants, so the books and the feed move without a broker. Same mix as the
// Java bot, paced at a configured number of actions per second across all instruments:
//   ~50% passive limit 1-30 ticks from a randomly walking mid (adds depth)
//   ~35% cancel of one of its recent orders                   (removes depth)
//   ~15% aggressive IOC a few ticks through the mid            (trades)
// Runs on the exchange thread. Bot orders get no execution reports.

#include "tp/engine/order_book.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <functional>
#include <random>
#include <vector>

namespace tp::exchange {

template <typename Book>
class OrderFlowBot {
public:
    struct Lane {
        Book* book;
        std::int64_t mid;
        std::array<std::int64_t, 4096> recent{};
        std::uint64_t recent_count = 0;
    };

    // next_id: shared exchange order-id sequence; after_action: called after each action (flushes market data)
    OrderFlowBot(double actions_per_second, std::uint64_t seed, std::function<std::int64_t()> next_id,
                 std::function<void()> after_action)
        : rate_(actions_per_second), rng_(seed), next_id_(std::move(next_id)), after_(std::move(after_action)) {}

    void add(Book* book, std::int64_t mid_ticks) { lanes_.push_back({book, mid_ticks}); }

    // Performs the actions due by now (at most 1,000 per call so FIX keeps being served). Returns how many.
    int do_work(std::int64_t now_ns) {
        if (rate_ <= 0 || lanes_.empty()) return 0;
        if (start_ns_ < 0) start_ns_ = now_ns;
        const auto due = static_cast<std::int64_t>(double(now_ns - start_ns_) * rate_ / 1e9) - actions_;
        const int n = static_cast<int>(std::min<std::int64_t>(due, 1000));
        for (int i = 0; i < n; ++i) {
            act(lanes_[rng_() % lanes_.size()]);
            after_();
        }
        actions_ += std::max(n, 0);
        return std::max(n, 0);
    }

    std::int64_t actions() const { return actions_; }

private:
    static constexpr std::size_t MAX_RESTING_PER_BOOK = 2000;

    void act(Lane& l) {
        using namespace tp::engine;
        if (rng_() % 20 == 0) l.mid += rng_() % 2 ? 1 : -1; // random walk
        const bool full = l.book->resting_orders() > MAX_RESTING_PER_BOOK;
        const auto roll = rng_() % 100;
        const Side side = rng_() % 2 ? Side::Buy : Side::Sell;
        if (roll < 50 && !full) {
            const double u = std::uniform_real_distribution<double>(0.0, 1.0)(rng_);
            const std::int64_t dist = 1 + std::min<std::int64_t>(29, static_cast<std::int64_t>(-std::log(1 - u) * 6));
            const std::int64_t id = next_id_();
            l.book->submit(id, side, OrderType::Limit, clamp(side == Side::Buy ? l.mid - dist : l.mid + dist),
                           1 + static_cast<std::int64_t>(rng_() % 100));
            l.recent[l.recent_count++ & 4095] = id;
        } else if (roll < 85 || full) {
            if (l.recent_count > 0) l.book->cancel(l.recent[rng_() % std::min<std::uint64_t>(l.recent_count, 4096)]);
        } else {
            l.book->submit(next_id_(), side, OrderType::IOC, clamp(side == Side::Buy ? l.mid + 3 : l.mid - 3),
                           1 + static_cast<std::int64_t>(rng_() % 150));
        }
    }

    static std::int64_t clamp(std::int64_t ticks) { return std::max<std::int64_t>(1, std::min<std::int64_t>(1'000'000, ticks)); }

    double rate_;
    std::mt19937_64 rng_;
    std::function<std::int64_t()> next_id_;
    std::function<void()> after_;
    std::vector<Lane> lanes_;
    std::int64_t start_ns_ = -1, actions_ = 0;
};

} // namespace tp::exchange

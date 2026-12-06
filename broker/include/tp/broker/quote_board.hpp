#pragma once
// QuoteBoard: top of book per (venue, symbol). Written by the broker's market-data thread, read lock-free by the
// core thread (OMS price bands, SOR routing). A port of the Java QuoteBoard.
//
//   market-data thread ──update()──▶ [ Seqlock<Quote> per venue x symbol ] ◀──read()/best()── OMS, SOR
//
// Each slot is a Seqlock, so a reader never sees a torn quote (a bid from one update and an ask from the next),
// and the writer never waits. Prices are feed mantissas (exponent -6), the same as the broker's order prices.

#include "tp/seqlock.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace tp::broker {

inline constexpr std::int64_t NO_PRICE = INT64_MIN;

struct Quote {
    std::int64_t bid = NO_PRICE, bid_qty = 0, ask = NO_PRICE, ask_qty = 0, last = NO_PRICE, updated_ns = 0;
    bool live = false;           // the venue's book is in sequence (not recovering)
    int bid_venue = -1, ask_venue = -1; // for best(): where the best bid and ask are

    bool has_bid() const noexcept { return bid != NO_PRICE && bid_qty > 0; }
    bool has_ask() const noexcept { return ask != NO_PRICE && ask_qty > 0; }
    // Mid price, or NO_PRICE unless both sides are present.
    std::int64_t mid() const noexcept { return has_bid() && has_ask() ? (bid + ask) / 2 : NO_PRICE; }
};

class QuoteBoard {
public:
    static constexpr int MAX_VENUES = 4;
    static constexpr int MAX_SYMBOLS = 64;

    // stale_after_ms: a venue with no packet (data or heartbeat) for this long is treated as down.
    QuoteBoard(std::vector<std::string> venues, std::int64_t stale_after_ms)
        : venues_(std::move(venues)), stale_after_ns_(stale_after_ms * 1'000'000) {
        if (venues_.empty() || venues_.size() > MAX_VENUES) throw std::invalid_argument("1..4 venues");
    }

    QuoteBoard(const QuoteBoard&) = delete;
    QuoteBoard& operator=(const QuoteBoard&) = delete;

    int venue_count() const noexcept { return static_cast<int>(venues_.size()); }
    const std::string& venue_name(int v) const { return venues_[static_cast<std::size_t>(v)]; }
    int symbol_count() const noexcept { return symbol_count_.load(std::memory_order_acquire); }
    std::string_view symbol(int i) const noexcept { return {symbols_[i].data(), symbol_len_[i]}; }

    // Index of a symbol, or -1 if the board has never seen it. Any thread; a short linear scan (a few symbols).
    int symbol_index(std::string_view symbol) const noexcept {
        const int n = symbol_count();
        for (int i = 0; i < n; ++i) {
            if (symbol_len_[i] == symbol.size() && std::memcmp(symbols_[i].data(), symbol.data(), symbol.size()) == 0) return i;
        }
        return -1;
    }

    // ---- writer (market-data thread)

    // Registers a symbol; returns its index, or -1 if the board is full.
    int register_symbol(std::string_view symbol) {
        const int existing = symbol_index(symbol);
        if (existing >= 0) return existing;
        const int n = symbol_count_.load(std::memory_order_relaxed);
        if (n == MAX_SYMBOLS || symbol.size() > 12) return -1;
        std::memcpy(symbols_[n].data(), symbol.data(), symbol.size());
        symbol_len_[n] = symbol.size();
        symbol_count_.store(n + 1, std::memory_order_release); // publishes the name written above
        return n;
    }

    void update(int venue, int symbol, const Quote& q) { slots_[venue][symbol].store(q); }

    // A packet arrived from this venue (data or heartbeat).
    void touch_venue(int venue, std::int64_t now_ns) { last_packet_ns_[venue].store(now_ns, std::memory_order_release); }

    // ---- readers (any thread)

    bool venue_alive(int venue, std::int64_t now_ns) const noexcept {
        const std::int64_t t = last_packet_ns_[venue].load(std::memory_order_acquire);
        return t != 0 && now_ns - t < stale_after_ns_;
    }

    // One venue's quote. False if the symbol is unknown.
    bool read(int venue, int symbol, Quote& out) const noexcept {
        if (symbol < 0 || symbol >= symbol_count()) {
            out = Quote{};
            return false;
        }
        out = slots_[venue][symbol].load();
        out.bid_venue = out.ask_venue = venue;
        return true;
    }

    // Consolidated top of book across the venues that are live and whose feed is alive: highest bid, lowest ask,
    // with the venue each came from; `last` is the most recently updated venue's last trade.
    bool best(int symbol, std::int64_t now_ns, Quote& out) const noexcept {
        out = Quote{};
        if (symbol < 0 || symbol >= symbol_count()) return false;
        std::int64_t newest = INT64_MIN;
        Quote q;
        for (int v = 0; v < venue_count(); ++v) {
            if (!read(v, symbol, q) || !q.live || !venue_alive(v, now_ns)) continue;
            out.live = true;
            if (q.has_bid() && (!out.has_bid() || q.bid > out.bid)) {
                out.bid = q.bid;
                out.bid_qty = q.bid_qty;
                out.bid_venue = v;
            }
            if (q.has_ask() && (!out.has_ask() || q.ask < out.ask)) {
                out.ask = q.ask;
                out.ask_qty = q.ask_qty;
                out.ask_venue = v;
            }
            if (q.last != NO_PRICE && q.updated_ns > newest) {
                newest = q.updated_ns;
                out.last = q.last;
            }
        }
        return out.live;
    }

    // Reference price for risk checks: the consolidated mid, else the last trade, else NO_PRICE.
    std::int64_t reference_price(int symbol, std::int64_t now_ns) const noexcept {
        Quote q;
        if (!best(symbol, now_ns, q)) return NO_PRICE;
        const std::int64_t mid = q.mid();
        return mid != NO_PRICE ? mid : q.last;
    }

private:
    std::vector<std::string> venues_;
    std::int64_t stale_after_ns_;
    Seqlock<Quote> slots_[MAX_VENUES][MAX_SYMBOLS];
    std::atomic<std::int64_t> last_packet_ns_[MAX_VENUES]{};
    std::array<char, 12> symbols_[MAX_SYMBOLS]{};
    std::size_t symbol_len_[MAX_SYMBOLS]{};
    std::atomic<int> symbol_count_{0};
};

} // namespace tp::broker

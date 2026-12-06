#pragma once
// FeedHandler: rebuilds L2 books from one exchange's feed and recovers from gaps with snapshots. A port of the Java
// FeedHandler; the wire format is md_messages.hpp (the same as the Java feed).
//
// Recovery:
//   1. A book starts RECOVERING. A lost incremental packet (packet-sequence gap) puts every book back into recovery
//      (the lost packet could have held any instrument's changes); so does an rptSeq gap in one instrument.
//   2. While recovering, the book's incremental messages are buffered.
//   3. When a complete snapshot (all chunks) arrives, it replaces the book, and buffered messages with
//      rptSeq > lastRptSeq are replayed in order. If they continue the sequence without a hole the book is LIVE;
//      otherwise it waits for the next snapshot, keeping what it buffered.
//   4. While live, each message must have rptSeq = previous + 1; older ones are duplicates and ignored.
//
// Single-threaded: the broker's market-data thread calls on_packet(). Listener callbacks (template, no virtuals):
//   on_book_changed(const L2Book&), on_trade(const L2Book&, price, qty), on_state_changed(const L2Book&)

#include "tp/md/md_reader.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace tp::broker {

// One instrument's market-by-price book, as rebuilt from the feed. Levels are kept in sorted vectors, best first:
// books are shallow and changes cluster at the top, so this beats a tree and allocates only when a side grows.
class L2Book {
public:
    enum class State { Recovering, Live };

    struct Level {
        std::int64_t price, qty;
        std::uint32_t orders;
    };

    explicit L2Book(std::uint32_t security_id) : security_id_(security_id), symbol_("#" + std::to_string(security_id)) {}

    std::uint32_t security_id() const noexcept { return security_id_; }
    const std::string& symbol() const noexcept { return symbol_; }
    bool has_definition() const noexcept { return symbol_[0] != '#'; }
    State state() const noexcept { return state_; }
    bool live() const noexcept { return state_ == State::Live; }
    std::uint64_t last_rpt_seq() const noexcept { return last_rpt_seq_; }
    std::uint64_t recoveries() const noexcept { return recoveries_; }

    const std::vector<Level>& bids() const noexcept { return bids_; }
    const std::vector<Level>& asks() const noexcept { return asks_; }
    std::int64_t best_bid() const noexcept { return bids_.empty() ? md::PRICE_NULL : bids_.front().price; }
    std::int64_t best_ask() const noexcept { return asks_.empty() ? md::PRICE_NULL : asks_.front().price; }
    std::int64_t best_bid_qty() const noexcept { return bids_.empty() ? 0 : bids_.front().qty; }
    std::int64_t best_ask_qty() const noexcept { return asks_.empty() ? 0 : asks_.front().qty; }
    std::int64_t last_trade_price() const noexcept { return last_trade_px_; }
    std::int64_t volume() const noexcept { return volume_; }
    std::int64_t trade_count() const noexcept { return trades_; }

private:
    template <typename L>
    friend class FeedHandler;

    void set_level(md::BookSide side, std::int64_t price, std::int64_t qty, std::uint32_t orders) {
        const bool bid = side == md::BookSide::Bid;
        auto& v = bid ? bids_ : asks_;
        // first level that is not better than `price` (bids descending, asks ascending)
        const auto it = std::lower_bound(v.begin(), v.end(), price, [bid](const Level& l, std::int64_t p) {
            return bid ? l.price > p : l.price < p;
        });
        const bool found = it != v.end() && it->price == price;
        if (qty == 0) {
            if (found) v.erase(it);
        } else if (found) {
            it->qty = qty;
            it->orders = orders;
        } else {
            v.insert(it, Level{price, qty, orders});
        }
    }

    void trade(std::int64_t price, std::int64_t qty) {
        last_trade_px_ = price;
        volume_ += qty;
        ++trades_;
    }

    std::uint32_t security_id_;
    std::string symbol_;
    State state_ = State::Recovering;
    std::uint64_t last_rpt_seq_ = 0, recoveries_ = 0;
    std::vector<Level> bids_, asks_;
    std::int64_t last_trade_px_ = md::PRICE_NULL, volume_ = 0, trades_ = 0;
};

template <typename Listener>
class FeedHandler {
public:
    static constexpr std::size_t MAX_BUFFERED = 100'000; // per instrument while recovering; older ones are dropped
    static constexpr std::uint32_t MAX_SECURITY_ID = 1023;

    explicit FeedHandler(Listener& listener) : listener_(listener) {}

    // Decodes and applies one packet. False if it was malformed.
    bool on_packet(const std::uint8_t* data, int len) {
        if (md::read_packet(data, len, *this)) return true;
        ++malformed_;
        return false;
    }

    // The book of a security id, or nullptr if the feed hasn't mentioned it.
    const L2Book* book(std::uint32_t security_id) const {
        return security_id <= MAX_SECURITY_ID ? books_[security_id].get() : nullptr;
    }
    const L2Book* book(std::string_view symbol) const {
        for (const auto& b : books_) if (b && b->symbol() == symbol) return b.get();
        return nullptr;
    }

    std::uint64_t incremental_packets() const noexcept { return incremental_packets_; }
    std::uint64_t snapshot_packets() const noexcept { return snapshot_packets_; }
    std::uint64_t packet_gaps() const noexcept { return packet_gaps_; }
    std::uint64_t malformed_packets() const noexcept { return malformed_; }
    std::uint64_t heartbeats() const noexcept { return heartbeats_; }

    // ---- md::read_packet handler (called by on_packet)

    void on_packet(std::uint16_t channel, std::uint64_t seq, std::uint16_t) {
        if (channel == md::CHANNEL_INCREMENTAL) ++incremental_packets_;
        else if (channel == md::CHANNEL_SNAPSHOT) ++snapshot_packets_;
        else return;
        std::uint64_t& expected = expected_seq_[channel];
        if (expected != 0 && seq > expected && channel == md::CHANNEL_INCREMENTAL) {
            packet_gaps_ += seq - expected;
            for (auto& b : books_) if (b) stale(*b);
        }
        if (seq >= expected) expected = seq + 1;
    }

    void on_definition(const md::DefinitionMsg& m) {
        L2Book* b = book_for(m.security_id);
        if (b && b->symbol_ != m.symbol) {
            b->symbol_ = m.symbol;
            listener_.on_book_changed(*b); // now it has a name
        }
    }

    void on_level(const md::LevelUpdateMsg& m) {
        if (L2Book* b = book_for(m.security_id)) {
            incremental(*b, Pending{m.rpt_seq, false, m.side, m.price, static_cast<std::int64_t>(m.qty), m.order_count});
        }
    }

    void on_trade(const md::TradeMsg& m) {
        if (L2Book* b = book_for(m.security_id)) {
            incremental(*b, Pending{m.rpt_seq, true, md::BookSide::Bid, m.price, static_cast<std::int64_t>(m.qty), 0});
        }
    }

    void on_heartbeat() { ++heartbeats_; }

    void on_snapshot(const md::SnapshotMsg& m) {
        L2Book* b = book_for(m.security_id);
        if (!b || b->live()) return; // a live book doesn't need it
        Assembly& a = assemblies_[m.security_id];
        if (m.chunk == 1) {
            a.levels.clear();
            a.last_rpt_seq = m.last_rpt_seq;
            a.chunk_count = m.chunk_count;
            a.next_chunk = 1;
        } else if (a.next_chunk != m.chunk || a.last_rpt_seq != m.last_rpt_seq) {
            a.next_chunk = -1; // lost a chunk: wait for the next snapshot
            return;
        }
        a.levels.insert(a.levels.end(), m.levels.begin(), m.levels.end());
        ++a.next_chunk;
        if (m.chunk == a.chunk_count) load(*b, a);
    }

private:
    struct Pending { // an incremental message kept for replay
        std::uint64_t rpt_seq;
        bool trade;
        md::BookSide side;
        std::int64_t price, qty;
        std::uint32_t orders;
    };

    struct Assembly { // a snapshot being assembled from its chunks
        std::uint64_t last_rpt_seq = 0;
        int chunk_count = 0, next_chunk = -1;
        std::vector<md::SnapshotLevel> levels;
    };

    L2Book* book_for(std::uint32_t id) {
        if (id > MAX_SECURITY_ID) return nullptr;
        if (!books_[id]) books_[id] = std::make_unique<L2Book>(id);
        return books_[id].get();
    }

    void incremental(L2Book& b, const Pending& p) {
        if (b.live()) {
            if (p.rpt_seq <= b.last_rpt_seq_) return; // duplicate
            if (p.rpt_seq == b.last_rpt_seq_ + 1) {
                apply(b, p);
                return;
            }
            stale(b); // a hole: this instrument lost a message
        }
        auto& q = buffered_[b.security_id()];
        if (q.size() == MAX_BUFFERED) q.pop_front();
        q.push_back(p);
    }

    void apply(L2Book& b, const Pending& p) {
        b.last_rpt_seq_ = p.rpt_seq;
        if (p.trade) {
            b.trade(p.price, p.qty);
            listener_.on_trade(b, p.price, p.qty);
        } else {
            b.set_level(p.side, p.price, p.qty, p.orders);
            listener_.on_book_changed(b);
        }
    }

    void stale(L2Book& b) {
        if (b.state_ == L2Book::State::Recovering) return;
        b.state_ = L2Book::State::Recovering;
        listener_.on_state_changed(b);
    }

    void load(L2Book& b, Assembly& a) {
        b.bids_.clear();
        b.asks_.clear();
        for (const auto& l : a.levels) b.set_level(l.side, l.price, static_cast<std::int64_t>(l.qty), l.order_count);
        b.last_rpt_seq_ = a.last_rpt_seq;
        a.next_chunk = -1;
        ++b.recoveries_;
        auto& q = buffered_[b.security_id()];
        while (!q.empty()) {
            const Pending p = q.front();
            if (p.rpt_seq <= b.last_rpt_seq_) {
                q.pop_front(); // already in the snapshot
            } else if (p.rpt_seq == b.last_rpt_seq_ + 1) {
                q.pop_front();
                apply(b, p);
            } else {
                listener_.on_book_changed(b); // a hole: keep the rest, wait for the next snapshot
                return;
            }
        }
        b.state_ = L2Book::State::Live;
        listener_.on_book_changed(b);
        listener_.on_state_changed(b);
    }

    Listener& listener_;
    std::array<std::unique_ptr<L2Book>, MAX_SECURITY_ID + 1> books_{};
    std::array<std::deque<Pending>, MAX_SECURITY_ID + 1> buffered_{};
    std::array<Assembly, MAX_SECURITY_ID + 1> assemblies_{};
    std::uint64_t expected_seq_[3]{};
    std::uint64_t incremental_packets_ = 0, snapshot_packets_ = 0, packet_gaps_ = 0, malformed_ = 0, heartbeats_ = 0;
};

} // namespace tp::broker

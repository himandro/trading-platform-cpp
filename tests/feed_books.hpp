#pragma once
// Rebuilds L2 books from market-data packets (for tests): one from the incremental channel, one from snapshots.

#include "tp/engine/types.hpp"
#include "tp/md/md_reader.hpp"

#include <map>
#include <string>

namespace tp::test {

// "BID|price" -> "qty/orders", per securityId
using Levels = std::map<std::string, std::string>;

struct FeedBooks {
    std::map<std::uint32_t, Levels> incremental, snapshot, building;
    std::map<std::uint32_t, std::uint64_t> rpt_seq;
    std::map<std::uint32_t, std::string> symbols;
    std::uint64_t next_seq[3]{};
    int gaps = 0, trades = 0, level_updates = 0, snapshots_complete = 0;

    void on_packet(std::uint16_t channel, std::uint64_t seq, std::uint16_t) {
        if (channel > 2) return;
        if (next_seq[channel] != 0 && seq != next_seq[channel]) ++gaps;
        next_seq[channel] = seq + 1;
    }
    void on_level(const md::LevelUpdateMsg& m) {
        ++level_updates;
        check_rpt(m.security_id, m.rpt_seq);
        auto& b = incremental[m.security_id];
        const std::string key = (m.side == md::BookSide::Bid ? "BID|" : "ASK|") + std::to_string(m.price);
        if (m.qty == 0) b.erase(key);
        else b[key] = std::to_string(m.qty) + "/" + std::to_string(m.order_count);
    }
    void on_trade(const md::TradeMsg& m) {
        ++trades;
        check_rpt(m.security_id, m.rpt_seq);
    }
    void on_definition(const md::DefinitionMsg& m) { symbols[m.security_id] = m.symbol; }
    void on_snapshot(const md::SnapshotMsg& m) {
        if (m.chunk == 1) building[m.security_id].clear();
        auto& b = building[m.security_id];
        for (const auto& l : m.levels) {
            b[(l.side == md::BookSide::Bid ? "BID|" : "ASK|") + std::to_string(l.price)] =
                std::to_string(l.qty) + "/" + std::to_string(l.order_count);
        }
        if (m.chunk == m.chunk_count) {
            snapshot[m.security_id] = b;
            ++snapshots_complete;
        }
    }
    void on_heartbeat() {}

private:
    void check_rpt(std::uint32_t id, std::uint64_t seq) {
        if (seq != rpt_seq[id] + 1) ++gaps;
        rpt_seq[id] = seq;
    }
};

// The engine's levels in the same form, prices scaled to the feed (price * tick_to_price).
template <typename Book>
Levels engine_levels(const Book& book, std::int64_t tick_to_price) {
    Levels out;
    for (auto side : {engine::Side::Buy, engine::Side::Sell}) {
        book.for_each_level(side, [&](std::int64_t px, std::int64_t q, std::int32_t n) {
            out[(side == engine::Side::Buy ? "BID|" : "ASK|") + std::to_string(px * tick_to_price)] =
                std::to_string(q) + "/" + std::to_string(n);
        });
    }
    return out;
}

} // namespace tp::test

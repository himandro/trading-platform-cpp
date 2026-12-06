#pragma once
// MarketDataFeed: the broker's market-data thread. Receives each venue's UDP feed (incremental + snapshot
// channels), rebuilds the books with a FeedHandler per venue and writes every venue's top of book to the QuoteBoard.
//
//   venue A feed ──UDP──▶ FeedHandler A ─┐
//                                        ├──▶ QuoteBoard ──▶ OMS (price bands), SOR (routing)
//   venue B feed ──UDP──▶ FeedHandler B ─┘
//
// A port of the Java MarketDataAgent. Tests can skip the sockets and call on_packet() directly.

#include "tp/broker/feed_handler.hpp"
#include "tp/broker/quote_board.hpp"
#include "tp/clock.hpp"
#include "tp/net/net.hpp"

#include <algorithm>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace tp::broker {

struct FeedEndpoints {
    std::string incremental_host;
    std::uint16_t incremental_port;
    std::string snapshot_host;
    std::uint16_t snapshot_port;
};

class MarketDataFeed {
public:
    // One entry per venue, in QuoteBoard venue order; nullopt = no feed for that venue (no sockets).
    MarketDataFeed(QuoteBoard& board, const std::vector<std::optional<FeedEndpoints>>& feeds) : board_(board) {
        for (std::size_t v = 0; v < feeds.size(); ++v) {
            auto f = std::make_unique<Venue>(board_, static_cast<int>(v));
            if (feeds[v]) {
                f->incremental = std::make_unique<net::UdpReceiver>(feeds[v]->incremental_host, feeds[v]->incremental_port);
                f->snapshot = std::make_unique<net::UdpReceiver>(feeds[v]->snapshot_host, feeds[v]->snapshot_port);
            }
            venues_.push_back(std::move(f));
        }
    }

    // One pass: up to 64 datagrams per socket. Returns the number of packets handled.
    int do_work() {
        int work = 0;
        for (std::size_t v = 0; v < venues_.size(); ++v) {
            Venue& f = *venues_[v];
            if (f.incremental) work += drain(*f.incremental, static_cast<int>(v));
            if (f.snapshot) work += drain(*f.snapshot, static_cast<int>(v));
        }
        return work;
    }

    // Hands one packet of a venue's feed to its FeedHandler (do_work does this for UDP; tests call it directly).
    bool on_packet(int venue, const std::uint8_t* data, int len) {
        Venue& f = *venues_[static_cast<std::size_t>(venue)];
        board_.touch_venue(venue, now_ns());
        return f.handler.on_packet(data, len);
    }

    std::uint64_t packet_gaps(int venue) const { return venues_[static_cast<std::size_t>(venue)]->handler.packet_gaps(); }
    const L2Book* book(int venue, std::string_view symbol) const { return venues_[static_cast<std::size_t>(venue)]->handler.book(symbol); }

private:
    // Per venue: sockets, its FeedHandler, and the listener that copies top of book to the board.
    struct Venue {
        QuoteBoard& board;
        int venue;
        std::unique_ptr<net::UdpReceiver> incremental, snapshot;
        int symbol_index[1024]; // security id -> board symbol index
        FeedHandler<Venue> handler{*this};

        Venue(QuoteBoard& b, int v) : board(b), venue(v) { std::fill(std::begin(symbol_index), std::end(symbol_index), -1); }

        void on_book_changed(const L2Book& b) { publish(b); }
        void on_trade(const L2Book& b, std::int64_t, std::int64_t) { publish(b); }
        void on_state_changed(const L2Book& b) { publish(b); }

        void publish(const L2Book& b) {
            if (!b.has_definition()) return; // no symbol yet: wait for the InstrumentDefinition
            int& s = symbol_index[b.security_id()];
            if (s < 0) s = board.register_symbol(b.symbol());
            if (s < 0) return;
            Quote q;
            q.bid = b.best_bid();
            q.bid_qty = b.best_bid_qty();
            q.ask = b.best_ask();
            q.ask_qty = b.best_ask_qty();
            q.last = b.last_trade_price();
            q.live = b.live();
            q.updated_ns = now_ns();
            board.update(venue, s, q);
        }
    };

    int drain(net::UdpReceiver& rx, int venue) {
        int n = 0, len;
        while (n < 64 && (len = rx.receive(reinterpret_cast<char*>(buf_), sizeof buf_)) > 0) {
            on_packet(venue, buf_, len);
            ++n;
        }
        return n;
    }

    QuoteBoard& board_;
    std::vector<std::unique_ptr<Venue>> venues_;
    std::uint8_t buf_[2048];
};

} // namespace tp::broker

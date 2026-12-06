#include "feed_books.hpp"
#include "test.hpp"
#include "tp/broker/market_data.hpp"
#include "tp/engine/order_book.hpp"
#include "tp/md/md_publisher.hpp"

#include <random>
#include <vector>

using namespace tp;
using namespace tp::md;
using namespace tp::engine;
using tp::broker::FeedHandler;
using tp::broker::L2Book;

namespace {

struct Capture : PacketSink {
    std::vector<std::vector<std::uint8_t>> packets;
    void send(const std::uint8_t* d, int len) override { packets.emplace_back(d, d + len); }
};

// Publishes market data for every engine event (security id 1, tick = price), as the exchange does.
struct Publish : MatchListener {
    MarketDataPublisher* pub = nullptr;
    std::uint64_t trade_id = 0;
    void on_level_changed(Side s, std::int64_t px, std::int64_t q, std::int32_t n) {
        pub->level_update(1, s == Side::Buy ? BookSide::Bid : BookSide::Ask, px, static_cast<std::uint64_t>(q), static_cast<std::uint32_t>(n), 0);
    }
    void on_trade(std::int64_t, std::int64_t, Side s, std::int64_t px, std::int64_t q, std::int64_t, std::int64_t) {
        pub->trade(1, px, static_cast<std::uint64_t>(q), s == Side::Buy ? AggressorSide::Buy : AggressorSide::Sell, ++trade_id, 0);
    }
};

// The exchange's side: an engine book and its feed.
struct Exchange {
    Capture inc, snap;
    MarketDataPublisher pub{inc, snap, 1000};
    Publish events{{}, &pub};
    OrderBook<Publish> book{1, 1000, 4096, events};
    std::mt19937_64 r{7};
    std::int64_t id = 1;
    // n random orders, one packet each
    void orders(int n) {
        for (int i = 0; i < n; ++i) {
            const Side s = r() % 2 ? Side::Buy : Side::Sell;
            const std::int64_t px = 400 + static_cast<std::int64_t>(r() % 200), q = 1 + static_cast<std::int64_t>(r() % 50);
            if (r() % 4 == 0) book.cancel(1 + static_cast<std::int64_t>(r() % static_cast<std::uint64_t>(id)));
            else book.submit(id++, s, OrderType::Limit, px, q);
            pub.flush();
        }
    }
    void snapshot() {
        pub.instrument_definition(1, "INFY", 1, 1, 1000);
        pub.snapshot(1, book, 1, Side::Buy, Side::Sell);
    }
};

struct Counter {
    int changes = 0, trades = 0, states = 0;
    void on_book_changed(const L2Book&) { ++changes; }
    void on_trade(const L2Book&, std::int64_t, std::int64_t) { ++trades; }
    void on_state_changed(const L2Book&) { ++states; }
};

tp::test::Levels levels(const L2Book& b) {
    tp::test::Levels out;
    for (const auto& l : b.bids()) out["BID|" + std::to_string(l.price)] = std::to_string(l.qty) + "/" + std::to_string(l.orders);
    for (const auto& l : b.asks()) out["ASK|" + std::to_string(l.price)] = std::to_string(l.qty) + "/" + std::to_string(l.orders);
    return out;
}

// Delivers packets [from, to) of a capture; skips index `drop` (-1 = none).
template <typename H>
void deliver(H& h, const Capture& c, std::size_t from, std::size_t to, std::size_t drop = SIZE_MAX) {
    for (std::size_t i = from; i < to; ++i) {
        if (i != drop) CHECK(h.on_packet(c.packets[i].data(), static_cast<int>(c.packets[i].size())));
    }
}

} // namespace

TEST_CASE("feed handler: recovers from a snapshot, stays in sequence, recovers again after a lost packet") {
    auto ex = std::make_unique<Exchange>();
    Counter counter;
    auto h = std::make_unique<FeedHandler<Counter>>(counter);

    ex->orders(300); // the broker starts late: these are buffered, the book is RECOVERING
    deliver(*h, ex->inc, 0, ex->inc.packets.size());
    const L2Book* b = h->book(1);
    CHECK(b != nullptr && !b->live());

    ex->snapshot(); // snapshot + buffered replay -> LIVE
    deliver(*h, ex->snap, 0, ex->snap.packets.size());
    CHECK(b->live());
    CHECK_EQ(b->symbol(), std::string("INFY"));
    CHECK(levels(*b) == tp::test::engine_levels(ex->book, 1));

    std::size_t seen = ex->inc.packets.size();
    ex->orders(2'000); // in sequence
    deliver(*h, ex->inc, seen, ex->inc.packets.size());
    CHECK(b->live());
    CHECK(levels(*b) == tp::test::engine_levels(ex->book, 1));
    CHECK(b->trade_count() > 0);
    CHECK_EQ(h->packet_gaps(), 0u);

    seen = ex->inc.packets.size();
    ex->orders(500); // one packet lost -> RECOVERING
    deliver(*h, ex->inc, seen, ex->inc.packets.size(), seen + 100);
    CHECK(!b->live());
    CHECK_EQ(h->packet_gaps(), 1u);

    const std::size_t snaps = ex->snap.packets.size();
    ex->snapshot();
    deliver(*h, ex->snap, snaps, ex->snap.packets.size());
    CHECK(b->live());
    CHECK(levels(*b) == tp::test::engine_levels(ex->book, 1));
    CHECK_EQ(b->recoveries(), 2u);
    CHECK(counter.states >= 3); // live, recovering, live
}

TEST_CASE("market data feed: top of book reaches the quote board; stale venues drop out") {
    auto ex = std::make_unique<Exchange>();
    broker::QuoteBoard board({"A", "B"}, 3'000);
    broker::MarketDataFeed feed(board, {std::nullopt, std::nullopt}); // no sockets: packets handed in directly
    ex->orders(500);
    ex->snapshot();
    for (const auto& p : ex->snap.packets) feed.on_packet(0, p.data(), static_cast<int>(p.size()));

    const int s = board.symbol_index("INFY");
    CHECK_EQ(s, 0);
    broker::Quote q;
    CHECK(board.read(0, s, q));
    CHECK(q.live);
    CHECK_EQ(q.bid, ex->book.best_bid());
    CHECK_EQ(q.ask, ex->book.best_ask());
    CHECK_EQ(q.bid_qty, ex->book.depth_at(Side::Buy, ex->book.best_bid()));
    const std::int64_t now = now_ns();
    CHECK(board.venue_alive(0, now));
    CHECK(!board.venue_alive(1, now)); // venue B never sent anything
    CHECK_EQ(board.reference_price(s, now), (q.bid + q.ask) / 2);
    broker::Quote best;
    CHECK(board.best(s, now, best));
    CHECK(best.bid_venue == 0 && best.ask_venue == 0);
    CHECK(!board.venue_alive(0, now + 4'000'000'000)); // 4 s later without packets: stale
    CHECK(!board.best(s, now + 4'000'000'000, best));
}

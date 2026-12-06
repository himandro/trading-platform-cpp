#include "feed_books.hpp"
#include "test.hpp"
#include "tp/engine/order_book.hpp"
#include "tp/md/md_publisher.hpp"

#include <random>
#include <vector>

using namespace tp::md;
using namespace tp::engine;

namespace {
struct Capture : PacketSink {
    std::vector<std::vector<std::uint8_t>> packets;
    void send(const std::uint8_t* d, int len) override { packets.emplace_back(d, d + len); }
};

// Publishes market data for every engine event, as the exchange does (tick price 1:1).
struct Feed : MatchListener {
    MarketDataPublisher* pub = nullptr;
    std::uint64_t trade_id = 0;
    void on_level_changed(Side s, std::int64_t px, std::int64_t q, std::int32_t n) {
        pub->level_update(1, s == Side::Buy ? BookSide::Bid : BookSide::Ask, px, static_cast<std::uint64_t>(q), static_cast<std::uint32_t>(n), 0);
    }
    void on_trade(std::int64_t, std::int64_t, Side s, std::int64_t px, std::int64_t q, std::int64_t, std::int64_t) {
        pub->trade(1, px, static_cast<std::uint64_t>(q), s == Side::Buy ? AggressorSide::Buy : AggressorSide::Sell, ++trade_id, 0);
    }
};
} // namespace

TEST_CASE("md: wire layout matches the schema offsets") {
    std::uint8_t b[64]{};
    CHECK_EQ(write_level_update(b, 7, 9, 1'500'250'000, 100, 123, 3, BookSide::Ask), 8 + 41);
    CHECK_EQ(get<std::uint16_t>(b, 0), 41);    // blockLength
    CHECK_EQ(get<std::uint16_t>(b, 2), 2);     // templateId BookLevelUpdate
    CHECK_EQ(get<std::uint16_t>(b, 4), 2);     // schemaId
    CHECK_EQ(get<std::uint16_t>(b, 6), 1);     // version
    CHECK_EQ(get<std::uint32_t>(b, 8 + 0), 7u);
    CHECK_EQ(get<std::uint64_t>(b, 8 + 4), 9u);
    CHECK_EQ(get<std::int64_t>(b, 8 + 12), 1'500'250'000);
    CHECK_EQ(get<std::uint32_t>(b, 8 + 36), 3u);
    CHECK_EQ(int(b[8 + 40]), 2);               // ASK
    CHECK_EQ(SNAPSHOT_LEVELS_PER_PACKET, 67);
}

TEST_CASE("md: one packet per flush, split when full, rptSeq +1 per instrument") {
    Capture inc, snap;
    MarketDataPublisher pub(inc, snap, 1000);
    pub.level_update(1, BookSide::Bid, 100, 5, 1, 0);
    pub.trade(1, 100, 5, AggressorSide::Sell, 1, 0);
    pub.flush();
    pub.flush(); // nothing pending: no packet
    CHECK_EQ(inc.packets.size(), 1u);
    CHECK_EQ(get<std::uint16_t>(inc.packets[0].data(), 16), 2);   // messageCount
    for (int i = 0; i < 100; ++i) pub.level_update(2, BookSide::Ask, 200 + i, 1, 1, 0); // 100 x 49 bytes > 1472
    pub.flush();
    CHECK_EQ(inc.packets.size(), 1u + 4u);                         // 29 + 29 + 29 + 13 messages
    CHECK_EQ(pub.rpt_seq(1), 2u);
    CHECK_EQ(pub.rpt_seq(2), 100u);
    for (const auto& p : inc.packets) CHECK(p.size() <= static_cast<std::size_t>(MAX_PACKET));
}

// The core guarantee: a receiver applying the feed ends up with exactly the engine's book, both from the incremental
// channel and from a (chunked) snapshot.
TEST_CASE("md: book rebuilt from the feed equals the engine book") {
    Capture inc, snap;
    MarketDataPublisher pub(inc, snap, 1000);
    Feed feed;
    feed.pub = &pub;
    OrderBook<Feed> book(1, 1000, 4096, feed);
    std::mt19937_64 r(42);
    std::int64_t id = 1;
    for (int step = 0; step < 50'000; ++step) {
        const auto op = r() % 10;
        const Side s = r() % 2 ? Side::Buy : Side::Sell;
        const std::int64_t px = 300 + static_cast<std::int64_t>(r() % 300), q = 1 + static_cast<std::int64_t>(r() % 50);
        if (op < 5) book.submit(id++, s, OrderType::Limit, px, q);
        else if (op < 8) book.cancel(1 + static_cast<std::int64_t>(r() % static_cast<std::uint64_t>(id)));
        else if (op < 9) book.modify(1 + static_cast<std::int64_t>(r() % static_cast<std::uint64_t>(id)), px, q);
        else book.submit(id++, s, OrderType::IOC, px, q * 4);
        pub.flush();
    }
    pub.instrument_definition(1, "TEST", 1, 1, 1000);
    const int chunks = pub.snapshot(1, book, 1, Side::Buy, Side::Sell);
    CHECK(chunks >= 2);

    tp::test::FeedBooks rebuilt;
    for (const auto& p : inc.packets) CHECK(read_packet(p.data(), static_cast<int>(p.size()), rebuilt));
    for (const auto& p : snap.packets) CHECK(read_packet(p.data(), static_cast<int>(p.size()), rebuilt));
    const auto engine = tp::test::engine_levels(book, 1);
    CHECK(!engine.empty());
    CHECK(rebuilt.incremental[1] == engine);
    CHECK(rebuilt.snapshot[1] == engine);
    CHECK_EQ(rebuilt.gaps, 0);
    CHECK_EQ(rebuilt.symbols[1], std::string("TEST"));
}

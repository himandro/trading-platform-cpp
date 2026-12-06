#include "book_log.hpp"
#include "test.hpp"

using namespace tp::engine;
using tp::test::BookLog;
using Events = std::vector<std::string>;

namespace {
struct Fixture {
    BookLog log;
    OrderBook<BookLog> book{1, 1000, 64, log};
};
} // namespace

TEST_CASE("book: resting orders set best prices") {
    Fixture f;
    f.book.submit(1, Side::Buy, OrderType::Limit, 100, 10);
    f.book.submit(2, Side::Buy, OrderType::Limit, 101, 5);
    f.book.submit(3, Side::Sell, OrderType::Limit, 105, 7);
    CHECK_EQ(f.book.best_bid(), 101);
    CHECK_EQ(f.book.best_ask(), 105);
    CHECK_EQ(f.book.depth_at(Side::Buy, 100), 10);
    CHECK_EQ(f.book.resting_orders(), 3u);
    CHECK(f.log.take() == (Events{"A1", "A2", "A3"}));
}

TEST_CASE("book: price-time priority, trades at the maker's price") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.book.submit(2, Side::Sell, OrderType::Limit, 100, 5);  // same price, later: second in queue
    f.book.submit(3, Side::Sell, OrderType::Limit, 99, 3);   // better price
    f.log.take();
    f.book.submit(4, Side::Buy, OrderType::Limit, 101, 10);  // crosses everything up to 101
    CHECK(f.log.take() == (Events{"A4", "T4x3:BUY:99x3:7/0", "T4x1:BUY:100x5:2/0", "T4x2:BUY:100x2:0/3"}));
    CHECK_EQ(f.book.remaining_qty(2), 3);
    CHECK_EQ(f.book.best_ask(), 100);
    CHECK_EQ(f.book.best_bid(), NO_PRICE);  // taker fully filled, nothing rests
}

TEST_CASE("book: market and IOC remainders are cancelled") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.log.take();
    f.book.submit(2, Side::Buy, OrderType::Market, 0, 8);
    CHECK(f.log.take() == (Events{"A2", "T2x1:BUY:100x5:3/0", "C2:3:UNFILLED"}));
    f.book.submit(3, Side::Sell, OrderType::Limit, 100, 5);
    f.book.submit(4, Side::Buy, OrderType::IOC, 99, 5);      // doesn't cross
    CHECK(f.log.take() == (Events{"A3", "A4", "C4:5:UNFILLED"}));
    CHECK_EQ(f.book.best_bid(), NO_PRICE);
}

TEST_CASE("book: FOK fills completely or not at all") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.book.submit(2, Side::Sell, OrderType::Limit, 101, 5);
    f.log.take();
    f.book.submit(3, Side::Buy, OrderType::FOK, 100, 6);     // only 5 at <= 100
    CHECK(f.log.take() == (Events{"R3:FOK_NOT_FILLABLE"}));
    CHECK_EQ(f.book.depth_at(Side::Sell, 100), 5);
    f.book.submit(4, Side::Buy, OrderType::FOK, 101, 10);
    CHECK(f.log.take() == (Events{"A4", "T4x1:BUY:100x5:5/0", "T4x2:BUY:101x5:0/0"}));
}

TEST_CASE("book: post-only and invalid orders are rejected") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.log.take();
    f.book.submit(2, Side::Buy, OrderType::PostOnly, 100, 1);
    f.book.submit(3, Side::Buy, OrderType::PostOnly, 99, 1);  // doesn't cross: rests
    f.book.submit(0, Side::Buy, OrderType::Limit, 50, 1);
    f.book.submit(3, Side::Buy, OrderType::Limit, 50, 1);
    f.book.submit(5, Side::Buy, OrderType::Limit, 50, 0);
    f.book.submit(6, Side::Buy, OrderType::Limit, 1001, 1);
    CHECK(f.log.take() == (Events{"R2:POST_ONLY_WOULD_CROSS", "A3", "R0:INVALID_ORDER_ID", "R3:DUPLICATE_ORDER_ID",
                                  "R5:INVALID_QUANTITY", "R6:INVALID_PRICE"}));
}

TEST_CASE("book: cancel") {
    Fixture f;
    f.book.submit(1, Side::Buy, OrderType::Limit, 100, 5);
    f.book.submit(2, Side::Buy, OrderType::Limit, 99, 5);
    f.log.take();
    CHECK(f.book.cancel(1));
    CHECK(!f.book.cancel(1));
    CHECK(!f.book.cancel(42));
    CHECK(f.log.take() == (Events{"C1:5:USER"}));
    CHECK_EQ(f.book.best_bid(), 99);
}

TEST_CASE("book: modify keeps priority only when reducing at the same price") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.book.submit(2, Side::Sell, OrderType::Limit, 100, 5);
    CHECK(f.book.modify(1, 100, 3));                          // reduce: stays first
    f.book.submit(3, Side::Buy, OrderType::IOC, 100, 3);
    CHECK_EQ(f.book.remaining_qty(1), 0);                     // order 1 filled first
    CHECK(f.book.modify(2, 101, 5));                          // price change: re-queued at 101
    CHECK_EQ(f.book.best_ask(), 101);
    f.book.submit(4, Side::Buy, OrderType::Limit, 99, 4);
    f.log.take();
    CHECK(f.book.modify(4, 101, 4));                          // now crosses order 2
    CHECK(f.log.take() == (Events{"M4:101x4", "T4x2:BUY:101x4:0/1"}));
    CHECK(!f.book.modify(99, 100, 1));
    CHECK(!f.book.modify(2, 100, 0));
}

TEST_CASE("book: level events in exact order") {
    Fixture f;
    f.book.submit(1, Side::Sell, OrderType::Limit, 100, 5);
    f.book.submit(2, Side::Sell, OrderType::Limit, 101, 5);
    CHECK(f.log.take_levels() == (Events{"LSELL:100=5/1", "LSELL:101=5/1"}));
    f.book.submit(3, Side::Buy, OrderType::Limit, 101, 8);   // sweeps 100, takes 3 at 101
    CHECK(f.log.take_levels() == (Events{"LSELL:100=0/0", "LSELL:101=2/1"}));
    f.book.submit(4, Side::Buy, OrderType::Limit, 101, 4);   // takes the last 2, rests 2 at 101
    CHECK(f.log.take_levels() == (Events{"LSELL:101=0/0", "LBUY:101=2/1"}));
    f.book.cancel(4);
    CHECK(f.log.take_levels() == (Events{"LBUY:101=0/0"}));
}

TEST_CASE("book: for_each_level walks best-first") {
    Fixture f;
    f.book.submit(1, Side::Buy, OrderType::Limit, 90, 1);
    f.book.submit(2, Side::Buy, OrderType::Limit, 95, 2);
    f.book.submit(3, Side::Buy, OrderType::Limit, 95, 3);
    f.book.submit(4, Side::Sell, OrderType::Limit, 120, 4);
    f.book.submit(5, Side::Sell, OrderType::Limit, 110, 5);
    std::vector<std::string> bids, asks;
    f.book.for_each_level(Side::Buy, [&](auto px, auto q, auto n) { bids.push_back(std::to_string(px) + "=" + std::to_string(q) + "/" + std::to_string(n)); });
    f.book.for_each_level(Side::Sell, [&](auto px, auto q, auto n) { asks.push_back(std::to_string(px) + "=" + std::to_string(q) + "/" + std::to_string(n)); });
    CHECK(bids == (Events{"95=5/2", "90=1/1"}));
    CHECK(asks == (Events{"110=5/1", "120=4/1"}));
}

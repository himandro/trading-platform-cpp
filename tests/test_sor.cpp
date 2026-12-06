#include "test.hpp"
#include "tp/broker/sor.hpp"

#include <memory>
#include <string>
#include <vector>

using namespace tp;
using namespace tp::broker;

namespace {

constexpr std::int64_t PX = 1'000'000; // 1.00 in price mantissa units

// Two venue rings, a quote board and an SOR; parent events are captured.
struct Fixture {
    std::unique_ptr<ToGateway> a = std::make_unique<ToGateway>(), b = std::make_unique<ToGateway>();
    QuoteBoard board{{"A", "B"}, 3'000};
    Sor sor{{a.get(), b.get()}, &board};
    std::vector<GatewayEvent> parent_events;
    std::int64_t next_parent = 1;

    void quote(int venue, std::int64_t bid, std::int64_t bid_qty, std::int64_t ask, std::int64_t ask_qty) {
        const int s = board.register_symbol("INFY");
        Quote q;
        q.bid = bid * PX;
        q.bid_qty = bid_qty;
        q.ask = ask * PX;
        q.ask_qty = ask_qty;
        q.live = true;
        board.update(venue, s, q);
        board.touch_venue(venue, now_ns());
    }

    std::int64_t order(std::uint8_t side, std::int64_t price, std::int64_t qty, std::uint8_t tif = sbe::TIF_DAY,
                       std::uint8_t type = sbe::TYPE_LIMIT) {
        ChildOrder p;
        p.cl_ord_id = next_parent++;
        p.side = side;
        p.ord_type = type;
        p.tif = tif;
        p.price = type == sbe::TYPE_LIMIT ? price * PX : sbe::PRICE_NULL;
        p.qty = qty;
        copy_chars(p.symbol, "INFY");
        copy_chars(p.account, "ACC1");
        sor.new_order(p);
        return p.cl_ord_id;
    }

    // child orders sent to a venue since the last call
    static std::vector<ChildOrder> sent(ToGateway& r) {
        std::vector<ChildOrder> out;
        ChildOrder c;
        while (r.try_pop(c)) out.push_back(c);
        return out;
    }

    void report(std::int64_t child, char exec, char status, std::int64_t last_qty = 0, std::int64_t last_px = 0) {
        GatewayEvent e;
        e.cl_ord_id = child;
        e.exec_type = exec;
        e.ord_status = status;
        e.last_qty = last_qty;
        e.last_px = last_px * PX;
        e.gw_in_ns = 42; // stamps ride on reports; the parent keeps the first ones
        sor.on_gateway_event(e, [&](const GatewayEvent& p) { parent_events.push_back(p); });
    }

    void not_sent(std::int64_t child) {
        GatewayEvent e;
        e.kind = GatewayEvent::NotSent;
        e.cl_ord_id = child;
        sor.on_gateway_event(e, [&](const GatewayEvent& p) { parent_events.push_back(p); });
    }

    // "execType:status:cum:leaves" of each parent event since the last call
    std::vector<std::string> events() {
        std::vector<std::string> out;
        for (const auto& e : parent_events) {
            out.push_back(e.kind == GatewayEvent::NotSent ? "NOT_SENT"
                          : std::string(1, e.exec_type) + ":" + std::string(1, e.ord_status) + ":" + std::to_string(e.cum_qty) + ":" +
                                std::to_string(e.leaves_qty));
        }
        parent_events.clear();
        return out;
    }
};

using Strings = std::vector<std::string>;

} // namespace

TEST_CASE("sor: without quotes every order goes to the first venue unchanged") {
    Fixture f;
    f.order(sbe::SIDE_BUY, 100, 500);
    const auto a = Fixture::sent(*f.a);
    CHECK_EQ(a.size(), 1u);
    CHECK_EQ(a[0].qty, 500);
    CHECK(Fixture::sent(*f.b).empty());
}

TEST_CASE("sor: a marketable order takes the best price first, then the next venue, rest at the best venue") {
    Fixture f;
    f.quote(0, 99, 100, 100, 100);  // A: 99 / 100 x 100
    f.quote(1, 98, 100, 101, 100);  // B: 98 / 101 x 100
    f.order(sbe::SIDE_BUY, 101, 150); // A 100 @ 100, B 50 @ 101
    auto a = Fixture::sent(*f.a), b = Fixture::sent(*f.b);
    CHECK(a.size() == 1 && b.size() == 1);
    CHECK(a[0].qty == 100 && b[0].qty == 50);
    CHECK(a[0].price == 101 * PX && b[0].price == 101 * PX); // children keep the parent's limit
    CHECK(a[0].cl_ord_id != b[0].cl_ord_id);

    f.order(sbe::SIDE_BUY, 101, 300); // takes all shown (100 + 100), the remaining 100 rests at the best venue (A)
    a = Fixture::sent(*f.a);
    b = Fixture::sent(*f.b);
    CHECK(a.size() == 1 && b.size() == 1);
    CHECK(a[0].qty == 200 && b[0].qty == 100);
    CHECK_EQ(f.sor.split_orders(), 2);

    f.order(sbe::SIDE_BUY, 101, 150, sbe::TIF_FOK); // FOK: never split, whole order to the best venue
    CHECK_EQ(Fixture::sent(*f.a).size(), 1u);
    CHECK(Fixture::sent(*f.b).empty());

    f.order(sbe::SIDE_SELL, 98, 50); // a sell takes the best bid: A (99)
    CHECK_EQ(Fixture::sent(*f.a).size(), 1u);
}

TEST_CASE("sor: a passive order joins the venue with the best price on its side; stale venues are ignored") {
    Fixture f;
    f.quote(0, 97, 100, 100, 100);
    f.quote(1, 98, 100, 101, 100);
    f.order(sbe::SIDE_BUY, 96, 10); // not marketable: join the best bid (B, 98)
    CHECK(Fixture::sent(*f.a).empty());
    CHECK_EQ(Fixture::sent(*f.b).size(), 1u);
    f.order(sbe::SIDE_SELL, 102, 10); // join the best ask (A, 100)
    CHECK_EQ(Fixture::sent(*f.a).size(), 1u);

    f.board.touch_venue(1, now_ns() - 10'000'000'000); // B's feed went silent 10 s ago
    f.order(sbe::SIDE_BUY, 101, 150); // only A counts: 100 there, the rest also there
    const auto a = Fixture::sent(*f.a);
    CHECK(a.size() == 1 && a[0].qty == 150);
    CHECK(Fixture::sent(*f.b).empty());
}

TEST_CASE("sor: child fills become one parent order: ack once, cumulative fills, average price") {
    Fixture f;
    f.quote(0, 99, 100, 100, 100);
    f.quote(1, 98, 100, 101, 100);
    f.order(sbe::SIDE_BUY, 101, 150);
    const auto a = Fixture::sent(*f.a)[0], b = Fixture::sent(*f.b)[0];
    f.report(a.cl_ord_id, '0', '0');
    f.report(b.cl_ord_id, '0', '0'); // second child ack: nothing for the parent
    f.report(a.cl_ord_id, 'F', '2', 100, 100);
    f.report(b.cl_ord_id, 'F', '2', 50, 101);
    CHECK((f.events() == Strings{"0:0:0:150", "F:1:100:50", "F:2:150:0"}));
    CHECK_EQ(f.parent_events.size(), 0u);
    f.report(a.cl_ord_id, 'F', '2', 1, 100); // late duplicate: the parent is finished and forgotten
    CHECK(f.events().empty());
    CHECK_EQ(f.sor.open_parents(), 0u);
    CHECK_EQ(f.sor.venue_stats(0).filled_qty, 100);
    CHECK_EQ(f.sor.venue_stats(1).filled_qty, 50);
}

TEST_CASE("sor: average price across venues, cancel of every open child, final state cancelled") {
    Fixture f;
    f.quote(0, 99, 100, 100, 100);
    f.quote(1, 98, 100, 101, 100);
    const auto parent = f.order(sbe::SIDE_BUY, 101, 150);
    const auto a = Fixture::sent(*f.a)[0], b = Fixture::sent(*f.b)[0];
    f.report(a.cl_ord_id, 'F', '2', 100, 100);
    CHECK(f.parent_events.size() == 1 && f.parent_events[0].avg_px == 100 * PX && f.parent_events[0].gw_in_ns == 42);
    f.events();
    f.sor.cancel(parent);
    CHECK(Fixture::sent(*f.a).empty()); // A's child is filled: nothing to cancel
    const auto cancels = Fixture::sent(*f.b);
    CHECK(cancels.size() == 1 && cancels[0].kind == ChildOrder::Cancel && cancels[0].orig_cl_ord_id == b.cl_ord_id);
    f.report(cancels[0].cl_ord_id, '4', '4'); // the cancel's report carries the cancel's ClOrdID
    CHECK((f.events() == Strings{"4:4:100:0"}));
}

TEST_CASE("sor: when no venue could take the order the parent is not sent; a partial failure cancels") {
    Fixture f;
    f.order(sbe::SIDE_BUY, 100, 10); // no quotes: one child at A
    f.not_sent(Fixture::sent(*f.a)[0].cl_ord_id);
    CHECK((f.events() == Strings{"NOT_SENT"}));

    f.quote(0, 99, 100, 100, 100);
    f.quote(1, 98, 100, 101, 100);
    f.order(sbe::SIDE_BUY, 101, 150);
    const auto a = Fixture::sent(*f.a)[0], b = Fixture::sent(*f.b)[0];
    f.report(a.cl_ord_id, '0', '0');
    f.not_sent(b.cl_ord_id); // B was down
    f.report(a.cl_ord_id, 'F', '2', 100, 100);
    CHECK((f.events() == Strings{"0:0:0:150", "F:1:100:50", "4:4:100:0"}));
}

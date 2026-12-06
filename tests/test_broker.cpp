#include "test.hpp"
#include "tp/broker/broker.hpp"
#include "tp/exchange/exchange.hpp"

#include <algorithm>
#include <chrono>
#include <memory>
#include <string>
#include <vector>

using namespace tp;
using namespace tp::broker;

namespace {

// Encodes a NewOrderRequest exactly as the Java REST gateway does (SBE schema 1, version 3).
std::vector<std::uint8_t> new_order(std::uint64_t request_id, std::string_view client_id, std::string_view symbol,
                                    std::uint8_t side, std::int64_t price, std::uint64_t qty,
                                    std::uint8_t type = sbe::TYPE_LIMIT, std::uint8_t tif = sbe::TIF_DAY) {
    std::vector<std::uint8_t> m(sbe::HEADER + sbe::BLOCK_NEW_ORDER, 0);
    sbe::put_header(m.data(), sbe::BLOCK_NEW_ORDER, sbe::NewOrderRequest);
    std::uint8_t* b = m.data() + sbe::HEADER;
    sbe::put(b, 0, request_id);
    sbe::put<std::int64_t>(b, 8, now_ns()); // originNanos
    sbe::put(b, 16, price);
    sbe::put(b, 24, qty);
    std::memcpy(b + 32, client_id.data(), client_id.size());
    std::memcpy(b + 56, "ACC1", 4);
    std::memcpy(b + 68, symbol.data(), symbol.size());
    b[80] = side;
    b[81] = type;
    b[82] = tif;
    sbe::put<std::int64_t>(b, 83, now_ns()); // restOutNanos
    return m;
}

std::vector<std::uint8_t> cancel(std::uint64_t request_id, std::uint64_t order_id) {
    std::vector<std::uint8_t> m(sbe::HEADER + sbe::BLOCK_CANCEL, 0);
    sbe::put_header(m.data(), sbe::BLOCK_CANCEL, sbe::CancelOrderRequest);
    sbe::put(m.data() + sbe::HEADER, 0, request_id);
    sbe::put(m.data() + sbe::HEADER, 8, order_id);
    return m;
}

// A decoded reply, as text: "ACC:req:order[:dup]", "REJ:req:reason", "UPD:order:execType:status:cum:leaves"
std::string describe(const std::uint8_t* m) {
    const auto templ = sbe::get<std::uint16_t>(m, 2);
    const std::uint8_t* b = m + sbe::HEADER;
    if (templ == sbe::RequestAccepted)
        return "ACC:" + std::to_string(sbe::get<std::uint64_t>(b, 0)) + ":" + std::to_string(sbe::get<std::uint64_t>(b, 8)) + (b[16] ? ":dup" : "");
    if (templ == sbe::RequestRejected) return "REJ:" + std::to_string(sbe::get<std::uint64_t>(b, 0)) + ":" + std::to_string(int(b[8]));
    if (templ == sbe::OrderUpdate)
        return "UPD:" + std::to_string(sbe::get<std::uint64_t>(b, 0)) + ":" + std::string(1, char(b[81])) + ":" + std::string(1, char(b[80])) + ":" +
               std::to_string(sbe::get<std::uint64_t>(b, 24)) + ":" + std::to_string(sbe::get<std::uint64_t>(b, 32));
    return "?";
}

// Captures replies in memory (stands in for the order-entry connection).
struct Capture {
    std::vector<std::vector<std::uint8_t>> msgs;
    bool send(const std::uint8_t* m, int len) {
        msgs.emplace_back(m, m + len);
        return true;
    }
    std::vector<std::string> take() {
        std::vector<std::string> out;
        for (auto& m : msgs) out.push_back(describe(m.data()));
        msgs.clear();
        return out;
    }
};

using Strings = std::vector<std::string>;

} // namespace

TEST_CASE("oms: accepts and routes, de-duplicates retries, validates, applies risk limits") {
    auto to_gw = std::make_unique<ToGateway>();
    Sor sor({to_gw.get()}, nullptr);
    Capture reply;
    Oms<Capture> oms(RiskLimits{.max_order_qty = 1'000, .max_order_notional = 1'000'000, .max_orders_per_second = 2}, sor, reply);
    const auto send = [&](const std::vector<std::uint8_t>& m) {
        oms.on_new_order(sbe::read_new_order(m.data() + sbe::HEADER, sbe::BLOCK_NEW_ORDER));
    };
    send(new_order(7, "c1", "INFY", sbe::SIDE_BUY, 1'500'250'000, 100));
    CHECK((reply.take() == Strings{"ACC:7:1"}));
    ChildOrder c;
    CHECK(to_gw->try_pop(c));
    CHECK_EQ(c.cl_ord_id, 1);
    CHECK_EQ(c.price, 1'500'250'000);
    CHECK(view(c.symbol) == "INFY");
    CHECK(c.sor_in_ns > 0 && c.sor_out_ns >= c.sor_in_ns);

    send(new_order(8, "c1", "INFY", sbe::SIDE_BUY, 1'500'250'000, 100)); // retry: same order, not routed again
    CHECK((reply.take() == Strings{"ACC:8:1:dup"}));
    CHECK(!to_gw->try_pop(c));

    send(new_order(9, "c2", "INFY", 3, 1'000'000, 1));                    // bad side
    send(new_order(10, "c3", "INFY", sbe::SIDE_BUY, 1'000'000, 5'000));   // qty > 1,000
    send(new_order(11, "c4", "INFY", sbe::SIDE_BUY, 2'000'000'000, 999)); // 2000.00 * 999 > 1,000,000 notional
    send(new_order(12, "c5", "INFY", sbe::SIDE_BUY, 1'000'000, 1));       // 2nd order this second: allowed
    send(new_order(13, "c6", "INFY", sbe::SIDE_BUY, 1'000'000, 1));       // 3rd: over 2/s
    CHECK((reply.take() == Strings{"REJ:9:1", "REJ:10:2", "REJ:11:2", "ACC:12:2", "REJ:13:7"}));

    oms.on_cancel(14, 999);                                               // unknown order
    CHECK((reply.take() == Strings{"REJ:14:4"}));
}

TEST_CASE("oms: execution reports become order updates with all latency stamps") {
    auto to_gw = std::make_unique<ToGateway>();
    Sor sor({to_gw.get()}, nullptr);
    Capture reply;
    Oms<Capture> oms(RiskLimits{}, sor, reply);
    const auto m = new_order(1, "x", "TCS", sbe::SIDE_SELL, 3'500'000'000, 10);
    oms.on_new_order(sbe::read_new_order(m.data() + sbe::HEADER, sbe::BLOCK_NEW_ORDER));
    reply.take();
    GatewayEvent e;
    e.cl_ord_id = 1;
    e.exec_type = '0';
    e.ord_status = '0';
    e.leaves_qty = 10;
    e.avg_px = 0;
    e.recv_ns = 100;
    e.publish_ns = 200;
    e.exchange_ns = 15'000;
    e.sor_in_ns = 1; e.sor_out_ns = 2; e.gw_in_ns = 3; e.gw_out_ns = 4;
    oms.on_gateway_event(e);
    CHECK_EQ(reply.msgs.size(), 1u);
    const std::uint8_t* b = reply.msgs[0].data() + sbe::HEADER;
    CHECK_EQ(sbe::get<std::int64_t>(b, 114), 3);       // gatewayInNanos
    CHECK_EQ(sbe::get<std::int64_t>(b, 138), 15'000);  // exchangeProcessingNanos
    CHECK(sbe::get<std::int64_t>(b, 48) > 0);          // originNanos from the REST gateway
    CHECK(sbe::get<std::int64_t>(b, 72) >= sbe::get<std::int64_t>(b, 146)); // omsUpdate >= omsUpdateIn
    CHECK((reply.take() == Strings{"UPD:1:0:0:0:10"}));
}

namespace {

// A client of the order-entry port, as the Java bridge is.
struct EntryClient {
    net::TcpConnection conn;
    std::vector<std::uint8_t> buf;
    std::vector<std::vector<std::uint8_t>> replies;
    explicit EntryClient(std::uint16_t port) : conn(net::TcpConnection::connect("127.0.0.1", port)) {}
    void send(const std::vector<std::uint8_t>& m) {
        const auto len = static_cast<std::uint32_t>(m.size());
        std::vector<char> frame(4 + m.size());
        std::memcpy(frame.data(), &len, 4);
        std::memcpy(frame.data() + 4, m.data(), m.size());
        conn.write_all(frame.data(), static_cast<int>(frame.size()));
    }
    void poll() {
        char tmp[4096];
        const int n = conn.read(tmp, sizeof tmp);
        if (n > 0) buf.insert(buf.end(), tmp, tmp + n);
        while (buf.size() >= 4) {
            std::uint32_t len;
            std::memcpy(&len, buf.data(), 4);
            if (buf.size() < 4 + len) break;
            replies.emplace_back(buf.begin() + 4, buf.begin() + 4 + len);
            buf.erase(buf.begin(), buf.begin() + 4 + len);
        }
    }
    Strings texts() const {
        Strings out;
        for (const auto& r : replies) out.push_back(describe(r.data()));
        return out;
    }
};

} // namespace

// Order entry over TCP -> C++ broker (OMS, SOR, FIX gateway) -> C++ exchange, and back. One thread drives all of it.
TEST_CASE("broker end to end: order entry -> broker -> C++ exchange -> back") {
    exchange::ExchangeConfig xc;
    xc.fix_port = 0;
    xc.market_data = std::nullopt;
    auto ex = std::make_unique<exchange::Exchange>(xc);
    BrokerConfig bc;
    bc.order_entry_port = 0;
    bc.market_data = false;
    bc.venues[0].gateway.port = ex->fix_port();
    auto broker = std::make_unique<Broker>(bc);
    EntryClient client(broker->order_entry_port());

    const auto run_until = [&](auto cond) {
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < end) {
            ex->do_work();
            broker->gateway_work();
            broker->core_work();
            client.poll();
            if (cond()) return true;
        }
        return false;
    };
    CHECK(run_until([&] { return broker->exchange_connected() && broker->client_connected(); }));

    client.send(new_order(1, "s1", "INFY", sbe::SIDE_SELL, 1'500'250'000, 100)); // rests
    CHECK(run_until([&] { return client.replies.size() >= 2; }));
    client.send(new_order(2, "b1", "INFY", sbe::SIDE_BUY, 1'500'500'000, 60));   // crosses: 60 @ 1500.25
    CHECK(run_until([&] { return client.replies.size() >= 6; }));
    client.send(cancel(3, 1));                                                    // cancel the remaining 40
    CHECK(run_until([&] { return client.replies.size() >= 8; }));
    CHECK((client.texts() == Strings{"ACC:1:1", "UPD:1:0:0:0:100",
                                     "ACC:2:2", "UPD:2:0:0:0:60", "UPD:1:F:1:60:40", "UPD:2:F:2:60:0",
                                     "ACC:3:1", "UPD:1:4:4:60:0"}));

    // the first update of order 1 carries every stamp the REST gateway needs, in time order
    const std::uint8_t* u = client.replies[1].data() + sbe::HEADER;
    const auto at = [&](int off) { return sbe::get<std::int64_t>(u, off); };
    const std::int64_t origin = at(48), rest_out = at(82), oms_in = at(56), oms_route = at(90), sor_in = at(98),
                       sor_out = at(106), gw_in = at(114), gw_out = at(122), gw_recv = at(64), gw_pub = at(130),
                       upd_in = at(146), upd = at(72), exch = at(138);
    CHECK(origin <= rest_out && rest_out <= oms_in && sor_in <= sor_out && sor_out <= gw_in && gw_in <= gw_out);
    CHECK(gw_out <= gw_recv && gw_recv <= gw_pub && gw_pub <= upd_in && upd_in <= upd && oms_in <= oms_route);
    CHECK(exch > 0 && exch < gw_recv - gw_out);         // the exchange's time fits inside the round trip
    // avg price of the fill: 1500.25
    CHECK_EQ(sbe::get<std::int64_t>(client.replies[4].data() + sbe::HEADER, 40), 1'500'250'000);
}

TEST_CASE("oms: price band and reference price from the quote board") {
    auto to_gw = std::make_unique<ToGateway>();
    QuoteBoard board({"A"}, 3'000);
    Sor sor({to_gw.get()}, &board);
    Capture reply;
    Oms<Capture> oms(RiskLimits{.price_band_bps = 1'000}, sor, reply, &board); // 10%
    const auto send = [&](const std::vector<std::uint8_t>& m) {
        oms.on_new_order(sbe::read_new_order(m.data() + sbe::HEADER, sbe::BLOCK_NEW_ORDER));
    };
    send(new_order(1, "a", "INFY", sbe::SIDE_BUY, 1'500'000'000, 10)); // no price for INFY yet
    CHECK((reply.take() == Strings{"REJ:1:6"}));                        // NO_REFERENCE_PRICE

    Quote q; // INFY 1499.00 / 1501.00 -> reference 1500.00, band 150.00
    q.bid = 1'499'000'000;
    q.bid_qty = 10;
    q.ask = 1'501'000'000;
    q.ask_qty = 10;
    q.live = true;
    board.update(0, board.register_symbol("INFY"), q);
    board.touch_venue(0, now_ns());
    send(new_order(2, "b", "INFY", sbe::SIDE_BUY, 1'640'000'000, 10)); // 1640 is within 1500 +- 150
    send(new_order(3, "c", "INFY", sbe::SIDE_BUY, 1'660'000'000, 10)); // 1660 is not
    send(new_order(4, "d", "INFY", sbe::SIDE_SELL, 1'340'000'000, 10)); // 1340 is not
    send(new_order(5, "e", "INFY", sbe::SIDE_SELL, 0, 10, sbe::TYPE_MARKET)); // market orders: no band, price exists
    CHECK((reply.take() == Strings{"ACC:2:1", "REJ:3:5", "REJ:4:5", "ACC:5:2"}));
    CHECK_EQ(oms.risk_rejects(), 3);

    board.touch_venue(0, now_ns() - 10'000'000'000); // the feed went silent: no reference price any more
    send(new_order(6, "f", "INFY", sbe::SIDE_BUY, 1'500'000'000, 10));
    CHECK((reply.take() == Strings{"REJ:6:6"}));
}

// Two C++ exchanges, one broker, smart routing: a buy takes the cheaper venue first, then the other one.
TEST_CASE("broker end to end: two venues, an order split by the SOR, fills aggregated") {
    exchange::ExchangeConfig xa, xb;
    xa.fix_port = xb.fix_port = 0;
    xa.market_data = xb.market_data = std::nullopt;
    xb.session.sender_comp_id = "EXCHB";
    auto ex_a = std::make_unique<exchange::Exchange>(xa);
    auto ex_b = std::make_unique<exchange::Exchange>(xb);
    BrokerConfig bc;
    bc.order_entry_port = 0;
    bc.venues = {venue_a(), venue_b()};
    bc.venues[0].gateway.port = ex_a->fix_port();
    bc.venues[1].gateway.port = ex_b->fix_port();
    bc.venues[0].feed = bc.venues[1].feed = std::nullopt; // quotes are set by the test
    auto broker = std::make_unique<Broker>(bc);
    EntryClient client(broker->order_entry_port());
    QuoteBoard& board = *broker->quotes();
    const int infy = board.register_symbol("INFY");
    const auto quote = [&](int venue, std::int64_t bid, std::int64_t ask, std::int64_t qty) {
        Quote q;
        q.bid = bid;
        q.ask = ask;
        q.bid_qty = q.ask_qty = qty;
        q.live = true;
        board.update(venue, infy, q);
        board.touch_venue(venue, now_ns());
    };
    const auto run_until = [&](auto cond) {
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < end) {
            ex_a->do_work();
            ex_b->do_work();
            broker->gateway_work();
            broker->core_work();
            client.poll();
            if (cond()) return true;
        }
        return false;
    };
    CHECK(run_until([&] { return broker->all_exchanges_connected() && broker->client_connected(); }));

    // seed: a passive sell rests on each venue (it joins the venue with the lowest ask)
    quote(0, 1'499'000'000, 1'499'500'000, 10);
    quote(1, 1'498'000'000, 1'501'000'000, 10);
    client.send(new_order(1, "s1", "INFY", sbe::SIDE_SELL, 1'500'000'000, 100)); // -> A
    CHECK(run_until([&] { return client.replies.size() >= 2; }));
    quote(1, 1'498'000'000, 1'499'000'000, 10);
    client.send(new_order(2, "s2", "INFY", sbe::SIDE_SELL, 1'500'100'000, 100)); // -> B
    CHECK(run_until([&] { return client.replies.size() >= 4; }));
    CHECK_EQ(broker->sor().venue_stats(0).child_orders, 1);
    CHECK_EQ(broker->sor().venue_stats(1).child_orders, 1);

    // the venues now show A 1500.00 x 100 and B 1500.10 x 100; buy 150 up to 1500.10: 100 on A, 50 on B
    quote(0, 1'499'000'000, 1'500'000'000, 100);
    quote(1, 1'498'000'000, 1'500'100'000, 100);
    client.send(new_order(3, "b1", "INFY", sbe::SIDE_BUY, 1'500'100'000, 150));
    CHECK(run_until([&] {
        for (const auto& t : client.texts()) if (t == "UPD:3:F:2:150:0") return true;
        return false;
    }));
    CHECK_EQ(broker->sor().split_orders(), 1);
    CHECK_EQ(broker->sor().venue_stats(0).filled_qty, 200); // both sides of the A trade went through this broker
    CHECK_EQ(broker->sor().venue_stats(1).filled_qty, 100);
    // order 3's final update: average price (1500.00 * 100 + 1500.10 * 50) / 150
    for (const auto& r : client.replies) {
        if (describe(r.data()) == "UPD:3:F:2:150:0") CHECK_EQ(sbe::get<std::int64_t>(r.data() + sbe::HEADER, 40), 1'500'033'333);
    }
    const auto texts = client.texts();
    CHECK(std::find(texts.begin(), texts.end(), "UPD:1:F:2:100:0") != texts.end()); // s1 filled on A
    CHECK(std::find(texts.begin(), texts.end(), "UPD:2:F:1:50:50") != texts.end()); // s2 half filled on B
}

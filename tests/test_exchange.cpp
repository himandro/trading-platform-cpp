// End to end: the C++ exchange over real TCP (FIX) and UDP (market data), driven from one thread so the test can
// inspect the books safely.

#include "feed_books.hpp"
#include "test.hpp"
#include "tp/exchange/exchange.hpp"

#include <chrono>
#include <memory>
#include <string>
#include <vector>

using namespace tp;
using namespace tp::exchange;

namespace {

// A FIX client (initiator) that records execution reports as "clOrdId:execType:ordStatus[:text]".
struct Client {
    using Session = fix::FixSession<net::TcpConnection, Client>;
    std::vector<std::string> reports;
    net::TcpConnection conn;
    std::unique_ptr<Session> session;

    explicit Client(std::uint16_t port) : conn(net::TcpConnection::connect("127.0.0.1", port)) {
        session = std::make_unique<Session>(fix::SessionConfig{"BROKER", "EXCHANGE", 30, true, true}, *this);
        session->start(&conn);
    }
    void on_logon(Session&) {}
    void on_disconnect(Session&, std::string_view) {}
    void on_app_message(Session&, const fix::FixReader& m) {
        std::string r = std::to_string(m.get_long(fix::tag::ClOrdID, 0)) + ":" + m.get_char(fix::tag::ExecType, '?') + ":" +
                        m.get_char(fix::tag::OrdStatus, '?');
        if (m.has(fix::tag::Text)) r += ":" + std::string(m.get(fix::tag::Text));
        reports.push_back(r);
    }
    void order(std::int64_t cl, std::string_view symbol, char side, std::int64_t qty, std::int64_t price_ticks) {
        session->begin('D')
            .field(fix::tag::ClOrdID, cl)
            .field(fix::tag::Symbol, symbol)
            .field_char(fix::tag::Side, side)
            .field(fix::tag::OrderQty, qty)
            .field_char(fix::tag::OrdType, '2')
            .decimal(fix::tag::Price, price_ticks, 2)
            .field_char(fix::tag::TimeInForce, '0');
        session->send();
    }
};

template <typename Cond>
bool run_until(Exchange& ex, Client& c, Cond cond, int timeout_ms = 5000) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < end) {
        ex.do_work();
        c.session->poll();
        if (cond()) return true;
    }
    return false;
}

} // namespace

TEST_CASE("exchange: FIX orders route to their symbol's book; unknown symbols rejected") {
    ExchangeConfig cfg;
    cfg.fix_port = 0;
    cfg.market_data = std::nullopt;
    auto ex = std::make_unique<Exchange>(cfg);
    Client c(ex->fix_port());
    CHECK(run_until(*ex, c, [&] { return c.session->active(); }));

    c.order(1, "INFY", '2', 10, 150'000); // sell INFY @ 1500.00
    c.order(2, "TCS", '1', 10, 150'000);  // buy TCS @ 1500.00: another book, must not trade
    c.order(3, "NOPE", '1', 1, 100);      // unknown symbol
    c.order(4, "INFY", '1', 4, 150'000);  // crosses order 1
    CHECK(run_until(*ex, c, [&] { return c.reports.size() >= 6; }));
    // the same reports as the Java simulator's test
    CHECK((c.reports == std::vector<std::string>{"1:0:0", "2:0:0", "3:8:8:unknown symbol NOPE", "4:0:0", "1:F:1", "4:F:2"}));
    CHECK_EQ(ex->book("INFY")->remaining_qty(1), 6);
}

TEST_CASE("exchange: books rebuilt from the UDP feed equal the exchange's books") {
    net::UdpReceiver inc_rx("127.0.0.1", 0), snap_rx("127.0.0.1", 0);
    ExchangeConfig cfg;
    cfg.fix_port = 0;
    MarketDataConfig md;
    md.incremental_host = md.snapshot_host = "127.0.0.1";
    md.incremental_port = inc_rx.port();
    md.snapshot_port = snap_rx.port();
    md.snapshot_interval_ms = 200;
    cfg.market_data = md;
    cfg.bot_actions_per_second = 3000;
    auto ex = std::make_unique<Exchange>(cfg);

    test::FeedBooks feed;
    char buf[2048];
    const auto drain = [&] {
        int n;
        while ((n = inc_rx.receive(buf, sizeof buf)) > 0) CHECK(md::read_packet(reinterpret_cast<std::uint8_t*>(buf), n, feed));
        while ((n = snap_rx.receive(buf, sizeof buf)) > 0) CHECK(md::read_packet(reinterpret_cast<std::uint8_t*>(buf), n, feed));
    };
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (std::chrono::steady_clock::now() < end) {
        ex->do_work();
        drain();
    }
    const auto settle = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
    while (std::chrono::steady_clock::now() < settle) drain(); // last packets in flight

    CHECK(ex->bot_actions() > 2000);
    CHECK_EQ(feed.gaps, 0);
    CHECK(feed.trades > 0 && feed.level_updates > 0);
    CHECK(feed.snapshots_complete >= 3);
    CHECK_EQ(feed.symbols[1], std::string("INFY"));
    CHECK_EQ(feed.symbols[3], std::string("RELIANCE"));
    for (const auto& spec : default_instruments()) {
        const auto engine = test::engine_levels(*ex->book(spec.symbol), TICK_TO_PRICE);
        CHECK(!engine.empty());
        CHECK(feed.incremental[spec.security_id] == engine);
    }
}

TEST_CASE("exchange: GET /stats serves the console's JSON (rates, resting orders, engine latency)") {
    ExchangeConfig cfg;
    cfg.fix_port = 0;
    cfg.market_data = std::nullopt;
    cfg.bot_actions_per_second = 2000;
    cfg.stats_port = std::uint16_t{0};
    auto ex = std::make_unique<Exchange>(cfg);
    CHECK(ex->stats_port() != 0);
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(2300); // > 2 report cycles
    while (std::chrono::steady_clock::now() < end) ex->do_work();

    auto conn = net::TcpConnection::connect("127.0.0.1", ex->stats_port());
    const std::string req = "GET /stats HTTP/1.1\r\nHost: localhost\r\n\r\n";
    CHECK(conn.write_all(req.data(), static_cast<int>(req.size())));
    std::string resp;
    char buf[4096];
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < deadline) {
        const int n = conn.read(buf, sizeof buf);
        if (n < 0) break; // the server closes after the response
        resp.append(buf, static_cast<std::size_t>(n));
    }
    CHECK(resp.rfind("HTTP/1.1 200 OK", 0) == 0);
    CHECK(resp.find("\"session\":\"DISCONNECTED\"") != std::string::npos);
    CHECK(resp.find("\"botRate\":2000") != std::string::npos);
    CHECK(resp.find("\"resting\":{\"INFY\":") != std::string::npos);
    CHECK(resp.find("\"restingTotal\":") != std::string::npos);
    CHECK(resp.find("\"engineLatencyMicros\":{\"lastSecond\":{\"count\":0}") != std::string::npos); // no FIX orders
    CHECK(resp.find("\"botActionsPerSec\":0,") == std::string::npos); // the bot was busy
}

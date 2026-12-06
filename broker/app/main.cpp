// Starts the C++ broker. Orders come from the Java REST gateway (RemoteBrokerApp) over TCP.
//   --order-entry-port 9100
//   --two-venues                trade on exchange A (FIX 9876) and exchange B (FIX 9886, CompID EXCHB), both feeds
//   --venue A|B                 one venue only (default A)
//   --exchange-host 127.0.0.1  --exchange-port 9876  --sender BROKER  --target EXCHANGE   (single venue)
//   --no-md                     ignore market data: no price bands, no smart routing
//   --price-band-bps 1000       max distance of a limit price from the reference price (0 = off)
//   --allow-no-reference        accept limit orders when no venue has a live price
//   --max-qty 1000000  --max-notional 100000000  --max-orders-per-sec 1000 (0 = off)
//   --idle spin|yield|backoff
//   --pin-core N  --pin-gateway N  --pin-md N     pin the three threads to logical CPUs

#include "tp/broker/broker.hpp"
#include "tp/idle.hpp"

#include <atomic>
#include <csignal>
#include <cstdio>
#include <memory>
#include <string>

namespace {
std::atomic<bool> g_running{true};
void on_signal(int) { g_running = false; }
} // namespace

int main(int argc, char** argv) {
    using namespace tp::broker;
    BrokerConfig cfg;
    std::string idle = "spin";
    int pin_core = -1, pin_gateway = -1, pin_md = -1;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string a = argv[i];
            const auto next = [&]() -> std::string {
                if (i + 1 >= argc) throw std::invalid_argument("missing value for " + a);
                return argv[++i];
            };
            auto& gw = cfg.venues.front().gateway;
            if (a == "--order-entry-port") cfg.order_entry_port = static_cast<std::uint16_t>(std::stoi(next()));
            else if (a == "--two-venues") cfg.venues = {venue_a(), venue_b()};
            else if (a == "--venue") {
                const std::string v = next();
                if (v == "A") cfg.venues = {venue_a()};
                else if (v == "B") cfg.venues = {venue_b()};
                else throw std::invalid_argument("--venue A|B");
            }
            else if (a == "--exchange-host") gw.host = next();
            else if (a == "--exchange-port") gw.port = static_cast<std::uint16_t>(std::stoi(next()));
            else if (a == "--sender") gw.sender_comp_id = next();
            else if (a == "--target") gw.target_comp_id = next();
            else if (a == "--no-md") cfg.market_data = false;
            else if (a == "--price-band-bps") cfg.risk.price_band_bps = std::stoi(next());
            else if (a == "--allow-no-reference") cfg.risk.require_reference_price = false;
            else if (a == "--idle") idle = next();
            else if (a == "--max-qty") cfg.risk.max_order_qty = std::stoll(next());
            else if (a == "--max-notional") cfg.risk.max_order_notional = std::stoll(next());
            else if (a == "--max-orders-per-sec") cfg.risk.max_orders_per_second = std::stoi(next());
            else if (a == "--pin-core") pin_core = std::stoi(next());
            else if (a == "--pin-gateway") pin_gateway = std::stoi(next());
            else if (a == "--pin-md") pin_md = std::stoi(next());
            else throw std::invalid_argument("unknown option " + a);
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "%s\n", e.what());
        return 2;
    }

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    auto broker = std::make_unique<Broker>(cfg);
    std::printf("[broker] C++ broker (idle=%s)\n"
                "  order entry  127.0.0.1:%u  (start the Java REST gateway with RemoteBrokerApp)\n",
                idle.c_str(), broker->order_entry_port());
    for (const auto& v : cfg.venues) {
        std::printf("  venue %s      FIX %s:%u (%s -> %s)", v.name.c_str(), v.gateway.host.c_str(), v.gateway.port,
                    v.gateway.sender_comp_id.c_str(), v.gateway.target_comp_id.c_str());
        if (cfg.market_data && v.feed) {
            std::printf(", feed %s:%u + snapshots %s:%u", v.feed->incremental_host.c_str(), v.feed->incremental_port,
                        v.feed->snapshot_host.c_str(), v.feed->snapshot_port);
        }
        std::printf("\n");
    }
    std::printf("  risk         max qty %lld, max notional %lld, %d orders/s per account (0 = unlimited)\n",
                static_cast<long long>(cfg.risk.max_order_qty), static_cast<long long>(cfg.risk.max_order_notional),
                cfg.risk.max_orders_per_second);
    if (cfg.market_data) {
        std::printf("  prices       band %d bps around the reference price%s; smart routing across %zu venue(s)\n",
                    cfg.risk.price_band_bps, cfg.risk.require_reference_price ? ", orders need a live price" : "",
                    cfg.venues.size());
    } else {
        std::printf("  prices       market data off: no price bands, every order goes to venue %s\n", cfg.venues.front().name.c_str());
    }
    std::fflush(stdout);

    if (idle == "spin") broker->run<tp::BusySpin>(g_running, pin_core, pin_gateway, pin_md);
    else if (idle == "yield") broker->run<tp::Yield>(g_running, pin_core, pin_gateway, pin_md);
    else if (idle == "backoff") broker->run<tp::Backoff>(g_running, pin_core, pin_gateway, pin_md);
    else {
        std::fprintf(stderr, "unknown idle strategy %s\n", idle.c_str());
        return 2;
    }
    const Sor& sor = broker->sor();
    std::printf("[broker] stopped: %lld orders (%lld split across venues), %lld risk rejects\n",
                static_cast<long long>(sor.parent_orders()), static_cast<long long>(sor.split_orders()),
                static_cast<long long>(broker->oms().risk_rejects()));
    for (int v = 0; v < broker->venue_count(); ++v) {
        const auto& s = sor.venue_stats(v);
        std::printf("  venue %s: %lld child orders, %lld qty sent, %lld qty filled\n", cfg.venues[static_cast<std::size_t>(v)].name.c_str(),
                    static_cast<long long>(s.child_orders), static_cast<long long>(s.child_qty), static_cast<long long>(s.filled_qty));
    }
    return 0;
}

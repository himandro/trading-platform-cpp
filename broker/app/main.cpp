// Starts the C++ broker. Orders come from the Java REST gateway (RemoteBrokerApp) over TCP.
//   --order-entry-port 9100
//   --exchange-host 127.0.0.1  --exchange-port 9876  --sender BROKER  --target EXCHANGE
//   --idle spin|yield|backoff
//   --max-qty 1000000  --max-notional 100000000  --max-orders-per-sec 0
//   --pin-core N  --pin-gateway N     pin the two threads to logical CPUs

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
    int pin_core = -1, pin_gateway = -1;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string a = argv[i];
            const auto next = [&]() -> std::string {
                if (i + 1 >= argc) throw std::invalid_argument("missing value for " + a);
                return argv[++i];
            };
            if (a == "--order-entry-port") cfg.order_entry_port = static_cast<std::uint16_t>(std::stoi(next()));
            else if (a == "--exchange-host") cfg.gateway.host = next();
            else if (a == "--exchange-port") cfg.gateway.port = static_cast<std::uint16_t>(std::stoi(next()));
            else if (a == "--sender") cfg.gateway.sender_comp_id = next();
            else if (a == "--target") cfg.gateway.target_comp_id = next();
            else if (a == "--idle") idle = next();
            else if (a == "--max-qty") cfg.risk.max_order_qty = std::stoll(next());
            else if (a == "--max-notional") cfg.risk.max_order_notional = std::stoll(next());
            else if (a == "--max-orders-per-sec") cfg.risk.max_orders_per_second = std::stoi(next());
            else if (a == "--pin-core") pin_core = std::stoi(next());
            else if (a == "--pin-gateway") pin_gateway = std::stoi(next());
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
                "  order entry  127.0.0.1:%u  (start the Java REST gateway with RemoteBrokerApp)\n"
                "  exchange     FIX %s:%u (%s -> %s)\n"
                "  risk         max qty %lld, max notional %lld, %d orders/s per account (0 = unlimited)\n",
                idle.c_str(), broker->order_entry_port(), cfg.gateway.host.c_str(), cfg.gateway.port,
                cfg.gateway.sender_comp_id.c_str(), cfg.gateway.target_comp_id.c_str(),
                static_cast<long long>(cfg.risk.max_order_qty), static_cast<long long>(cfg.risk.max_order_notional),
                cfg.risk.max_orders_per_second);
    std::fflush(stdout);

    if (idle == "spin") broker->run<tp::BusySpin>(g_running, pin_core, pin_gateway);
    else if (idle == "yield") broker->run<tp::Yield>(g_running, pin_core, pin_gateway);
    else if (idle == "backoff") broker->run<tp::Backoff>(g_running, pin_core, pin_gateway);
    else {
        std::fprintf(stderr, "unknown idle strategy %s\n", idle.c_str());
        return 2;
    }
    std::printf("[broker] stopped\n");
    return 0;
}

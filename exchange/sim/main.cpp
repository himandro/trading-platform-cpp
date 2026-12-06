// Starts the exchange. Options (all optional), the same as the Java simulator:
//   --fix-port 9876          FIX order entry (SenderCompID EXCHANGE, expects BROKER)
//   --comp-id EXCHANGE       this exchange's CompID          --target BROKER     the broker's CompID
//   --idle spin|yield|backoff
//   --md-incremental 239.100.1.1:30001  --md-snapshot 239.100.1.2:30002   --no-md
//   --snapshot-ms 1000       snapshot cycle
//   --bot-rate 200           synthetic order-flow actions per second, 0 = off
//   --price-offset 0         shift every instrument's starting price by N ticks
//   --bot-seed 7
//   --preset b               a second exchange: FIX 9886, CompID EXCHB, feed 239.100.2.1:30011 / 239.100.2.2:30012,
//                            prices +5 ticks, bot seed 11
//   --stats-port 9877        GET /stats for the ops console (-1 = off); preset b uses 9887
//   --pin-cpu N              pin the exchange thread to logical CPU N

#include "tp/exchange/exchange.hpp"
#include "tp/idle.hpp"

#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

namespace {

std::atomic<bool> g_running{true};

void on_signal(int) { g_running = false; }

void parse_endpoint(const std::string& s, std::string& host, std::uint16_t& port) {
    const auto colon = s.rfind(':');
    if (colon == std::string::npos) throw std::invalid_argument("expected host:port, got " + s);
    host = s.substr(0, colon);
    port = static_cast<std::uint16_t>(std::stoi(s.substr(colon + 1)));
}

template <typename Idle>
void run(tp::exchange::Exchange& ex, Idle idle) {
    while (g_running.load(std::memory_order_relaxed)) idle.idle(ex.do_work());
}

} // namespace

int main(int argc, char** argv) {
    using namespace tp::exchange;
    ExchangeConfig cfg;
    cfg.bot_actions_per_second = 200;
    MarketDataConfig md;
    std::string idle = "spin";
    std::int64_t price_offset = 0;
    int pin = -1, stats_port = 9877;
    bool feed = true;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string a = argv[i];
            const auto next = [&]() -> std::string {
                if (i + 1 >= argc) throw std::invalid_argument("missing value for " + a);
                return argv[++i];
            };
            if (a == "--fix-port") cfg.fix_port = static_cast<std::uint16_t>(std::stoi(next()));
            else if (a == "--comp-id") cfg.session.sender_comp_id = next();
            else if (a == "--target") cfg.session.target_comp_id = next();
            else if (a == "--idle") idle = next();
            else if (a == "--md-incremental") parse_endpoint(next(), md.incremental_host, md.incremental_port);
            else if (a == "--md-snapshot") parse_endpoint(next(), md.snapshot_host, md.snapshot_port);
            else if (a == "--snapshot-ms") md.snapshot_interval_ms = std::stoll(next());
            else if (a == "--no-md") feed = false;
            else if (a == "--bot-rate") cfg.bot_actions_per_second = std::stod(next());
            else if (a == "--price-offset") price_offset = std::stoll(next());
            else if (a == "--bot-seed") cfg.bot_seed = std::stoull(next());
            else if (a == "--pin-cpu") pin = std::stoi(next());
            else if (a == "--stats-port") stats_port = std::stoi(next());
            else if (a == "--preset") {
                if (next() != "b") throw std::invalid_argument("unknown preset");
                cfg.fix_port = 9886;
                cfg.session.sender_comp_id = "EXCHB";
                md.incremental_host = "239.100.2.1";
                md.incremental_port = 30011;
                md.snapshot_host = "239.100.2.2";
                md.snapshot_port = 30012;
                price_offset = 5;
                cfg.bot_seed = 11;
                stats_port = 9887;
            } else {
                throw std::invalid_argument("unknown option " + a);
            }
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "%s\n", e.what());
        return 2;
    }
    cfg.instruments = default_instruments(price_offset);
    cfg.market_data = feed ? std::optional<MarketDataConfig>(md) : std::nullopt;
    if (stats_port >= 0) cfg.stats_port = static_cast<std::uint16_t>(stats_port);

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    auto ex = std::make_unique<Exchange>(cfg);
    if (pin >= 0 && !tp::pin_current_thread(pin)) std::fprintf(stderr, "[exchange] could not pin to CPU %d\n", pin);

    std::printf("[exchange] C++ exchange: FIX order entry on 127.0.0.1:%u (SenderCompID=%s, TargetCompID=%s, idle=%s)\n",
                ex->fix_port(), cfg.session.sender_comp_id.c_str(), cfg.session.target_comp_id.c_str(), idle.c_str());
    std::printf("[exchange] instruments: INFY=1, TCS=2, RELIANCE=3%s\n", price_offset ? " (prices shifted)" : "");
    if (feed) {
        std::printf("[exchange] market data: incremental %s:%u, snapshot %s:%u every %lld ms\n", md.incremental_host.c_str(),
                    md.incremental_port, md.snapshot_host.c_str(), md.snapshot_port, static_cast<long long>(md.snapshot_interval_ms));
    } else {
        std::printf("[exchange] market data: off\n");
    }
    if (ex->stats_port()) std::printf("[exchange] stats: http://127.0.0.1:%u/stats\n", ex->stats_port());
    std::printf("[exchange] order-flow bot: %s\n", cfg.bot_actions_per_second > 0
                                                       ? (std::to_string(static_cast<int>(cfg.bot_actions_per_second)) + " actions/s").c_str()
                                                       : "off");
    std::fflush(stdout);

    if (idle == "spin") run(*ex, tp::BusySpin{});
    else if (idle == "yield") run(*ex, tp::Yield{});
    else if (idle == "backoff") run(*ex, tp::Backoff{});
    else {
        std::fprintf(stderr, "unknown idle strategy %s (spin|yield|backoff)\n", idle.c_str());
        return 2;
    }
    std::printf("[exchange] stopped\n");
    return 0;
}

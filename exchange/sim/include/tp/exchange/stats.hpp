#pragma once
// Exchange statistics for the ops console: GET /stats returns the same JSON as the Java simulator's StatsHttpServer,
// so the console's exchange panel works with either exchange.
//
// Threading, so the matching loop never waits and never formats text:
//   exchange thread  counts into plain fields and records engine latency into two histograms (no atomics); every
//                    100 ms it copies the counters, and once a second the percentiles, into a Seqlock<Sample>.
//   stats thread     (MiniHttpServer) once a second turns the latest sample into per-second rates and JSON;
//                    serves GET /stats from that string.

#include "tp/histogram.hpp"
#include "tp/net/mini_http.hpp"
#include "tp/seqlock.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

namespace tp::exchange {

class ExchangeStats {
public:
    static constexpr int MAX_SYMBOLS = 8;
    static constexpr std::int64_t SAMPLE_INTERVAL_NS = 100'000'000;
    static constexpr std::int64_t PERCENTILE_INTERVAL_NS = 1'000'000'000;

    struct Percentiles {
        std::uint64_t count = 0, p50 = 0, p90 = 0, p99 = 0, p999 = 0, max = 0; // nanoseconds
    };

    // Everything the exchange thread publishes together (trivially copyable, for the Seqlock).
    struct Sample {
        std::int64_t nanos = 0, orders_in = 0, fix_messages = 0, trades = 0, cancels = 0, rejects = 0;
        std::int64_t md_packets = 0, md_dropped = 0, bot_actions = 0;
        std::int32_t resting[MAX_SYMBOLS]{};
        std::int32_t session_state = 0; // fix::SessionState
        Percentiles last_second, since_start;
    };

    // symbols: in instrument order (for "resting"); session_names: SessionState value -> name.
    ExchangeStats(std::uint16_t port, std::vector<std::string> symbols, std::vector<std::string> session_names, double bot_rate)
        : symbols_(std::move(symbols)), session_names_(std::move(session_names)), bot_rate_(bot_rate) {
        if (symbols_.size() > MAX_SYMBOLS) symbols_.resize(MAX_SYMBOLS);
        http_ = std::make_unique<net::MiniHttpServer>(
            port, [this](std::string_view path) -> net::HttpResponse {
                if (path != "/stats") return {404, "{\"error\":\"not found\"}"};
                return {200, json_};
            },
            [this] { report_if_due(); });
    }

    std::uint16_t port() const { return http_->port(); }

    // ---- exchange thread

    void record_engine_ns(std::int64_t ns) {
        const auto v = static_cast<std::uint64_t>(std::max<std::int64_t>(0, ns));
        interval_.record(v);
        cumulative_.record(v);
    }

    bool sample_due(std::int64_t now) const { return now >= next_sample_ns_; }

    void publish(Sample s, std::int64_t now) {
        if (now >= next_percentiles_ns_) {
            last_second_ = summarize(interval_);
            since_start_ = summarize(cumulative_);
            interval_.reset();
            next_percentiles_ns_ = now + PERCENTILE_INTERVAL_NS;
        }
        s.nanos = now;
        s.last_second = last_second_;
        s.since_start = since_start_;
        latest_.store(s);
        next_sample_ns_ = now + SAMPLE_INTERVAL_NS;
    }

private:
    static Percentiles summarize(const LatencyHistogram& h) {
        return {h.count(), h.percentile(50), h.percentile(90), h.percentile(99), h.percentile(99.9), h.max()};
    }

    // ---- stats thread

    void report_if_due() {
        const auto now = std::chrono::steady_clock::now();
        if (now < next_report_) return;
        next_report_ = now + std::chrono::seconds(1);
        report();
    }

    void report() {
        const Sample s = latest_.load();
        const Sample& p = has_previous_ ? previous_ : s;
        const double secs = std::max(1e-9, double(s.nanos - p.nanos) / 1e9);
        const auto rate = [&](std::int64_t now_v, std::int64_t prev_v) { return std::to_string(static_cast<long long>((now_v - prev_v) / secs + 0.5)); };
        const std::string session = s.session_state >= 0 && s.session_state < static_cast<int>(session_names_.size())
                                        ? session_names_[static_cast<std::size_t>(s.session_state)] : "UNKNOWN";
        std::string j = "{\"session\":\"" + session + "\"";
        j += ",\"ordersPerSec\":" + rate(s.orders_in, p.orders_in);
        j += ",\"tradesPerSec\":" + rate(s.trades, p.trades);
        j += ",\"cancelsPerSec\":" + rate(s.cancels, p.cancels);
        j += ",\"fixMessagesPerSec\":" + rate(s.fix_messages, p.fix_messages);
        j += ",\"mdPacketsPerSec\":" + rate(s.md_packets, p.md_packets);
        j += ",\"botActionsPerSec\":" + rate(s.bot_actions, p.bot_actions);
        j += ",\"botRate\":" + std::to_string(static_cast<long long>(bot_rate_ + 0.5));
        j += ",\"orders\":" + std::to_string(s.orders_in) + ",\"trades\":" + std::to_string(s.trades) +
             ",\"rejects\":" + std::to_string(s.rejects) + ",\"mdDropped\":" + std::to_string(s.md_dropped);
        j += ",\"resting\":{";
        long long total = 0;
        for (std::size_t i = 0; i < symbols_.size(); ++i) {
            j += (i ? ",\"" : "\"") + symbols_[i] + "\":" + std::to_string(s.resting[i]);
            total += s.resting[i];
        }
        j += "},\"restingTotal\":" + std::to_string(total);
        j += ",\"engineLatencyMicros\":{\"lastSecond\":" + percentiles(s.last_second) + ",\"sinceStart\":" + percentiles(s.since_start) + "}}";
        previous_ = s;
        has_previous_ = true;
        json_ = std::move(j);
    }

    static std::string micros(std::uint64_t ns) {
        char b[32];
        std::snprintf(b, sizeof b, "%.2f", double(ns) / 1000.0);
        return b;
    }

    static std::string percentiles(const Percentiles& p) {
        std::string j = "{\"count\":" + std::to_string(p.count);
        if (p.count > 0) {
            j += ",\"p50\":" + micros(p.p50) + ",\"p90\":" + micros(p.p90) + ",\"p99\":" + micros(p.p99) +
                 ",\"p99.9\":" + micros(p.p999) + ",\"max\":" + micros(p.max);
        }
        return j + "}";
    }

    // exchange thread
    LatencyHistogram interval_, cumulative_;
    Percentiles last_second_, since_start_;
    std::int64_t next_sample_ns_ = 0, next_percentiles_ns_ = 0;
    // shared
    Seqlock<Sample> latest_;
    // stats thread
    std::vector<std::string> symbols_, session_names_;
    double bot_rate_;
    Sample previous_;
    bool has_previous_ = false;
    std::chrono::steady_clock::time_point next_report_{};
    std::string json_ = "{}";
    std::unique_ptr<net::MiniHttpServer> http_; // last: its thread uses the members above
};

} // namespace tp::exchange

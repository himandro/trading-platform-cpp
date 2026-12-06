// Order book benchmark: the same workload as the Java OrderBookBenchmark (same generator, same seed, same mix):
// ~60% passive limits near a random-walking mid, ~30% cancels/modifies, ~10% aggressive orders.
// Every operation is generated up front so only the engine is measured.
//
// Usage: bench_engine [operations=10000000]

#include "java_random.hpp"
#include "tp/clock.hpp"
#include "tp/engine/order_book.hpp"
#include "tp/histogram.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <vector>

using namespace tp::engine;

namespace {

enum : std::uint8_t { SUBMIT, CANCEL, MODIFY };

struct Ops {
    std::vector<std::uint8_t> op, side, type;
    std::vector<std::int64_t> id, price, qty;
};

// Mirrors OrderBookBenchmark's constructor line by line (Java's OrderType ordinals: LIMIT=0 MARKET=1 IOC=2 FOK=3 POST_ONLY=4).
Ops generate(int n, std::int64_t seed) {
    Ops o;
    o.op.resize(n); o.side.resize(n); o.type.resize(n); o.id.resize(n); o.price.resize(n); o.qty.resize(n);
    tp::bench::JavaRandom r(seed);
    std::int64_t mid = 100'000, next_id = 1;
    std::vector<std::int64_t> recent(4096);
    int recent_count = 0;
    for (int i = 0; i < n; ++i) {
        if (r.next_int(50) == 0) mid += r.next_boolean() ? 1 : -1;
        const int roll = r.next_int(100);
        const bool buy = r.next_boolean();
        if (roll < 30 && recent_count > 0) {
            o.op[i] = r.next_int(6) == 0 ? MODIFY : CANCEL;
            o.id[i] = recent[r.next_int(std::min(recent_count, 4096))];
            o.price[i] = mid + (buy ? -1 - r.next_int(10) : 1 + r.next_int(10));
            o.qty[i] = 1 + r.next_int(100);
        } else {
            o.op[i] = SUBMIT;
            o.id[i] = next_id++;
            o.side[i] = buy ? 0 : 1;
            o.qty[i] = 1 + r.next_int(100);
            if (roll < 90) {
                const int dist = 1 + static_cast<int>(std::min(50.0, -std::log(1 - r.next_double()) * 5));
                o.type[i] = r.next_int(20) == 0 ? 4 : 0;
                o.price[i] = buy ? mid - dist : mid + dist;
                recent[recent_count++ & 4095] = o.id[i];
            } else {
                const int k = r.next_int(4);
                o.type[i] = k == 0 ? 1 : k == 1 ? 0 : k == 2 ? 2 : 3;
                o.price[i] = buy ? mid + 3 : mid - 3;
                o.qty[i] = 1 + r.next_int(300);
            }
        }
    }
    return o;
}

// Counts events so the compiler can't optimize the work away.
struct Counting : MatchListener {
    std::int64_t trades = 0, volume = 0, cancels = 0, rejects = 0;
    void on_trade(std::int64_t, std::int64_t, Side, std::int64_t, std::int64_t q, std::int64_t, std::int64_t) { ++trades; volume += q; }
    void on_cancelled(std::int64_t, std::int64_t, CancelReason) { ++cancels; }
    void on_rejected(std::int64_t, RejectReason) { ++rejects; }
};

constexpr OrderType TYPES[] = {OrderType::Limit, OrderType::Market, OrderType::IOC, OrderType::FOK, OrderType::PostOnly};

inline void apply(OrderBook<Counting>& b, const Ops& o, int i) {
    switch (o.op[i]) {
        case SUBMIT: b.submit(o.id[i], o.side[i] == 0 ? Side::Buy : Side::Sell, TYPES[o.type[i]], o.price[i], o.qty[i]); break;
        case CANCEL: b.cancel(o.id[i]); break;
        default: b.modify(o.id[i], o.price[i], o.qty[i]); break;
    }
}

} // namespace

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 10'000'000;
    std::printf("Generating %d operations (java.util.Random, seed 42)...\n", n);
    const Ops ops = generate(n, 42);

    // ---- throughput
    double best_ns = 1e300;
    Counting last;
    for (int run = 0; run < 8; ++run) {
        Counting l;
        OrderBook<Counting> book(0, 200'000, 1 << 20, l);
        const std::int64_t t0 = tp::now_ns();
        for (int i = 0; i < n; ++i) apply(book, ops, i);
        const double ns = double(tp::now_ns() - t0);
        if (run >= 3) { // first runs warm caches and the branch predictor
            best_ns = std::min(best_ns, ns);
            std::printf("  run %d: %.0f ops/s  (%.1f ns/op)\n", run - 2, n * 1e9 / ns, ns / n);
        }
        last = l;
    }
    std::printf("Best throughput: %.0f ops/s (%.1f ns/op)\n", n * 1e9 / best_ns, best_ns / n);
    std::printf("Per run: %lld trades, volume %lld, %lld cancels, %lld rejects\n", static_cast<long long>(last.trades),
                static_cast<long long>(last.volume), static_cast<long long>(last.cancels), static_cast<long long>(last.rejects));

    // ---- per-operation latency, timed with the CPU's time-stamp counter (~10 ns to read)
    const tp::TscClock tsc;
    tp::LatencyHistogram h;
    for (int run = 0; run < 2; ++run) {
        h.reset();
        Counting l;
        OrderBook<Counting> book(0, 200'000, 1 << 20, l);
        for (int i = 0; i < n; ++i) {
            const std::uint64_t c0 = tp::rdtsc();
            apply(book, ops, i);
            h.record(static_cast<std::uint64_t>(tsc.to_ns(tp::rdtsc() - c0)));
        }
    }
    std::printf("Per-op latency (TSC at %.2f GHz, includes ~10 ns of timer overhead):\n", tsc.ghz());
    for (double p : {50.0, 75.0, 90.0, 95.0, 99.0, 99.9, 99.99}) {
        std::printf("  p%-6g %8llu ns\n", p, static_cast<unsigned long long>(h.percentile(p)));
    }
    std::printf("  max     %8llu ns\n", static_cast<unsigned long long>(h.max()));
    return 0;
}

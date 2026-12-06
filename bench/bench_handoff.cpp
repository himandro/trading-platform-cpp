// Thread hand-off latency: the lock-free SpscRing against queues guarded by a mutex (the textbook approach).
// Ping-pong between two threads; one-way latency = round trip / 2. Same idea as the Java HandoffBenchmark.

#include "tp/clock.hpp"
#include "tp/cpu.hpp"
#include "tp/histogram.hpp"
#include "tp/spsc_ring.hpp"

#include <condition_variable>
#include <cstdio>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>

namespace {

struct Msg {
    std::uint64_t value;
    std::uint64_t pad[7]; // 64 bytes, like the Java benchmark
};

constexpr int WARMUP = 50'000, PINGS = 200'000;

// One direction of a hand-off.
struct RingChannel {
    std::unique_ptr<tp::SpscRing<Msg, 1024>> ring = std::make_unique<tp::SpscRing<Msg, 1024>>();
    void send(std::uint64_t v) { ring->push(Msg{v, {}}); }
    std::uint64_t receive() {
        Msg m;
        while (!ring->try_pop(m)) tp::cpu_pause();
        return m.value;
    }
};

struct MutexSpinChannel { // std::mutex + std::deque, consumer polls
    std::mutex mu;
    std::deque<Msg> q;
    void send(std::uint64_t v) {
        std::lock_guard g(mu);
        q.push_back(Msg{v, {}});
    }
    std::uint64_t receive() {
        for (;;) {
            {
                std::lock_guard g(mu);
                if (!q.empty()) {
                    const auto v = q.front().value;
                    q.pop_front();
                    return v;
                }
            }
            tp::cpu_pause();
        }
    }
};

struct BlockingChannel { // std::mutex + std::condition_variable: the consumer sleeps until notified
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Msg> q;
    void send(std::uint64_t v) {
        {
            std::lock_guard g(mu);
            q.push_back(Msg{v, {}});
        }
        cv.notify_one();
    }
    std::uint64_t receive() {
        std::unique_lock l(mu);
        cv.wait(l, [&] { return !q.empty(); });
        const auto v = q.front().value;
        q.pop_front();
        return v;
    }
};

template <typename Channel>
void run(const char* name, const tp::TscClock& tsc) {
    auto ping = std::make_unique<Channel>();
    auto pong = std::make_unique<Channel>();
    std::thread echo([&] {
        for (int i = 0; i < WARMUP + PINGS; ++i) pong->send(ping->receive());
    });
    tp::LatencyHistogram h;
    for (int i = 0; i < WARMUP + PINGS; ++i) {
        const std::uint64_t c0 = tp::rdtsc();
        ping->send(c0);
        pong->receive();
        if (i >= WARMUP) h.record(static_cast<std::uint64_t>(tsc.to_ns(tp::rdtsc() - c0) / 2));
    }
    echo.join();
    std::printf("%-40s %8llu %8llu %8llu %9llu %9.0f\n", name, static_cast<unsigned long long>(h.percentile(50)),
                static_cast<unsigned long long>(h.percentile(90)), static_cast<unsigned long long>(h.percentile(99)),
                static_cast<unsigned long long>(h.percentile(99.9)), h.max() / 1000.0);
}

} // namespace

int main() {
    const tp::TscClock tsc;
    std::printf("One-way hand-off latency between two threads, 64-byte messages, %d pings after %d warm-up\n\n", PINGS, WARMUP);
    std::printf("%-40s %8s %8s %8s %9s %9s\n", "channel", "p50 ns", "p90 ns", "p99 ns", "p99.9 ns", "max us");
    for (int round = 0; round < 2; ++round) { // the first round warms up
        if (round == 1) std::puts("");
        run<RingChannel>("SpscRing (lock-free, spin)", tsc);
        run<MutexSpinChannel>("std::mutex + deque (spin poll)", tsc);
        run<BlockingChannel>("std::mutex + condition_variable (block)", tsc);
    }
    return 0;
}

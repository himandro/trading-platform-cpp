#include "test.hpp"
#include "tp/spsc_ring.hpp"

#include <cstdint>
#include <memory>
#include <thread>

using tp::SpscRing;

TEST_CASE("spsc_ring: push and pop in order, full and empty") {
    auto r = std::make_unique<SpscRing<int, 4>>();
    int v = 0;
    CHECK(!r->try_pop(v));
    for (int i = 1; i <= 4; ++i) CHECK(r->try_push(i));
    CHECK(!r->try_push(5)); // full
    CHECK_EQ(r->size(), 4u);
    for (int i = 1; i <= 4; ++i) {
        CHECK(r->try_pop(v));
        CHECK_EQ(v, i);
    }
    CHECK(!r->try_pop(v));
    // wrap around many times
    for (int i = 0; i < 100; ++i) {
        CHECK(r->try_push(i));
        CHECK(r->try_pop(v));
        CHECK_EQ(v, i);
    }
}

TEST_CASE("spsc_ring: drain hands items out in place") {
    auto r = std::make_unique<SpscRing<int, 8>>();
    for (int i = 0; i < 5; ++i) r->push(i);
    int sum = 0;
    CHECK_EQ(r->drain([&](const int& x) { sum += x; }, 3), 3u);
    CHECK_EQ(sum, 0 + 1 + 2);
    CHECK_EQ(r->drain([&](const int& x) { sum += x; }), 2u);
    CHECK_EQ(sum, 10);
}

// Two threads, millions of items: every item arrives exactly once and in order, and no item is torn.
TEST_CASE("spsc_ring: two threads, nothing lost, reordered or torn") {
    struct Msg {
        std::uint64_t seq;
        std::uint64_t check; // ~seq: a torn copy would break the pair
        std::uint64_t pad[6];
    };
    auto r = std::make_unique<SpscRing<Msg, 1024>>();
    constexpr std::uint64_t N = 5'000'000;
    std::thread producer([&] {
        for (std::uint64_t i = 0; i < N; ++i) r->push(Msg{i, ~i, {}});
    });
    std::uint64_t expected = 0, bad = 0;
    Msg m{};
    while (expected < N) {
        if (r->try_pop(m)) {
            if (m.seq != expected || m.check != ~expected) ++bad;
            ++expected;
        }
    }
    producer.join();
    CHECK_EQ(bad, 0u);
    CHECK_EQ(expected, N);
}

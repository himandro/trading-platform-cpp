#include "test.hpp"
#include "tp/engine/level_bitset.hpp"

#include <random>
#include <set>

using tp::engine::LevelBitset;

TEST_CASE("level_bitset: next/prev set across words and summary words") {
    LevelBitset b(20'000);
    CHECK_EQ(b.next_set(0), -1);
    CHECK_EQ(b.prev_set(19'999), -1);
    b.set(5);
    b.set(64);
    b.set(10'000);
    CHECK_EQ(b.next_set(0), 5);
    CHECK_EQ(b.next_set(6), 64);
    CHECK_EQ(b.next_set(65), 10'000);   // jumps over ~150 empty words via the summary
    CHECK_EQ(b.next_set(10'001), -1);
    CHECK_EQ(b.prev_set(19'999), 10'000);
    CHECK_EQ(b.prev_set(9'999), 64);
    CHECK_EQ(b.prev_set(63), 5);
    CHECK_EQ(b.prev_set(4), -1);
    b.clear(64);
    CHECK_EQ(b.next_set(6), 10'000);
    CHECK(!b.test(64));
}

TEST_CASE("level_bitset: random against std::set") {
    constexpr int N = 300'000;
    LevelBitset b(N);
    std::set<int> ref;
    std::mt19937 rng(7);
    for (int i = 0; i < 200'000; ++i) {
        const int x = static_cast<int>(rng() % N);
        if (rng() % 2) { b.set(x); ref.insert(x); }
        else { b.clear(x); ref.erase(x); }
        const int q = static_cast<int>(rng() % N);
        const auto up = ref.lower_bound(q);
        CHECK_EQ(b.next_set(q), up == ref.end() ? -1 : *up);
        const auto down = ref.upper_bound(q);
        CHECK_EQ(b.prev_set(q), down == ref.begin() ? -1 : *std::prev(down));
    }
}

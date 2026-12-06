#include "test.hpp"
#include "tp/hash_map.hpp"

#include <random>
#include <unordered_map>

using tp::IdIndexMap;

TEST_CASE("hash_map: put, get, replace, remove") {
    IdIndexMap m(4);
    CHECK_EQ(m.get(7), IdIndexMap::MISSING);
    m.put(7, 70);
    m.put(8, 80);
    CHECK_EQ(m.get(7), 70);
    m.put(7, 71);
    CHECK_EQ(m.get(7), 71);
    CHECK_EQ(m.size(), 2u);
    CHECK_EQ(m.remove(7), 71);
    CHECK_EQ(m.remove(7), IdIndexMap::MISSING);
    CHECK_EQ(m.get(8), 80);
    CHECK_EQ(m.size(), 1u);
}

// Random operations against std::unordered_map, including growth and long probe runs (backward-shift delete).
TEST_CASE("hash_map: random operations match std::unordered_map") {
    IdIndexMap m(16);
    std::unordered_map<std::int64_t, std::int32_t> ref;
    std::mt19937_64 rng(1);
    for (int i = 0; i < 300'000; ++i) {
        const std::int64_t key = 1 + static_cast<std::int64_t>(rng() % 5'000); // many collisions and reuses
        const int op = static_cast<int>(rng() % 3);
        if (op == 0) {
            m.put(key, i);
            ref[key] = i;
        } else if (op == 1) {
            const auto it = ref.find(key);
            const std::int32_t expected = it == ref.end() ? IdIndexMap::MISSING : it->second;
            CHECK_EQ(m.remove(key), expected);
            ref.erase(key);
        } else {
            const auto it = ref.find(key);
            CHECK_EQ(m.get(key), it == ref.end() ? IdIndexMap::MISSING : it->second);
        }
    }
    CHECK_EQ(m.size(), ref.size());
    for (const auto& [k, v] : ref) CHECK_EQ(m.get(k), v);
}

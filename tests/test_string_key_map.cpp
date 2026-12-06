#include "test.hpp"
#include "tp/string_key_map.hpp"

#include <string>

TEST_CASE("string key map: insert, find, update, grow") {
    tp::StringKeyMap<std::int64_t> m(4); // tiny: forces several grows
    bool inserted = false;
    m.get_or_insert("ACC1|c1", inserted) = 1;
    CHECK(inserted);
    m.get_or_insert("ACC1|c1", inserted) = 7; // same key: no new entry
    CHECK(!inserted);
    CHECK_EQ(*m.find("ACC1|c1"), 7);
    CHECK(m.find("ACC1|c2") == nullptr);
    CHECK(m.find("ACC1|c") == nullptr); // prefix is not a match
    for (int i = 0; i < 10'000; ++i) m.get_or_insert("ACC|" + std::to_string(i), inserted) = i;
    CHECK_EQ(m.size(), 10'001u);
    bool all = true;
    for (int i = 0; i < 10'000; ++i) {
        const auto* v = m.find("ACC|" + std::to_string(i));
        all &= v != nullptr && *v == i;
    }
    CHECK(all);
    CHECK_EQ(*m.find("ACC1|c1"), 7);
    CHECK(m.find(std::string(41, 'x')) == nullptr); // longer than any key
}

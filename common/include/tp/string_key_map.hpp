#pragma once
// StringKeyMap<V>: a hash map from short strings (at most MaxKey bytes) to V, for the OMS's per-order lookups:
// "account|clientOrderId" -> order id (duplicate detection) and account -> order-rate window.
//
// Why not std::unordered_map<std::string, V>? That allocates a std::string for every lookup key and a node for
// every entry. Here keys are copied into fixed-size slots of one flat array (open addressing, linear probing),
// lookups take a std::string_view, and nothing is allocated unless the table grows (pre-size it and it never does).
// No deletion: entries live as long as the map, like the orders they point to.

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace tp {

template <typename V, std::size_t MaxKey = 40>
class StringKeyMap {
public:
    explicit StringKeyMap(std::size_t expected = 1024) { slots_.resize(capacity_for(expected)); }

    // The value for `key`, or nullptr.
    V* find(std::string_view key) noexcept {
        if (key.size() > MaxKey) return nullptr;
        const std::uint64_t h = hash(key);
        for (std::size_t i = h & mask(); ; i = (i + 1) & mask()) {
            Slot& s = slots_[i];
            if (!s.used) return nullptr;
            if (s.hash == h && matches(s, key)) return &s.value;
        }
    }

    // The value for `key`, inserting a default-constructed one if absent (`inserted` tells which).
    V& get_or_insert(std::string_view key, bool& inserted) {
        if (key.size() > MaxKey) throw std::length_error("StringKeyMap: key too long");
        if ((size_ + 1) * 2 > slots_.size()) grow(); // keep the load factor at most 50%
        const std::uint64_t h = hash(key);
        for (std::size_t i = h & mask(); ; i = (i + 1) & mask()) {
            Slot& s = slots_[i];
            if (!s.used) {
                s.used = true;
                s.hash = h;
                s.len = static_cast<std::uint8_t>(key.size());
                std::memcpy(s.key, key.data(), key.size());
                s.value = V{};
                ++size_;
                inserted = true;
                return s.value;
            }
            if (s.hash == h && matches(s, key)) {
                inserted = false;
                return s.value;
            }
        }
    }

    std::size_t size() const noexcept { return size_; }

private:
    struct Slot {
        std::uint64_t hash = 0;
        bool used = false;
        std::uint8_t len = 0;
        char key[MaxKey];
        V value{};
    };

    // FNV-1a: simple and good enough for short keys.
    static std::uint64_t hash(std::string_view k) noexcept {
        std::uint64_t h = 0xcbf29ce484222325ull;
        for (const char c : k) {
            h ^= static_cast<std::uint8_t>(c);
            h *= 0x100000001b3ull;
        }
        return h ^ (h >> 29); // mix the high bits into the low bits used for the slot
    }

    static bool matches(const Slot& s, std::string_view k) noexcept {
        return s.len == k.size() && std::memcmp(s.key, k.data(), k.size()) == 0;
    }

    static std::size_t capacity_for(std::size_t expected) {
        std::size_t c = 16;
        while (c < expected * 2) c <<= 1;
        return c;
    }

    std::size_t mask() const noexcept { return slots_.size() - 1; }

    void grow() {
        std::vector<Slot> old = std::move(slots_);
        slots_.clear();
        slots_.resize(old.size() * 2);
        size_ = 0;
        for (const Slot& s : old) {
            if (!s.used) continue;
            bool inserted;
            get_or_insert(std::string_view(s.key, s.len), inserted) = s.value;
        }
    }

    std::vector<Slot> slots_;
    std::size_t size_ = 0;
};

} // namespace tp

#pragma once
// IdIndexMap: maps a non-zero 64-bit id to a 32-bit index. Open addressing with linear probing.
//
// Why not std::unordered_map? It allocates a node per entry and chases pointers on every lookup. Here keys and
// values live in two flat arrays: a lookup is a multiply, a shift and usually one cache miss. Nothing is
// allocated unless the table has to grow (pre-size it and it never does).
//
// Deletion uses "backward shift": the entries after the removed one are moved back so no tombstones pile up
// and lookups stay short.

#include <cstdint>
#include <vector>

namespace tp {

class IdIndexMap {
public:
    static constexpr std::int32_t MISSING = -1;

    explicit IdIndexMap(std::size_t expected = 1024) { init(capacity_for(expected)); }

    std::int32_t get(std::int64_t key) const noexcept {
        for (std::size_t i = slot(key);; i = (i + 1) & mask_) {
            if (keys_[i] == key) return values_[i];
            if (keys_[i] == EMPTY) return MISSING;
        }
    }

    // Inserts or replaces. Key must not be 0.
    void put(std::int64_t key, std::int32_t value) {
        if ((size_ + 1) * 2 > keys_.size()) grow(); // keep the load factor at most 50%
        for (std::size_t i = slot(key);; i = (i + 1) & mask_) {
            if (keys_[i] == key) { values_[i] = value; return; }
            if (keys_[i] == EMPTY) {
                keys_[i] = key;
                values_[i] = value;
                ++size_;
                return;
            }
        }
    }

    // Removes the key; returns its value or MISSING.
    std::int32_t remove(std::int64_t key) noexcept {
        std::size_t i = slot(key);
        while (keys_[i] != key) {
            if (keys_[i] == EMPTY) return MISSING;
            i = (i + 1) & mask_;
        }
        const std::int32_t value = values_[i];
        // backward shift: pull later entries of the same probe run into the gap
        std::size_t gap = i;
        for (std::size_t j = (i + 1) & mask_; keys_[j] != EMPTY; j = (j + 1) & mask_) {
            const std::size_t home = slot(keys_[j]);
            // move j into the gap if its home slot is not in the (cyclic) range (gap, j]
            const bool in_range = gap <= j ? (home > gap && home <= j) : (home > gap || home <= j);
            if (!in_range) {
                keys_[gap] = keys_[j];
                values_[gap] = values_[j];
                gap = j;
            }
        }
        keys_[gap] = EMPTY;
        --size_;
        return value;
    }

    std::size_t size() const noexcept { return size_; }

private:
    static constexpr std::int64_t EMPTY = 0;

    static std::size_t capacity_for(std::size_t expected) {
        std::size_t c = 16;
        while (c < expected * 2) c <<= 1;
        return c;
    }

    void init(std::size_t capacity) {
        keys_.assign(capacity, EMPTY);
        values_.assign(capacity, MISSING);
        mask_ = capacity - 1;
        shift_ = 64;
        for (std::size_t c = capacity; c > 1; c >>= 1) --shift_;
        size_ = 0;
    }

    // Fibonacci hashing: multiply by 2^64 / golden ratio, keep the top bits. Spreads sequential ids evenly.
    std::size_t slot(std::int64_t key) const noexcept {
        return static_cast<std::size_t>((static_cast<std::uint64_t>(key) * 0x9E3779B97F4A7C15ull) >> shift_);
    }

    void grow() {
        std::vector<std::int64_t> old_keys = std::move(keys_);
        std::vector<std::int32_t> old_values = std::move(values_);
        init(old_keys.size() * 2);
        for (std::size_t i = 0; i < old_keys.size(); ++i) {
            if (old_keys[i] != EMPTY) put(old_keys[i], old_values[i]);
        }
    }

    std::vector<std::int64_t> keys_;
    std::vector<std::int32_t> values_;
    std::size_t mask_ = 0, size_ = 0;
    int shift_ = 64;
};

} // namespace tp

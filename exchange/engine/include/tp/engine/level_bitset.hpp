#pragma once
// LevelBitset: which price levels are non-empty, with fast "next non-empty level above/below".
//
// Two levels of bits: `words_` has one bit per price level, `summary_` one bit per 64-bit word of `words_`
// that is non-zero. Finding the next best price after a level empties scans at most a couple of words, plus
// the summary (one word covers 4,096 levels), instead of walking the price ladder level by level.

#include <bit>
#include <cstdint>
#include <vector>

namespace tp::engine {

class LevelBitset {
public:
    explicit LevelBitset(std::int32_t levels)
        : n_(levels), words_((levels + 63) / 64, 0), summary_((words_.size() + 63) / 64, 0) {}

    void set(std::int32_t i) noexcept {
        const std::size_t w = static_cast<std::size_t>(i) >> 6;
        words_[w] |= bit(i);
        summary_[w >> 6] |= bit(static_cast<std::int32_t>(w));
    }

    void clear(std::int32_t i) noexcept {
        const std::size_t w = static_cast<std::size_t>(i) >> 6;
        words_[w] &= ~bit(i);
        if (words_[w] == 0) summary_[w >> 6] &= ~bit(static_cast<std::int32_t>(w));
    }

    bool test(std::int32_t i) const noexcept { return (words_[static_cast<std::size_t>(i) >> 6] & bit(i)) != 0; }

    // Smallest set index >= from, or -1.
    std::int32_t next_set(std::int32_t from) const noexcept {
        if (from < 0) from = 0;
        if (from >= n_) return -1;
        std::size_t w = static_cast<std::size_t>(from) >> 6;
        const std::uint64_t m = words_[w] & (~0ull << (from & 63));
        if (m) return static_cast<std::int32_t>((w << 6) + std::countr_zero(m));
        // next non-empty word after w, using the summary
        ++w;
        if (w >= words_.size()) return -1;
        std::size_t s = w >> 6;
        std::uint64_t sm = summary_[s] & (~0ull << (w & 63));
        for (;;) {
            if (sm) {
                const std::size_t word = (s << 6) + std::countr_zero(sm);
                return static_cast<std::int32_t>((word << 6) + std::countr_zero(words_[word]));
            }
            if (++s >= summary_.size()) return -1;
            sm = summary_[s];
        }
    }

    // Largest set index <= from, or -1.
    std::int32_t prev_set(std::int32_t from) const noexcept {
        if (from >= n_) from = n_ - 1;
        if (from < 0) return -1;
        std::size_t w = static_cast<std::size_t>(from) >> 6;
        const std::uint64_t m = words_[w] & (~0ull >> (63 - (from & 63)));
        if (m) return static_cast<std::int32_t>((w << 6) + 63 - std::countl_zero(m));
        if (w == 0) return -1;
        --w;
        std::size_t s = w >> 6;
        std::uint64_t sm = summary_[s] & (~0ull >> (63 - (w & 63)));
        for (;;) {
            if (sm) {
                const std::size_t word = (s << 6) + 63 - std::countl_zero(sm);
                return static_cast<std::int32_t>((word << 6) + 63 - std::countl_zero(words_[word]));
            }
            if (s == 0) return -1;
            sm = summary_[--s];
        }
    }

private:
    static std::uint64_t bit(std::int32_t i) noexcept { return 1ull << (i & 63); }

    std::int32_t n_;
    std::vector<std::uint64_t> words_;
    std::vector<std::uint64_t> summary_;
};

} // namespace tp::engine

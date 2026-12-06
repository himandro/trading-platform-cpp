#pragma once
// LatencyHistogram: records values (e.g. nanoseconds) in constant memory and answers percentile queries.
//
// Buckets are "log-linear", like HdrHistogram: values are grouped by their power of two (1, 2-3, 4-7, 8-15, ...)
// and each group is split into 64 linear sub-buckets. Every value is stored with at most ~1.6% error, whatever
// its size, in about 4,200 counters (34 KB). Recording is a few instructions and never allocates.

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>

namespace tp {

class LatencyHistogram {
public:
    static constexpr int SUB_BITS = 7;
    static constexpr std::uint64_t SUB = 1ull << SUB_BITS; // 128 sub-buckets per power of two

    void record(std::uint64_t v) noexcept {
        ++counts_[index(v)];
        ++total_;
        if (v > max_) max_ = v;
        if (v < min_) min_ = v;
    }

    // Value at a percentile (0-100), e.g. 99.9. Returns the upper edge of the bucket holding it.
    std::uint64_t percentile(double p) const noexcept {
        if (total_ == 0) return 0;
        const std::uint64_t rank = std::max<std::uint64_t>(1, static_cast<std::uint64_t>(p / 100.0 * double(total_) + 0.5));
        std::uint64_t seen = 0;
        for (std::size_t i = 0; i < counts_.size(); ++i) {
            seen += counts_[i];
            if (seen >= rank) return std::min(upper_edge(i), max_);
        }
        return max_;
    }

    std::uint64_t count() const noexcept { return total_; }
    std::uint64_t max() const noexcept { return max_; }
    std::uint64_t min() const noexcept { return total_ ? min_ : 0; }

    void reset() noexcept {
        counts_.fill(0);
        total_ = max_ = 0;
        min_ = UINT64_MAX;
    }

private:
    // Values below SUB (128) get exact buckets 0..127. A larger value keeps its top 7 bits (64..127) and drops
    // `shift` low bits; buckets for shift s are SUB/2 * s + (64..127), which continues exactly after 127.
    static std::size_t index(std::uint64_t v) noexcept {
        if (v < SUB) return static_cast<std::size_t>(v);
        const int b = 63 - std::countl_zero(v);              // position of the highest set bit
        const int shift = b - SUB_BITS + 1;                  // how many low bits are dropped
        const std::uint64_t sub = v >> shift;                // in [SUB/2, SUB)
        return static_cast<std::size_t>(shift) * (SUB / 2) + static_cast<std::size_t>(sub);
    }

    static std::uint64_t upper_edge(std::size_t i) noexcept {
        if (i < SUB) return i;
        const std::size_t shift = (i - SUB / 2) / (SUB / 2);
        const std::uint64_t sub = (i - SUB / 2) % (SUB / 2) + SUB / 2;
        return ((sub + 1) << shift) - 1;
    }

    std::array<std::uint64_t, 64 * (SUB / 2) + SUB> counts_{};
    std::uint64_t total_ = 0, max_ = 0, min_ = UINT64_MAX;
};

} // namespace tp

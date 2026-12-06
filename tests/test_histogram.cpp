#include "test.hpp"
#include "tp/histogram.hpp"

#include <algorithm>
#include <random>
#include <vector>

using tp::LatencyHistogram;

TEST_CASE("histogram: small values are exact") {
    LatencyHistogram h;
    for (std::uint64_t v = 1; v <= 100; ++v) h.record(v);
    CHECK_EQ(h.count(), 100u);
    CHECK_EQ(h.percentile(50), 50u);
    CHECK_EQ(h.percentile(99), 99u);
    CHECK_EQ(h.percentile(100), 100u);
    CHECK_EQ(h.min(), 1u);
    CHECK_EQ(h.max(), 100u);
}

// Percentiles over values spanning 1 ns .. 10 s stay within the 1.6% bucket precision of the exact answer.
TEST_CASE("histogram: percentiles within 1.6% of exact, any magnitude") {
    LatencyHistogram h;
    std::vector<std::uint64_t> all;
    std::mt19937_64 rng(3);
    std::lognormal_distribution<double> dist(8.0, 2.5); // median ~3 us, long tail
    for (int i = 0; i < 200'000; ++i) {
        const auto v = static_cast<std::uint64_t>(std::min(dist(rng), 1e10)) + 1;
        h.record(v);
        all.push_back(v);
    }
    std::sort(all.begin(), all.end());
    for (double p : {50.0, 90.0, 99.0, 99.9, 99.99}) {
        // same rank definition as the histogram: the round(p% * N)-th smallest value
        const auto rank = static_cast<std::size_t>(p / 100.0 * double(all.size()) + 0.5);
        const double exact = double(all[rank - 1]);
        const double got = double(h.percentile(p)); // upper edge of the value's bucket: >= exact, at most 1.6% above
        CHECK(got >= exact && got <= exact * 1.016 + 1);
    }
}

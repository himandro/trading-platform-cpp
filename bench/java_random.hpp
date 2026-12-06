#pragma once
// An exact copy of java.util.Random's algorithm (a 48-bit linear congruential generator), so the C++ benchmark
// generates the very same operation stream as the Java OrderBookBenchmark for the same seed. Then both engines do
// identical work, and their trade/cancel/reject counts must match too.

#include <cmath>
#include <cstdint>

namespace tp::bench {

class JavaRandom {
public:
    explicit JavaRandom(std::int64_t seed) : seed_((static_cast<std::uint64_t>(seed) ^ MULT) & MASK) {}

    std::int32_t next_int(std::int32_t bound) {
        if ((bound & -bound) == bound) { // power of two
            return static_cast<std::int32_t>((static_cast<std::int64_t>(bound) * next(31)) >> 31);
        }
        std::int32_t bits, val;
        do {
            bits = next(31);
            val = bits % bound;
        } while (static_cast<std::int32_t>(static_cast<std::uint32_t>(bits) - static_cast<std::uint32_t>(val) +
                                           static_cast<std::uint32_t>(bound - 1)) < 0); // Java's int overflow check
        return val;
    }

    bool next_boolean() { return next(1) != 0; }

    double next_double() {
        return static_cast<double>((static_cast<std::int64_t>(next(26)) << 27) + next(27)) * 0x1.0p-53;
    }

private:
    static constexpr std::uint64_t MULT = 0x5DEECE66Dull;
    static constexpr std::uint64_t MASK = (1ull << 48) - 1;

    std::int32_t next(int bits) {
        seed_ = (seed_ * MULT + 0xBull) & MASK;
        return static_cast<std::int32_t>(static_cast<std::int64_t>(seed_) >> (48 - bits));
    }

    std::uint64_t seed_;
};

} // namespace tp::bench

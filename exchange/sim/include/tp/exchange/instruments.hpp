#pragma once
// The instruments the simulated exchange lists. Same as the Java InstrumentSpec defaults.

#include <cstdint>
#include <string>
#include <vector>

namespace tp::exchange {

inline constexpr int TICK_DECIMALS = 2;                // prices have 2 decimals: 1500.25 = 150025 ticks
inline constexpr std::int64_t MIN_TICKS = 1;
inline constexpr std::int64_t MAX_TICKS = 1'000'000;    // 10,000.00
inline constexpr std::int64_t TICK_TO_PRICE = 10'000;   // ticks -> feed price mantissa (exponent -6)

struct InstrumentSpec {
    std::uint32_t security_id;
    std::string symbol;
    std::int64_t reference_price; // in ticks; where the order-flow bot starts its random walk
};

inline std::vector<InstrumentSpec> default_instruments(std::int64_t price_offset_ticks = 0) {
    return {{1, "INFY", 150'000 + price_offset_ticks},
            {2, "TCS", 350'000 + price_offset_ticks},
            {3, "RELIANCE", 130'000 + price_offset_ticks}};
}

} // namespace tp::exchange

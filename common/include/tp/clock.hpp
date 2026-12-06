#pragma once
// Clocks for latency measurement.
//
//   now_ns()   steady (monotonic) clock in nanoseconds. Portable, but on Windows it ticks only every ~100 ns.
//   rdtsc()    the CPU's time-stamp counter: a few ns to read and sub-ns resolution. Convert with TscClock.
//
// Modern x86 CPUs have an "invariant" TSC that ticks at a constant rate on every core, so rdtsc() differences
// are valid across threads on one machine.

#include <chrono>
#include <cstdint>
#include <thread>

#if defined(_MSC_VER)
#include <intrin.h>
#else
#include <x86intrin.h>
#endif

namespace tp {

inline std::int64_t now_ns() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline std::uint64_t rdtsc() noexcept { return __rdtsc(); }

// Converts TSC ticks to nanoseconds. Calibrated once against the steady clock.
class TscClock {
public:
    explicit TscClock(int calibration_ms = 200) {
        const std::int64_t t0 = now_ns();
        const std::uint64_t c0 = rdtsc();
        std::this_thread::sleep_for(std::chrono::milliseconds(calibration_ms));
        const std::int64_t t1 = now_ns();
        const std::uint64_t c1 = rdtsc();
        ns_per_tick_ = double(t1 - t0) / double(c1 - c0);
    }

    double to_ns(std::uint64_t ticks) const noexcept { return double(ticks) * ns_per_tick_; }
    double ghz() const noexcept { return 1.0 / ns_per_tick_; }

private:
    double ns_per_tick_ = 1.0;
};

} // namespace tp

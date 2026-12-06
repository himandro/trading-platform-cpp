#pragma once
// Idle strategies: what a component's loop does when it found no work.
//
//   BusySpin  lowest latency, burns 100% of a core. Use only with a free core per spinning thread.
//   Yield     spins but lets other threads run (std::this_thread::yield).
//   Backoff   spin, then yield, then sleep: CPU-friendly, but a sleeping thread takes long to wake up
//             (on Windows the shortest sleep is ~1-15 ms).
//
// Usage in a loop:   int work = poll(); idle.idle(work);

#include "tp/cpu.hpp"

#include <chrono>
#include <thread>

namespace tp {

struct BusySpin {
    void idle(int work) noexcept {
        if (work == 0) cpu_pause();
    }
};

struct Yield {
    void idle(int work) noexcept {
        if (work == 0) std::this_thread::yield();
    }
};

class Backoff {
public:
    Backoff(int spins = 10'000, int yields = 1'000) : max_spins_(spins), max_yields_(yields) {}

    void idle(int work) noexcept {
        if (work > 0) {
            spins_ = yields_ = 0;
            return;
        }
        if (spins_ < max_spins_) {
            ++spins_;
            cpu_pause();
        } else if (yields_ < max_yields_) {
            ++yields_;
            std::this_thread::yield();
        } else {
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }

private:
    int max_spins_, max_yields_;
    int spins_ = 0, yields_ = 0;
};

} // namespace tp

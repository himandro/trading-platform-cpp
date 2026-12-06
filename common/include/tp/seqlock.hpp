#pragma once
// Seqlock<T>: one writer publishes a small struct, any number of readers copy it, nobody ever waits for a lock.
//
//   writer:  seq = odd (write in progress) -> write the fields -> seq = even (complete)
//   reader:  read seq (retry while odd) -> copy the fields -> read seq again; retry if it changed
//
// A reader therefore never returns a "torn" value (half old, half new), and the writer never waits for readers.
// Used for the broker's quote board (market-data thread -> OMS/SOR) and the exchange's statistics.
//
// The value is stored as atomic 64-bit words (relaxed loads/stores) so that a reader racing with the writer is
// well-defined C++; the fences give the ordering. On x86 every one of these is a plain mov.

#include "tp/cpu.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace tp {

template <typename T>
class Seqlock {
    static_assert(std::is_trivially_copyable_v<T>, "Seqlock<T> copies T byte by byte");
    static constexpr std::size_t WORDS = (sizeof(T) + 7) / 8;

public:
    Seqlock() { store(T{}); }

    // Writer only (one thread).
    void store(const T& value) noexcept {
        std::uint64_t w[WORDS]{};
        std::memcpy(w, &value, sizeof(T));
        const std::uint64_t s = seq_.load(std::memory_order_relaxed);
        seq_.store(s + 1, std::memory_order_relaxed);        // odd: write in progress
        std::atomic_thread_fence(std::memory_order_release); // the odd sequence is visible before any field
        for (std::size_t i = 0; i < WORDS; ++i) words_[i].store(w[i], std::memory_order_relaxed);
        seq_.store(s + 2, std::memory_order_release);        // even: complete; the fields are visible before it
    }

    // Any thread.
    T load() const noexcept {
        std::uint64_t w[WORDS];
        for (;;) {
            const std::uint64_t s1 = seq_.load(std::memory_order_acquire);
            if (s1 & 1) { // the writer is mid-update: a few nanoseconds
                cpu_pause();
                continue;
            }
            for (std::size_t i = 0; i < WORDS; ++i) w[i] = words_[i].load(std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire); // the copies complete before re-reading seq
            if (seq_.load(std::memory_order_relaxed) == s1) break;
        }
        T value;
        std::memcpy(&value, w, sizeof(T));
        return value;
    }

    // How many times the value was written.
    std::uint64_t version() const noexcept { return seq_.load(std::memory_order_acquire) / 2; }

private:
    std::atomic<std::uint64_t> seq_{0};
    std::atomic<std::uint64_t> words_[WORDS];
};

} // namespace tp

#pragma once
// SpscRing: a lock-free queue between exactly ONE producer thread and ONE consumer thread.
//
// How it works
//   * A fixed array of N slots (N is a power of two, so "index % N" is a cheap "index & (N-1)").
//   * `tail_` counts how many items the producer has written, `head_` how many the consumer has read.
//     Both only ever grow. Each counter has exactly one writer: no locks needed.
//   * Producer: write the slot, then publish `tail_ + 1` with a RELEASE store. Consumer: read `tail_` with an
//     ACQUIRE load; if it moved, the slot contents are guaranteed visible. Same in the other direction for
//     `head_` (frees the slot for the producer).
//   * The counters sit on separate cache lines (alignas(CACHE_LINE)) so producer and consumer don't slow
//     each other down by writing to the same line ("false sharing").
//   * Each side keeps a private copy of the other side's counter and refreshes it only when it seems to be
//     full/empty. Most operations then touch only the thread's own cache lines.
//
// Items are copied in and out by value; use small trivially copyable structs (e.g. fixed-size messages).

#include "tp/cpu.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace tp {

template <typename T, std::size_t N>
class SpscRing {
    static_assert(N >= 2 && (N & (N - 1)) == 0, "capacity must be a power of two");
    static_assert(std::is_trivially_copyable_v<T>, "items are copied with plain stores");

public:
    // Producer side. Returns false if the ring is full.
    bool try_push(const T& item) noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed); // only we write it
        if (tail - head_cache_ == N) {                                    // looks full: refresh our copy
            head_cache_ = head_.load(std::memory_order_acquire);
            if (tail - head_cache_ == N) return false;
        }
        slots_[tail & MASK] = item;
        tail_.store(tail + 1, std::memory_order_release);                 // publish: the item is complete
        return true;
    }

    // Producer side. Spins until there is room (back-pressure instead of losing data).
    void push(const T& item) noexcept {
        while (!try_push(item)) cpu_pause();
    }

    // Consumer side. Returns false if the ring is empty.
    bool try_pop(T& out) noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed); // only we write it
        if (head == tail_cache_) {                                        // looks empty: refresh our copy
            tail_cache_ = tail_.load(std::memory_order_acquire);
            if (head == tail_cache_) return false;
        }
        out = slots_[head & MASK];
        head_.store(head + 1, std::memory_order_release);                 // the slot may be reused now
        return true;
    }

    // Consumer side: hands up to `max` items to `fn(const T&)` in place, without copying. Returns the count.
    template <typename Fn>
    std::size_t drain(Fn&& fn, std::size_t max = N) noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        tail_cache_ = tail_.load(std::memory_order_acquire);
        std::uint64_t n = tail_cache_ - head;
        if (n > max) n = max;
        for (std::uint64_t i = 0; i < n; ++i) fn(slots_[(head + i) & MASK]);
        if (n) head_.store(head + n, std::memory_order_release);
        return static_cast<std::size_t>(n);
    }

    static constexpr std::size_t capacity() noexcept { return N; }

    // Approximate (another thread may be changing it); for monitoring only.
    std::size_t size() const noexcept {
        return static_cast<std::size_t>(tail_.load(std::memory_order_acquire) - head_.load(std::memory_order_acquire));
    }

private:
    static constexpr std::uint64_t MASK = N - 1;

    // Producer's cache line(s)
    alignas(CACHE_LINE) std::atomic<std::uint64_t> tail_{0};
    std::uint64_t head_cache_ = 0;
    // Consumer's cache line(s)
    alignas(CACHE_LINE) std::atomic<std::uint64_t> head_{0};
    std::uint64_t tail_cache_ = 0;
    // The data
    alignas(CACHE_LINE) T slots_[N];
};

} // namespace tp

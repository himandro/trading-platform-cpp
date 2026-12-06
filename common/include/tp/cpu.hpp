#pragma once
// CPU-level helpers: cache-line size, spin-wait hint, thread pinning.

#include <cstddef>
#include <thread>

#if defined(_MSC_VER)
#include <intrin.h>
#ifndef NOMINMAX
#define NOMINMAX            // keep windows.h from defining min/max macros
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN // and from pulling in the old winsock.h, which clashes with winsock2.h
#endif
#include <windows.h>
#else
#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#endif

namespace tp {

// Size of a CPU cache line. Data written by different threads is kept on different cache lines so the threads
// don't invalidate each other's caches ("false sharing").
inline constexpr std::size_t CACHE_LINE = 64;

// Hint to the CPU that we are busy-waiting: saves power and frees resources for the other hyper-thread.
inline void cpu_pause() noexcept { _mm_pause(); }

// Pins the calling thread to one logical CPU, so the OS does not move it (and its warm caches) around.
// Returns false if the OS refused.
inline bool pin_current_thread(int cpu) noexcept {
#if defined(_MSC_VER)
    return SetThreadAffinityMask(GetCurrentThread(), DWORD_PTR(1) << cpu) != 0;
#else
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
#endif
}

} // namespace tp

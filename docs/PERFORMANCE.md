# Performance

Machine: Surface Laptop 2, Intel i5-8250U (4 cores / 8 threads, 1.8 GHz base, throttles under sustained load),
8 GB RAM, Windows 11. C++: MSVC 19.29 (VS 2019), `/O2 /GL /arch:AVX2`. Java: JDK 21 (Corretto), ParallelGC.
Other apps (Chrome, IntelliJ) were open, so treat the tails (p99.9 and beyond) as noisy.

## 1. Matching engine: C++ vs Java on the identical workload

`build\release\bench_engine.exe 10000000` and, in the Java repo, `gradlew :exchange:matching-engine:benchmark --args=10000000`.
Both replay **the same 10,000,000 operations** (`java.util.Random`, seed 42; the C++ side uses an exact port of its
algorithm): about 60% passive limits, 30% cancels/modifies, 10% aggressive orders, on a 200,001-tick book.

| | C++ | Java |
|---|---|---|
| **Best throughput** | **5.27 M ops/s (190 ns/op)** | 5.05 M ops/s (198 ns/op) |
| p50 per operation | 195 ns | 200 ns |
| p90 | 387 ns | 400 ns |
| p99 | 871 ns | 800 ns |
| p99.9 | 2.5 µs | 1.5 µs |
| Trades / volume | **5,449,258 / 180,006,777** | **5,449,258 / 180,006,777** |
| Cancels / rejects | **1,212,184 / 151,991** | **1,212,184 / 151,991** |

C++ latency is measured with the CPU's time-stamp counter, Java's with `System.nanoTime` (about 100 ns resolution on
Windows, so the Java percentiles are rounded to 100 ns).

**Findings**
- **Identical results.** Every trade, cancel and reject count matches exactly: on 10 million operations the two
  engines made the same decisions. Together with the randomized reference-book test, this is strong evidence the
  C++ engine is correct.
- **About the same speed (C++ about 4% faster).** Expected: both use the same data structures (array price ladder,
  pooled orders, open-addressing index, bitset), and the work is dominated by memory access, not by language.
  A well-written Java hot path that allocates nothing gets compiled by the JIT to similar machine code.
- **Where C++ really wins is predictability, not the median:** no JIT warm-up, no GC, and control over memory layout
  and threads. On this laptop the tail is dominated by OS noise either way; on a quiet Linux machine with pinned
  cores the C++ tail should be the steadier one.

## 2. Thread hand-off: lock-free ring vs mutex queues

`build\release\bench_handoff.exe`. Ping-pong between two threads, 64-byte messages, one-way latency = round trip / 2,
200,000 samples after 50,000 warm-up. Second (warm) round shown.

| Channel | p50 | p90 | p99 | p99.9 |
|---|---|---|---|---|
| **`SpscRing`** (lock-free, consumer spins) | **97 ns** | **147 ns** | **227 ns** | 1.1 µs |
| `std::mutex` + `std::deque` (consumer spins) | 507 ns | 1.0 µs | 2.1 µs | 12 µs |
| `std::mutex` + `condition_variable` (consumer sleeps) | 331 ns | 535 ns | **30 µs** | 42 µs |

**Findings**
- **The lock-free ring is 5× faster at the median and 10× at p99** than a mutex-protected queue: no lock, no
  read-modify-write instruction, and producer and consumer never write to the same cache line.
- **A sleeping consumer is fast only while it's awake.** The p50 looks fine because the consumer often hasn't gone to
  sleep yet, but whenever it has, waking it costs ~20-30 µs (p99).
- For comparison, the Java benchmark measured Agrona's ring at 300-350 ns p50 on the same machine with a coarser timer;
  the C++ ring is a simpler design (fixed-size slots, no variable-length records), so it should be faster too.

## Tests

19 test cases, all passing (`ctest --test-dir build\release`), including 5 million messages across two threads through
the ring (no loss, reordering or tearing) and 40 × 3,000 random order-book operations checked event by event against a
naive reference book.

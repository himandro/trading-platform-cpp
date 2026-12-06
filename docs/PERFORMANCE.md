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

## 3. Exchange: C++ vs Java behind the same broker

The unchanged Java broker (REST → OMS → SOR → QuickFIX/J gateway; spin, merged threads, no market data) sent
1,000 warm-up + 3,000 IOC orders, one after another, first to the C++ exchange and then to the Java exchange (both
spin, no bot, no feed). "Exchange" is the exchange's own time per order, which it reports in FIX tag 9001: from
receiving the FIX message to sending the acknowledgement (FIX parsing, matching, execution report). Two runs each;
microseconds.

| | Exchange p50 | p90 | p99 | p99.9 | TCP + FIX round trip p50 | Broker total p50 |
|---|---|---|---|---|---|---|
| **C++ exchange**, run 1 | **11.9** | **15.4** | **35.7** | **92** | 365 | 641 |
| Java exchange, run 1 | 18.7 | 26.4 | 94.5 | 351 | 400 | 705 |
| **C++ exchange**, run 2 | **12.6** | **17.0** | **38.6** | **130** | 374 | 676 |
| Java exchange, run 2 | 19.4 | 32.0 | 95.1 | 387 | 399 | 729 |

**Findings**
- **The C++ exchange is 1.6× faster at the median and about 2.5-3× faster in the tail** (p99, p99.9). The matching
  engines alone are equally fast (section 1), so the gain comes from everything around them: FIX parsing and encoding
  in fixed buffers, no garbage collector, no JIT.
- **End to end, the order's total barely moves** (641-676 vs 705-729 µs): the exchange is now a few percent of the
  path. Most of the time is in the Java broker's QuickFIX/J gateway, TCP and the HTTP edge, which is what phase 3
  (the C++ broker) addresses.

## 4. Interoperability with the Java platform

- **Java broker → C++ exchange**: QuickFIX/J logs on (FIX 4.4, ResetSeqNumFlag, data-dictionary validation on) and
  trades: a resting order acknowledged, an IOC filled against the bot's liquidity, a cancel confirmed, and a price-band
  reject computed from the C++ feed's prices.
- **Java feed monitor → C++ feed**: 5 seconds at ~665 incremental packets/s, **0 gaps, 0 malformed packets**, books
  matching the snapshots.
- **Java broker's feed handler → C++ feed**: books go live (snapshot recovery) and `GET /quotes` shows C++ prices.

## 5. Whole order path: all Java vs C++ broker and exchange

Same REST API, same load: 1,000 warm-up + 3,000 IOC orders sent one after another with `wait=exchange`.
**All Java**: REST gateway + Java broker (OMS, SOR, QuickFIX/J gateway) + Java exchange.
**C++ core**: the same Java REST gateway (`RemoteBrokerApp`, connected over TCP) + C++ broker + C++ exchange.
Every process uses the `yield` idle strategy (spinning would put more busy threads than cores on this 4-core
laptop). The breakdown is the REST gateway's own measurement, from receiving the HTTP request to receiving the
exchange's acknowledgement. Two runs each, microseconds.

| | Total p50 | p90 | p99 | p99.9 | OMS | SOR | Gateway out | Gateway in | Exchange | TCP + FIX round trip |
|---|---|---|---|---|---|---|---|---|---|---|
| All Java, run 1 | 695 | 912 | 3,164 | 12,452 | 24.2 | 7.9 | 134.5 | 15.6 | 19.3 | 389.6 |
| **C++ core**, run 1 | **430** | **559** | **1,075** | **3,121** | **7.0** | **0.1** | **95.6** | **3.3** | **11.1** | **48.2** |
| All Java, run 2 | 704 | 910 | 1,813 | 4,334 | 24.9 | 6.4 | 135.8 | 16.3 | 18.5 | 394.2 |
| **C++ core**, run 2 | **409** | **530** | **977** | 4,854 | **6.5** | **0.1** | **96.1** | **3.1** | **10.8** | **45.9** |

Seen from the HTTP client (which adds the Java HTTP client and server): p50 2.12 ms → **1.68-1.73 ms**, throughput
419-429 → **527-540 orders/s**. All 3,000 orders of every run had a complete latency breakdown.

**Findings**
- **The order's time inside the platform drops by 40%** (p50 ~700 → ~420 µs) and **p99 by 2-3×** (to ~1 ms).
- **The biggest single gain is FIX: 390 → 47 µs for the round trip.** Both ends now use the small FIX engine
  (fixed buffers, in-place parsing) instead of QuickFIX/J's message objects, validation and I/O framework.
- **OMS 3.5× faster, SOR ~60× faster** (a function call instead of a cross-thread hop: OMS and SOR share a thread),
  gateway inbound 5× faster.
- **What's left** is mostly the HTTP edge (~50 µs in the REST gateway, plus ~1.3 ms in the HTTP client/server stack)
  and the gateway's `send()` system call (~95 µs on Windows loopback, part of "gateway out"). Linux, or a binary
  client protocol instead of HTTP, would be the next steps.

## Tests

32 test cases (`ctest --test-dir build\release`), including the broker: OMS validation, retries, risk limits and
updates with every latency stamp, and the full path end to end (order entry over TCP → C++ broker → C++ exchange →
back: accept, rest, fill, cancel, with stamps in time order). Before that, 29 test cases: the earlier 19, plus FIX (timestamps, framing, checksum, decimals,
a full session handshake through in-memory pipes, bad CompID and garbage), market data (wire offsets, packet splitting,
a book rebuilt from the incremental feed and from a chunked snapshot equal to the engine's), and the exchange end to
end over real sockets (the same execution reports as the Java simulator's test; books rebuilt from the UDP feed equal
to the exchange's, zero gaps).

The earlier 19 test cases, all passing (`ctest --test-dir build\release`), including 5 million messages across two threads through
the ring (no loss, reordering or tearing) and 40 × 3,000 random order-book operations checked event by event against a
naive reference book.

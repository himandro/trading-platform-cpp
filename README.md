# Trading Platform in C++

A low-latency exchange and broker in modern C++ (C++20), written to be **simple to read** and **fast**. It is the
C++ sibling of the Java [trading-platform](https://github.com/himandro/trading-platform): the same design and the
same wire formats (SBE, FIX 4.4), so the two can talk to each other and be compared like for like.

| Phase | Contents | Status |
|---|---|---|
| **1. Core + matching engine** | lock-free SPSC ring buffer, id hash map, latency histogram, idle strategies; price-time order book (LIMIT, MARKET, IOC, FOK, POST_ONLY, cancel, modify) | ✅ built with MSVC, 19 tests pass; same results as the Java engine on 10M operations ([PERFORMANCE.md](docs/PERFORMANCE.md)) |
| 2. Exchange | FIX 4.4 order entry over TCP, L2 market data over UDP (same SBE schema as Java), order-flow bot | planned |
| 3. Broker | OMS → SOR → FIX gateway; orders come from the Java REST gateway over TCP (SBE frames) | planned |

## Build and test

Requirements: a C++20 compiler and CMake 3.20+.

**Windows** (Visual Studio 2019 or 2022 with the "Desktop development with C++" workload and a Windows SDK; it
ships with CMake and Ninja):
```bat
scripts\build.cmd            :: release build + all tests
build\release\bench_engine.exe
build\release\bench_handoff.exe
```

**Linux / WSL2** (GCC 11+ or Clang 14+):
```sh
scripts/build.sh
./build/release/bench_engine
```

No libraries are downloaded: tests use a 60-line built-in runner (`tests/test.hpp`).

## Layout
```
common/include/tp/     spsc_ring.hpp  hash_map.hpp  histogram.hpp  clock.hpp  idle.hpp  cpu.hpp
exchange/engine/include/tp/engine/   order_book.hpp  level_bitset.hpp  types.hpp
tests/                 unit tests, scenario tests, randomized test against a reference book
bench/                 bench_engine (same workload as the Java benchmark), bench_handoff (ring vs mutex)
docs/DESIGN.md         data structures, threading and the low-latency techniques, explained
```

## Using the order book
```cpp
#include "tp/engine/order_book.hpp"
using namespace tp::engine;

struct Printer : MatchListener {                    // override only the events you need
    void on_trade(int64_t taker, int64_t maker, Side, int64_t px, int64_t qty, int64_t, int64_t) {
        std::printf("trade %lld x %lld @ %lld\n", (long long)qty, (long long)maker, (long long)px);
    }
};

Printer events;
OrderBook<Printer> book(/*min_price*/ 1, /*max_price*/ 1'000'000, /*expected_orders*/ 1 << 16, events);
book.submit(1, Side::Sell, OrderType::Limit, 10'025, 100);   // prices are integer ticks
book.submit(2, Side::Buy,  OrderType::IOC,   10'030, 40);    // trades 40 @ 10'025 (the maker's price)
```

See [docs/DESIGN.md](docs/DESIGN.md) for how it works.

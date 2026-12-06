# Trading Platform in C++

A low-latency exchange and broker in modern C++ (C++20), written to be **simple to read** and **fast**. It is the
C++ sibling of the Java [trading-platform](https://github.com/himandro/trading-platform): the same design and the
same wire formats (SBE, FIX 4.4), so the two can talk to each other and be compared like for like.

| Phase | Contents | Status |
|---|---|---|
| **1. Core + matching engine** | lock-free SPSC ring buffer, id hash map, latency histogram, idle strategies; price-time order book (LIMIT, MARKET, IOC, FOK, POST_ONLY, cancel, modify) | ✅ built with MSVC, 19 tests pass; same results as the Java engine on 10M operations ([PERFORMANCE.md](docs/PERFORMANCE.md)) |
| **2. Exchange** | FIX 4.4 order entry over TCP, L2 market data over UDP (same SBE schema as Java), order-flow bot | ✅ 29 tests pass; the **Java broker (QuickFIX/J) trades on it** and the **Java feed monitor reads its feed** with 0 gaps |
| **3. Broker** | OMS → SOR → FIX gateway; orders come from the Java REST gateway over TCP (SBE frames) | ✅ behind the same Java REST API: order total p50 **~420 µs vs ~700 µs** all-Java ([PERFORMANCE.md](docs/PERFORMANCE.md)) |
| 4. Market data, risk, routing | feed handler, price band, two-venue SOR in C++ | planned |

## Build and test

Requirements: a C++20 compiler and CMake 3.20+.

**Windows** (Visual Studio 2019 or 2022 with the "Desktop development with C++" workload and a Windows SDK; it
ships with CMake and Ninja):
```bat
scripts\build.cmd            :: release build + all tests
build\release\bench_engine.exe
build\release\bench_handoff.exe
build\release\exchange.exe --idle backoff --bot-rate 1000   :: the exchange (same options as the Java one)
```
The exchange is a drop-in replacement for the Java simulator: start it, then the Java broker
(`gradlew :broker:app:run`) and console as usual.

**Full C++ core behind the Java REST API** (three terminals):
```bat
build\release\exchange.exe --idle yield --bot-rate 500
build\release\broker.exe --idle yield
:: in the Java repo: the REST gateway only, connected to the C++ broker on port 9100
gradlew :broker:app:runRemote --args="--idle yield"
curl -s -X POST "http://127.0.0.1:8080/orders?wait=exchange" -H "Content-Type: application/json" -d "{\"symbol\":\"INFY\",\"side\":\"BUY\",\"price\":\"1500.25\",\"qty\":100}"
curl -s http://127.0.0.1:8080/stats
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
common/include/tp/net/ net.hpp (non-blocking TCP/UDP for Windows and POSIX)
common/include/tp/fix/ fix_session.hpp  fix_writer.hpp  fix_reader.hpp  fix_tags.hpp
exchange/engine/include/tp/engine/   order_book.hpp  level_bitset.hpp  types.hpp
exchange/md/include/tp/md/           md_messages.hpp (wire layout)  md_publisher.hpp  md_reader.hpp
exchange/sim/                        exchange.hpp  order_flow_bot.hpp  instruments.hpp  main.cpp
broker/include/tp/broker/            broker.hpp  oms.hpp (OMS + SOR)  fix_gateway.hpp  order_entry.hpp  messages.hpp
broker/app/                          main.cpp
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

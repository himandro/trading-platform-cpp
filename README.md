# Trading Platform in C++

A low-latency exchange and broker in modern C++ (C++20), written to be **simple to read** and **fast**. It is the
C++ sibling of the Java [trading-platform](https://github.com/himandro/trading-platform): the same design and the
same wire formats (SBE, FIX 4.4), so the two can talk to each other and be compared like for like.

| Phase | Contents | Status |
|---|---|---|
| **1. Core + matching engine** | lock-free SPSC ring buffer, id hash map, latency histogram, idle strategies; price-time order book (LIMIT, MARKET, IOC, FOK, POST_ONLY, cancel, modify) | ✅ built with MSVC, 19 tests pass; same results as the Java engine on 10M operations ([PERFORMANCE.md](docs/PERFORMANCE.md)) |
| **2. Exchange** | FIX 4.4 order entry over TCP, L2 market data over UDP (same SBE schema as Java), order-flow bot | ✅ 29 tests pass; the **Java broker (QuickFIX/J) trades on it** and the **Java feed monitor reads its feed** with 0 gaps |
| **3. Broker** | OMS → SOR → FIX gateway; orders come from the Java REST gateway over TCP (SBE frames) | ✅ behind the same Java REST API: order total p50 **~420 µs vs ~700 µs** all-Java ([PERFORMANCE.md](docs/PERFORMANCE.md)) |
| **4. Market data, risk, routing** | feed handler with snapshot recovery, seqlock quote board, price band against the live reference price, smart order router across two exchanges, allocation-free OMS, exchange `/stats` for the console | ✅ 46 tests pass; live: a 400-share order split across exchanges A and B and filled |

## Build and test

Requirements: a C++20 compiler and CMake 3.20+. No libraries are downloaded (tests use a small built-in runner,
`tests/test.hpp`).

**Windows**: Visual Studio 2019 or 2022 with the *Desktop development with C++* workload **and a Windows SDK**
(it ships CMake and Ninja). If the build stops with *cannot open file 'kernel32.lib'*, the SDK is missing: add
"Windows 10/11 SDK" in the Visual Studio Installer, or `winget install Microsoft.WindowsSDK.10.0.22621`.
```bat
scripts\build.cmd                    :: release build + all tests (scripts\build.cmd debug for a debug build)
build\release\unit_tests.exe         :: run the tests again, with a line per test case
build\release\unit_tests.exe book    :: only test cases whose name contains "book" (also: fix, md, feed, sor, oms, broker)
build\release\bench_engine.exe       :: matching engine, same 10M operations as the Java benchmark
build\release\bench_handoff.exe      :: lock-free ring vs mutex queues
```
To edit in Visual Studio or CLion, open the folder: both read `CMakePresets.json`.

**Linux / WSL2** (GCC 11+ or Clang 14+):
```sh
scripts/build.sh
./build/release/unit_tests
./build/release/bench_engine
```

## Run and test with the Java platform

The C++ exchange and broker speak the same protocols as the Java ones, so they mix freely with the Java
[trading-platform](https://github.com/himandro/trading-platform) (REST gateway, console, feed monitor). Each command
in its own terminal; stop with Ctrl+C. Java commands run in the Java repo's folder.

**A. C++ exchange + Java broker** (the C++ exchange replaces the Java simulator):
```bat
build\release\exchange.exe --idle backoff --bot-rate 500
```
```powershell
.\gradlew :broker:app:run --args="--idle backoff"         # Java broker, REST on 8080
.\gradlew :exchange:market-data:monitor                   # optional: watch the C++ exchange's feed
```

**B. Full C++ core behind the Java REST gateway** (C++ exchange + C++ broker):
```bat
build\release\exchange.exe --idle yield --bot-rate 500
build\release\broker.exe --idle yield                     :: order entry on 9100, FIX to the exchange on 9876, its feed
```
```powershell
.\gradlew :broker:app:runRemote --args="--idle yield"     # REST on 8080 -> C++ broker on 9100
```

**C. Two exchanges, smart order routing** (all C++ behind the Java REST gateway):
```bat
build\release\exchange.exe --idle yield                   :: exchange A: FIX 9876, feed 239.100.1.x, stats 9877
build\release\exchange.exe --idle yield --preset b        :: exchange B: FIX 9886, feed 239.100.2.x, stats 9887, prices +5 ticks
build\release\broker.exe --idle yield --two-venues        :: reads both feeds, routes across both exchanges
```
```powershell
.\gradlew :broker:app:runRemote --args="--idle yield"     # REST on 8080
.\gradlew :console:run                                    # optional: ops console on http://127.0.0.1:8090 (reads exchange A's /stats)
```
A marketable order larger than the best price's size is split: the cheaper exchange first, the rest at the other one;
the response shows one order with the combined fills and average price. Try a price far from the market (rejected
`PRICE_BAND`) or an unknown symbol (rejected `NO_REFERENCE_PRICE`).

**Send orders** (all setups), PowerShell:
```powershell
'{"symbol":"INFY","side":"BUY","price":"1500.25","qty":100}' | curl.exe -s -X POST "http://127.0.0.1:8080/orders?wait=exchange" -H "Content-Type: application/json" --data-binary "@-"
curl.exe -s http://127.0.0.1:8080/orders/1                # order state
curl.exe -s -X DELETE http://127.0.0.1:8080/orders/1      # cancel
curl.exe -s http://127.0.0.1:8080/stats                   # latency per component, including the C++ OMS/SOR/gateway
```
cmd.exe:
```bat
curl -s -X POST "http://127.0.0.1:8080/orders?wait=exchange" -H "Content-Type: application/json" -d "{\"symbol\":\"INFY\",\"side\":\"BUY\",\"price\":\"1500.25\",\"qty\":100}"
```
The response includes `ackLatencyMicros`, the time spent in each component and hop. Setup A also serves
`/quotes/INFY` (the Java broker reads the C++ feed). Each C++ exchange serves its statistics as JSON:
`curl.exe -s http://127.0.0.1:9877/stats` (the same format as the Java simulator, so the console shows it).

**Options**
- `exchange.exe`: `--fix-port 9876`, `--idle spin|yield|backoff`, `--bot-rate N` (0 = off), `--no-md`,
  `--md-incremental host:port`, `--md-snapshot host:port`, `--snapshot-ms 1000`, `--preset b` (a second exchange on
  9886), `--stats-port 9877` (-1 = off), `--pin-cpu N`.
- `broker.exe`: `--order-entry-port 9100`, `--two-venues`, `--venue A|B`, `--exchange-host/--exchange-port`,
  `--sender/--target` (FIX CompIDs, single venue), `--no-md` (no price bands, no routing), `--price-band-bps 1000`,
  `--allow-no-reference`, `--max-qty`, `--max-notional`, `--max-orders-per-sec 1000`, `--idle`, `--pin-core N`,
  `--pin-gateway N`, `--pin-md N`.
- The broker needs a live price to accept orders (`NO_REFERENCE_PRICE` otherwise): run the exchange with its feed, or
  start the broker with `--no-md` or `--allow-no-reference`.
- On a 4-core laptop use `yield` or `backoff`: `spin` needs a free core for every spinning thread.

## Layout
```
common/include/tp/     spsc_ring.hpp  seqlock.hpp  hash_map.hpp  string_key_map.hpp  histogram.hpp  clock.hpp  idle.hpp
common/include/tp/net/ net.hpp (non-blocking TCP/UDP for Windows and POSIX)  mini_http.hpp (GET /stats)
common/include/tp/fix/ fix_session.hpp  fix_writer.hpp  fix_reader.hpp  fix_tags.hpp
exchange/engine/include/tp/engine/   order_book.hpp  level_bitset.hpp  types.hpp
exchange/md/include/tp/md/           md_messages.hpp (wire layout)  md_publisher.hpp  md_reader.hpp
exchange/sim/                        exchange.hpp  stats.hpp  order_flow_bot.hpp  instruments.hpp  main.cpp
broker/include/tp/broker/            broker.hpp  oms.hpp  sor.hpp  fix_gateway.hpp  order_entry.hpp  messages.hpp
                                     feed_handler.hpp  market_data.hpp  quote_board.hpp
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

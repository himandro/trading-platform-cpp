# Design

The goal is code a reader can follow in one sitting, built only from ideas that matter for latency. Every
component follows the same rules:

1. **One thread owns each piece of state.** Threads share data only by passing messages through lock-free
   single-producer/single-consumer rings. No locks anywhere.
2. **Nothing is allocated after start-up** on the hot path: pools and tables are sized up front.
3. **Flat arrays and indices instead of pointers and nodes**, so the CPU cache works for us.
4. **Calls resolved at compile time** (templates) instead of virtual functions on the hot path.

---

## 1. SpscRing: passing messages between threads (`common/include/tp/spsc_ring.hpp`)

```
 slots:  [ 0 ][ 1 ][ 2 ][ 3 ][ 4 ][ 5 ][ 6 ][ 7 ]          N = 8 (a power of two: index = counter & 7)
                 ▲ head = 1 (consumer)      ▲ tail = 6 (producer)
```
- `tail_` (written only by the producer) and `head_` (written only by the consumer) only grow.
  Empty when equal; full when `tail - head == N`.
- **Producer**: copy the item into `slots[tail & (N-1)]`, then store `tail + 1` with **release** order.
  **Consumer**: load `tail` with **acquire** order; if it moved, the item is fully visible. Release/acquire is the
  only synchronisation needed: no locks, no read-modify-write instructions.
- `tail_` and `head_` are on **different cache lines** (`alignas(64)`). Otherwise every write by one thread would
  invalidate the other thread's copy of the line ("false sharing").
- Each side keeps a **cached copy** of the other side's counter and re-reads the real one only when the ring looks
  full or empty, so most operations touch only the thread's own cache lines.

Compared with `std::mutex` + `std::deque` and with `condition_variable` (a sleeping consumer):
see `bench_handoff` and [PERFORMANCE.md](PERFORMANCE.md).

## 2. The order book (`exchange/engine/include/tp/engine/order_book.hpp`)

```
   bids (array indexed by price - min_price)          asks
   ┌─────┬──────────────────────────────┐            ┌─────┬───────────────┐
   │ 101 │ qty 15, count 2, head→o7→o9  │ ← best     │ 103 │ qty 4 → o2    │ ← best
   │ 100 │ (empty)                      │            │ 104 │ qty 20 → o5→o1│
   │  99 │ qty 8 → o3                   │            │ ... │               │
   └─────┴──────────────────────────────┘            └─────┴───────────────┘
   orders: [o0][o1][o2]...[oN]   one pre-allocated array; links are 32-bit indices
   id → index: open-addressing hash map
   non-empty levels: two-level bitset (finds the next best price after a level empties)
```

| Structure | Why |
|---|---|
| **Price ladder**: one array per side, indexed by `price - min_price`, holding the level's total quantity, order count and FIFO head/tail | Any price level in O(1), no tree, no hashing |
| **Order pool**: `std::vector<Order>` sized up front; a free list threaded through `Order::next` | No `new`/`delete` per order; 32-byte orders packed together |
| **Intrusive doubly linked FIFO per level** (prev/next indices inside `Order`) | Price-time priority; append and cancel in O(1) |
| **IdIndexMap**: order id → pool index, open addressing + linear probing, backward-shift delete | One multiply + usually one cache miss; no per-entry allocation (unlike `std::unordered_map`) |
| **LevelBitset**: one bit per level plus a summary bit per 64-bit word | After the best level empties, the next one is found by scanning a word or two with `countr_zero`, not by walking the ladder |
| **Listener as a template parameter** (`OrderBook<Listener>`) | Event callbacks are inlined; no virtual call per trade |

**Matching** (`match()`): while the incoming order's limit crosses the best opposite level, fill against that
level's FIFO from the front; fully filled makers go back to the pool; one `on_level_changed` per level touched.
Trades execute at the **maker's** price. Event order is the same as the Java engine:
`accepted` → per level: `trade`s, then that level's `level_changed` → the order's own level if it rests, or
`cancelled (UNFILLED)` for a MARKET/IOC remainder.

**Correctness**: `test_order_book_random.cpp` runs 40 × 3,000 random operations (all order types, cancels, amends,
duplicate ids) against `ReferenceBook`, a deliberately naive book on `std::map` + `std::deque`. After every
operation both must have emitted identical events and hold identical levels, and a book rebuilt only from
`on_level_changed` events must match too.

## 3. The exchange (`exchange/sim`)

```
 FIX/TCP ─▶ FixSession ─▶ Exchange::on_app_message ─▶ OrderBook (per symbol) ─▶ BookEvents
 (broker)   (framing,                                   │                         ├─▶ ExecutionReport (FIX)
            checksum, seq)                              │                         └─▶ MarketDataPublisher ─▶ UDP
 OrderFlowBot ──────────────────────────────────────────┘                             (one packet per order)
```
- **One thread does everything** (`Exchange::do_work()`): accept a connection, poll the FIX session, run the bot,
  send snapshots and heartbeats. Nothing is shared, so nothing is locked.
- **FixSession** is a port of the Java session (logon, heartbeats, test requests, sequence numbers, gap handling);
  it's a template on the transport and the application, so the tests run two sessions through in-memory pipes.
  `FixWriter` builds a message in a fixed buffer and writes `8=`, `9=` (body length) and `10=` (checksum) at the end;
  `FixReader` indexes the fields in place without copying.
- **Market data** is written field by field at the SBE schema's offsets (`md_messages.hpp`), byte-for-byte the same
  as the Java feed, so the Java feed handler, monitor and console read it unchanged.
- **Sockets** (`tp/net/net.hpp`) are non-blocking: `read()` returns what has arrived and never waits; TCP uses
  `TCP_NODELAY`; multicast goes out on loopback with TTL 1.
- **Statistics** (`stats.hpp`, `GET /stats`) never slow the matching thread: it counts into plain fields and every
  100 ms copies them into a `Seqlock<Sample>` (once a second also the engine-latency percentiles). A separate thread
  (`MiniHttpServer`) turns samples into per-second rates and the same JSON as the Java simulator.

## 4. The broker (`broker/`)

```
                       ┌──────────── core thread ─────────────┐        ┌─ gateway thread ─┐
 Java REST ─TCP/SBE─▶ OrderEntryServer ─▶ Oms ─▶ Sor ─SpscRing A─▶ FixGateway A ─FIX─▶ exchange A
 gateway   ◀──────── OrderUpdate ─────── Oms ◀─ Sor ◀─SpscRing A── FixGateway A ◀─────
                                                 Sor ─SpscRing B─▶ FixGateway B ─FIX─▶ exchange B
                                    ▲         ▲                    └──────────────────┘
                                    └ QuoteBoard ◀─ market-data thread: FeedHandler A, B ◀─UDP─ feeds A, B
```
- **Three threads.** The core thread does order entry, OMS and SOR (all order state has one owner, and OMS → SOR is a
  function call, not a hand-off); the gateway thread speaks FIX to every venue; the market-data thread reads the
  feeds. The core and gateway threads share only `SpscRing`s of plain structs (`ChildOrder`, `GatewayEvent`), one
  pair per venue; the market-data thread shares only the `QuoteBoard`.
- **Order entry speaks the Java broker's SBE messages** (`NewOrderRequest`, `CancelOrderRequest` in;
  `RequestAccepted`, `RequestRejected`, `OrderUpdate` out), length-prefixed on TCP. The Java side is the unchanged
  REST gateway plus `TcpOmsBridge` (`RemoteBrokerApp`), which moves the same bytes between its rings and the socket.
- **Market data** (`feed_handler.hpp`, `market_data.hpp`): one `FeedHandler` per venue rebuilds the L2 books from the
  incremental channel and recovers from gaps with snapshots (buffer, load the snapshot, replay `rptSeq > lastRptSeq`).
  Levels are sorted vectors, best first: books are shallow and changes cluster at the top.
- **QuoteBoard** (`quote_board.hpp`): top of book per (venue, symbol), one `Seqlock<Quote>` each. The market-data
  thread writes; the OMS and SOR read without locks and never see a torn quote. A venue whose feed is silent for 3 s
  is treated as down.
- **OMS** (`oms.hpp`): validation, idempotent retries by (account, clientOrderId), risk (max quantity, max notional,
  **price band** around the reference price = consolidated mid or last trade, orders per second per account), order
  state. Nothing is allocated per order: orders live in a vector indexed by order id (ids are sequential), and the
  two string-keyed lookups use `StringKeyMap` (keys copied into a flat open-addressing table, looked up with a
  `string_view`).
- **SOR** (`sor.hpp`): the OMS sends it parent orders; it splits them into child orders per venue from the live
  quotes (marketable part best price first, up to each venue's displayed size; the rest at the best venue or joining
  the best queue; FOK never split) and turns child reports back into one parent order (cumulative quantity, average
  price, acknowledged once, done when every child is done; a cancel cancels every open child). Parents and children
  live in pools reused through free lists, found by id with `IdIndexMap`.
- **Latency stamps**: every hop's timestamp travels in `OrderUpdate`, so the REST gateway's per-hop breakdown works
  across the two processes (Java's `System.nanoTime` and C++'s `steady_clock` read the same OS clock). The gateway
  sends a child's outbound stamps back with its first execution report (kept meanwhile in a fixed ring indexed by
  ClOrdID), and the parent takes the first answering child's stamps, so they can never arrive late.

## 5. Measuring

- `tp::rdtsc()` reads the CPU's time-stamp counter (a few ns, sub-ns resolution; `TscClock` converts to ns).
  `std::chrono::steady_clock` ticks only every ~100 ns on Windows: too coarse for single operations.
- `LatencyHistogram`: log-linear buckets (like HdrHistogram), ≤1.6% error at any magnitude, constant memory,
  no allocation while recording.
- `bench_engine` uses an exact copy of `java.util.Random`, so it replays **the same 10M-operation stream** as the
  Java `OrderBookBenchmark`: identical work, comparable numbers, and matching trade/cancel counts double as a
  cross-check that the two engines behave the same.

## 6. Build settings for speed

| Setting | Effect |
|---|---|
| `/O2 /Ob3` (MSVC), `-O3` (GCC/Clang) | full optimisation, aggressive inlining |
| `/GL` + `/LTCG`, `-flto` | link-time optimisation across files |
| `/arch:AVX2`, `-march=native` | use the CPU's full instruction set (`countr_zero` becomes one instruction) |
| exceptions only off the hot path | constructors may throw; matching never does |

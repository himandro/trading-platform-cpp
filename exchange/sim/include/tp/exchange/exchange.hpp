#pragma once
// Exchange: a local exchange for testing brokers. A port of the Java FixExchangeSimulator.
//
//   * Order entry: one FIX 4.4 session over TCP. NewOrderSingle (D), OrderCancelRequest (F),
//     OrderCancelReplaceRequest (G) -> ExecutionReport (8), OrderCancelReject (9).
//   * Matching: one OrderBook per instrument (INFY, TCS, RELIANCE; tick 0.01).
//   * Market data: L2 feed over UDP (incremental + snapshot channels), one packet per incoming order.
//   * Synthetic order flow from OrderFlowBot.
//   * GET /stats on a small HTTP port (its own thread) for the ops console, like the Java simulator.
//
// Everything runs on ONE thread: do_work() accepts a connection when none is active, polls the FIX session,
// runs the bot and sends snapshots and heartbeats. The order-book hot path is the C++ engine; the FIX
// bookkeeping around it (std::unordered_map, strings) favours clarity, as in the Java simulator.

#include "tp/engine/order_book.hpp"
#include "tp/exchange/instruments.hpp"
#include "tp/exchange/order_flow_bot.hpp"
#include "tp/exchange/stats.hpp"
#include "tp/fix/fix_session.hpp"
#include "tp/md/md_publisher.hpp"
#include "tp/net/net.hpp"

#include <cstdio>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace tp::exchange {

struct MarketDataConfig {
    std::string incremental_host = "239.100.1.1";
    std::uint16_t incremental_port = 30001;
    std::string snapshot_host = "239.100.1.2";
    std::uint16_t snapshot_port = 30002;
    std::int64_t snapshot_interval_ms = 1000;
    std::int64_t heartbeat_ms = 1000;
};

struct ExchangeConfig {
    std::uint16_t fix_port = 9876;                   // 0 = any free port
    fix::SessionConfig session{"EXCHANGE", "BROKER", 30, true, false};
    std::vector<InstrumentSpec> instruments = default_instruments();
    std::optional<MarketDataConfig> market_data = MarketDataConfig{}; // nullopt = no feed
    double bot_actions_per_second = 0;
    std::uint64_t bot_seed = 7;
    std::optional<std::uint16_t> stats_port;          // GET /stats for the ops console; nullopt = off, 0 = any port
};

class Exchange {
    struct Instrument; // forward declarations: defined in the private section
    struct BookEvents;

public:
    using Book = engine::OrderBook<BookEvents>;
    using Session = fix::FixSession<net::TcpConnection, Exchange>;

    explicit Exchange(ExchangeConfig cfg)
        : cfg_(std::move(cfg)), listener_("127.0.0.1", cfg_.fix_port), session_(cfg_.session, *this),
          bot_(cfg_.bot_actions_per_second, cfg_.bot_seed, [this] { return next_exchange_id_++; }, [this] { flush_md(); }) {
        if (cfg_.market_data) {
            const auto& m = *cfg_.market_data;
            inc_sink_ = std::make_unique<UdpSink>(m.incremental_host, m.incremental_port);
            snap_sink_ = std::make_unique<UdpSink>(m.snapshot_host, m.snapshot_port);
            md_ = std::make_unique<md::MarketDataPublisher>(*inc_sink_, *snap_sink_, m.heartbeat_ms);
            snapshot_interval_ns_ = m.snapshot_interval_ms * 1'000'000;
        }
        for (const auto& spec : cfg_.instruments) {
            auto inst = std::make_unique<Instrument>();
            inst->spec = spec;
            inst->events.ex = this;
            inst->events.inst = inst.get();
            inst->book = std::make_unique<Book>(MIN_TICKS, MAX_TICKS, 1 << 14, inst->events);
            bot_.add(inst->book.get(), spec.reference_price);
            instruments_.push_back(std::move(inst));
        }
        if (cfg_.stats_port) {
            std::vector<std::string> symbols;
            for (const auto& spec : cfg_.instruments) symbols.push_back(spec.symbol);
            stats_ = std::make_unique<ExchangeStats>(*cfg_.stats_port, symbols,
                std::vector<std::string>{"DISCONNECTED", "AWAITING_LOGON", "LOGON_SENT", "ACTIVE", "LOGOUT_SENT"},
                cfg_.bot_actions_per_second);
        }
    }

    Exchange(const Exchange&) = delete;
    Exchange& operator=(const Exchange&) = delete;

    // One pass of the duty cycle. Returns the amount of work done (0 = idle).
    int do_work() {
        int work = accept_if_disconnected();
        work += session_.poll();
        if (connection_.is_open() && session_.state() == fix::SessionState::Disconnected) connection_.close();
        const std::int64_t now = now_ns();
        work += bot_.do_work(now);
        if (md_) {
            if (now >= next_snapshot_ns_) {
                publish_snapshots();
                next_snapshot_ns_ = now + snapshot_interval_ns_;
                ++work;
            }
            if (md_->heartbeat_if_idle(now)) ++work;
        }
        if (stats_ && stats_->sample_due(now)) sample_stats(now);
        return work;
    }

    std::uint16_t fix_port() const { return listener_.port(); }
    const Session& session() const { return session_; }
    std::int64_t bot_actions() const { return bot_.actions(); }
    std::int64_t orders_in() const { return orders_in_; }
    std::int64_t trades() const { return trades_; }
    // The /stats port, or 0 if statistics are off.
    std::uint16_t stats_port() const { return stats_ ? stats_->port() : 0; }

    // The book of a symbol, for inspection from the exchange thread (or after stopping). nullptr if unknown.
    const Book* book(std::string_view symbol) const {
        for (const auto& i : instruments_) if (i->spec.symbol == symbol) return i->book.get();
        return nullptr;
    }

    // ---- FIX application callbacks (called by the session on this thread)

    void on_logon(Session&) { std::printf("[exchange] FIX session active\n"); }

    void on_disconnect(Session&, std::string_view reason) {
        std::printf("[exchange] FIX session ended: %.*s\n", static_cast<int>(reason.size()), reason.data());
    }

    void on_app_message(Session& s, const fix::FixReader& m) {
        inbound_ns_ = s.last_received_ns();
        ++fix_messages_;
        const std::int64_t start = now_ns();
        switch (m.msg_type()) {
            case 'D': on_new_order(m); break;
            case 'F': on_cancel(m); break;
            case 'G': on_replace(m); break;
            default: break; // unsupported: ignored
        }
        flush_md(); // everything this order caused goes out in one packet
        if (stats_) stats_->record_engine_ns(now_ns() - start); // book, matching, reports and market data
    }

private:
    struct SimOrder {
        std::int64_t exchange_id = 0, cl_ord_id = 0;
        std::string symbol;
        Instrument* inst = nullptr;
        engine::Side side = engine::Side::Buy;
        std::int64_t order_qty = 0, cum_qty = 0, notional_ticks = 0;
        std::int64_t pending_cl_ord_id = 0, pending_orig_cl_ord_id = 0; // a cancel/replace in progress
        bool done = false;
    };

    // Engine events of one instrument: market data for every level change and trade; execution reports for orders
    // that came in over FIX (bot orders have none).
    struct BookEvents : engine::MatchListener {
        Exchange* ex = nullptr;
        Instrument* inst = nullptr;
        void on_level_changed(engine::Side side, std::int64_t price, std::int64_t qty, std::int32_t count);
        void on_trade(std::int64_t taker, std::int64_t maker, engine::Side taker_side, std::int64_t price, std::int64_t qty,
                      std::int64_t taker_left, std::int64_t maker_left);
        void on_accepted(std::int64_t id, engine::Side, engine::OrderType, std::int64_t, std::int64_t);
        void on_rejected(std::int64_t id, engine::RejectReason reason);
        void on_cancelled(std::int64_t id, std::int64_t qty, engine::CancelReason reason);
        void on_modified(std::int64_t id, std::int64_t price, std::int64_t qty);
    };

    struct Instrument {
        InstrumentSpec spec;
        BookEvents events;
        std::unique_ptr<Book> book;
    };

    struct UdpSink : md::PacketSink {
        net::UdpSender sender;
        UdpSink(const std::string& host, std::uint16_t port) : sender(host, port) {}
        void send(const std::uint8_t* data, int len) override { sender.send(data, len); }
    };

    // ---- FIX in

    int accept_if_disconnected() {
        if (session_.state() != fix::SessionState::Disconnected) return 0;
        net::TcpConnection c = listener_.accept();
        if (!c.is_open()) return 0;
        connection_ = std::move(c);
        std::printf("[exchange] FIX connection accepted\n");
        session_.start(&connection_);
        return 1;
    }

    Instrument* instrument(std::string_view symbol) {
        for (auto& i : instruments_) if (i->spec.symbol == symbol) return i.get();
        return nullptr;
    }

    void on_new_order(const fix::FixReader& m) {
        ++orders_in_;
        SimOrder o;
        o.exchange_id = next_exchange_id_++;
        o.cl_ord_id = m.get_long(fix::tag::ClOrdID, 0);
        o.symbol = std::string(m.get(fix::tag::Symbol));
        o.inst = instrument(o.symbol);
        o.side = m.get_char(fix::tag::Side, '1') == '1' ? engine::Side::Buy : engine::Side::Sell;
        o.order_qty = m.get_decimal(fix::tag::OrderQty, 0, 0);
        if (!o.inst) {
            o.done = true;
            exec_report(o, '8', '8', 0, 0, 0, "unknown symbol " + o.symbol);
            return;
        }
        const char ord_type = m.get_char(fix::tag::OrdType, '2');
        const char tif = m.get_char(fix::tag::TimeInForce, '0');
        const engine::OrderType type = ord_type == '1' ? engine::OrderType::Market
                                     : tif == '3'      ? engine::OrderType::IOC
                                     : tif == '4'      ? engine::OrderType::FOK
                                                       : engine::OrderType::Limit;
        const std::int64_t price = m.get_decimal(fix::tag::Price, TICK_DECIMALS, 0);
        Instrument* inst = o.inst;
        const std::int64_t id = o.exchange_id;
        cl_to_exchange_[o.cl_ord_id] = id;
        orders_.emplace(id, std::move(o));
        inst->book->submit(id, orders_[id].side, type, price, orders_[id].order_qty);
    }

    void on_cancel(const fix::FixReader& m) {
        const std::int64_t cl = m.get_long(fix::tag::ClOrdID, 0), orig = m.get_long(fix::tag::OrigClOrdID, 0);
        SimOrder* o = live(orig);
        if (!o) return cancel_reject(cl, orig, nullptr, '1');
        o->pending_cl_ord_id = cl;
        o->pending_orig_cl_ord_id = orig;
        const std::int64_t id = o->exchange_id;
        if (!o->inst->book->cancel(id)) {
            SimOrder* still = find(id);
            if (still) still->pending_cl_ord_id = still->pending_orig_cl_ord_id = 0;
            cancel_reject(cl, orig, still, '1');
        }
    }

    void on_replace(const fix::FixReader& m) {
        const std::int64_t cl = m.get_long(fix::tag::ClOrdID, 0), orig = m.get_long(fix::tag::OrigClOrdID, 0);
        SimOrder* o = live(orig);
        const std::int64_t new_total = m.get_decimal(fix::tag::OrderQty, 0, 0);
        const std::int64_t price = m.get_decimal(fix::tag::Price, TICK_DECIMALS, 0);
        if (!o || new_total <= o->cum_qty) return cancel_reject(cl, orig, o, '2');
        const std::int64_t old_qty = o->order_qty, id = o->exchange_id;
        o->pending_cl_ord_id = cl;
        o->pending_orig_cl_ord_id = orig;
        o->order_qty = new_total; // set before modify(): on_modified reports it
        if (!o->inst->book->modify(id, price, new_total - o->cum_qty)) {
            if (SimOrder* still = find(id)) {
                still->order_qty = old_qty;
                still->pending_cl_ord_id = still->pending_orig_cl_ord_id = 0;
            }
            cancel_reject(cl, orig, find(id), '2');
        }
    }

    SimOrder* find(std::int64_t exchange_id) {
        const auto it = orders_.find(exchange_id);
        return it == orders_.end() ? nullptr : &it->second;
    }

    // The order this ClOrdID currently refers to, if it is still working.
    SimOrder* live(std::int64_t cl_ord_id) {
        const auto it = cl_to_exchange_.find(cl_ord_id);
        if (it == cl_to_exchange_.end()) return nullptr;
        SimOrder* o = find(it->second);
        return o && !o->done && o->cl_ord_id == cl_ord_id ? o : nullptr;
    }

    void fill(SimOrder* o, std::int64_t price_ticks, std::int64_t qty, std::int64_t remaining) {
        if (!o) return;
        o->cum_qty += qty;
        o->notional_ticks += price_ticks * qty;
        const bool filled = o->cum_qty >= o->order_qty;
        exec_report(*o, 'F', filled ? '2' : '1', qty, price_ticks, filled ? 0 : remaining, {});
        if (filled) forget(o);
    }

    void forget(SimOrder* o) {
        o->done = true;
        orders_.erase(o->exchange_id); // o is dangling after this line
    }

    // ---- FIX out

    void exec_report(const SimOrder& o, char exec_type, char status, std::int64_t last_qty, std::int64_t last_px_ticks,
                     std::int64_t leaves, const std::string& text) {
        if (!session_.active()) return;
        const bool pending = o.pending_cl_ord_id != 0 && (exec_type == '4' || exec_type == '5');
        auto& w = session_.begin('8');
        w.field(fix::tag::OrderID, o.exchange_id)
            .field(fix::tag::ExecID, next_exec_id_++)
            .field(fix::tag::ClOrdID, pending ? o.pending_cl_ord_id : o.cl_ord_id);
        if (pending) w.field(fix::tag::OrigClOrdID, o.pending_orig_cl_ord_id);
        w.field_char(fix::tag::ExecType, exec_type)
            .field_char(fix::tag::OrdStatus, status)
            .field(fix::tag::Symbol, o.symbol.empty() ? std::string_view("?") : std::string_view(o.symbol))
            .field_char(fix::tag::Side, o.side == engine::Side::Buy ? '1' : '2')
            .field(fix::tag::OrderQty, o.order_qty)
            .field(fix::tag::LastQty, last_qty)
            .decimal(fix::tag::LastPx, last_px_ticks, TICK_DECIMALS)
            .field(fix::tag::LeavesQty, leaves)
            .field(fix::tag::CumQty, o.cum_qty)
            .decimal(fix::tag::AvgPx, o.cum_qty == 0 ? 0 : o.notional_ticks * 100 / o.cum_qty, TICK_DECIMALS + 2)
            .timestamp(fix::tag::TransactTime, fix::epoch_millis())
            .field(fix::tag::ExchangeProcessingNanos, now_ns() - inbound_ns_);
        if (!text.empty()) w.field(fix::tag::Text, text);
        session_.send();
        ++fix_messages_;
    }

    void cancel_reject(std::int64_t cl, std::int64_t orig, const SimOrder* o, char response_to) {
        if (!session_.active()) return;
        auto& w = session_.begin('9');
        if (o) w.field(fix::tag::OrderID, o->exchange_id);
        else w.field(fix::tag::OrderID, std::string_view("NONE"));
        w.field(fix::tag::ClOrdID, cl)
            .field(fix::tag::OrigClOrdID, orig)
            .field_char(fix::tag::OrdStatus, !o ? '8' : (o->cum_qty > 0 ? '1' : '0'))
            .field_char(fix::tag::CxlRejResponseTo, response_to)
            .field(fix::tag::CxlRejReason, o ? 0 : 1); // 1 = unknown order, 0 = too late
        session_.send();
        ++fix_messages_;
    }

    // ---- market data

    void flush_md() {
        if (md_) md_->flush();
    }

    void publish_snapshots() {
        for (const auto& i : instruments_) {
            md_->instrument_definition(i->spec.security_id, i->spec.symbol, TICK_TO_PRICE, MIN_TICKS * TICK_TO_PRICE,
                                       MAX_TICKS * TICK_TO_PRICE);
            md_->snapshot(i->spec.security_id, *i->book, TICK_TO_PRICE, engine::Side::Buy, engine::Side::Sell);
        }
    }

    static std::uint64_t epoch_ns() { return md::epoch_nanos(); }

    // Every 100 ms: copy the counters for the stats thread (no formatting, no locks on this thread).
    void sample_stats(std::int64_t now) {
        ExchangeStats::Sample s;
        s.orders_in = orders_in_;
        s.fix_messages = fix_messages_;
        s.trades = trades_;
        s.cancels = cancels_;
        s.rejects = rejects_;
        s.md_packets = md_ ? static_cast<std::int64_t>(md_->packets_sent()) : 0;
        s.md_dropped = inc_sink_ ? static_cast<std::int64_t>(inc_sink_->sender.dropped() + snap_sink_->sender.dropped()) : 0;
        s.bot_actions = bot_.actions();
        for (std::size_t i = 0; i < instruments_.size() && i < ExchangeStats::MAX_SYMBOLS; ++i) {
            s.resting[i] = static_cast<std::int32_t>(instruments_[i]->book->resting_orders());
        }
        s.session_state = static_cast<std::int32_t>(session_.state());
        stats_->publish(s, now);
    }

    ExchangeConfig cfg_;
    net::TcpListener listener_;
    net::TcpConnection connection_;
    Session session_;
    std::vector<std::unique_ptr<Instrument>> instruments_;
    std::unordered_map<std::int64_t, SimOrder> orders_;          // by exchange order id (FIX orders only)
    std::unordered_map<std::int64_t, std::int64_t> cl_to_exchange_;
    std::unique_ptr<UdpSink> inc_sink_, snap_sink_;
    std::unique_ptr<md::MarketDataPublisher> md_;
    OrderFlowBot<Book> bot_;
    std::int64_t next_exchange_id_ = 1, next_exec_id_ = 1, next_trade_id_ = 1, orders_in_ = 0;
    std::int64_t inbound_ns_ = 0, snapshot_interval_ns_ = 0, next_snapshot_ns_ = 0;
    std::int64_t fix_messages_ = 0, trades_ = 0, cancels_ = 0, rejects_ = 0;
    std::unique_ptr<ExchangeStats> stats_; // last: its thread starts after everything else exists
};

// ---- BookEvents (needs the complete Exchange)

inline void Exchange::BookEvents::on_level_changed(engine::Side side, std::int64_t price, std::int64_t qty, std::int32_t count) {
    if (ex->md_) {
        ex->md_->level_update(inst->spec.security_id, side == engine::Side::Buy ? md::BookSide::Bid : md::BookSide::Ask,
                              price * TICK_TO_PRICE, static_cast<std::uint64_t>(qty), static_cast<std::uint32_t>(count), epoch_ns());
    }
}

inline void Exchange::BookEvents::on_trade(std::int64_t taker, std::int64_t maker, engine::Side taker_side, std::int64_t price,
                                           std::int64_t qty, std::int64_t taker_left, std::int64_t maker_left) {
    if (ex->md_) {
        ex->md_->trade(inst->spec.security_id, price * TICK_TO_PRICE, static_cast<std::uint64_t>(qty),
                       taker_side == engine::Side::Buy ? md::AggressorSide::Buy : md::AggressorSide::Sell,
                       static_cast<std::uint64_t>(ex->next_trade_id_++), epoch_ns());
    }
    ++ex->trades_;
    ex->fill(ex->find(maker), price, qty, maker_left);
    ex->fill(ex->find(taker), price, qty, taker_left);
}

inline void Exchange::BookEvents::on_accepted(std::int64_t id, engine::Side, engine::OrderType, std::int64_t, std::int64_t) {
    const SimOrder* o = ex->find(id);
    if (o && o->cum_qty == 0 && o->pending_cl_ord_id == 0) ex->exec_report(*o, '0', '0', 0, 0, o->order_qty, {});
}

inline const char* reject_text(engine::RejectReason r) {
    switch (r) {
        case engine::RejectReason::InvalidOrderId: return "INVALID_ORDER_ID";
        case engine::RejectReason::DuplicateOrderId: return "DUPLICATE_ORDER_ID";
        case engine::RejectReason::InvalidQuantity: return "INVALID_QUANTITY";
        case engine::RejectReason::InvalidPrice: return "INVALID_PRICE";
        case engine::RejectReason::FokNotFillable: return "FOK_NOT_FILLABLE";
        case engine::RejectReason::PostOnlyWouldCross: return "POST_ONLY_WOULD_CROSS";
    }
    return "REJECTED";
}

inline void Exchange::BookEvents::on_rejected(std::int64_t id, engine::RejectReason reason) {
    ++ex->rejects_;
    SimOrder* o = ex->find(id);
    if (!o) return;
    o->done = true;
    ex->exec_report(*o, '8', '8', 0, 0, 0, reject_text(reason));
    ex->forget(o);
}

inline void Exchange::BookEvents::on_cancelled(std::int64_t id, std::int64_t, engine::CancelReason reason) {
    ++ex->cancels_;
    SimOrder* o = ex->find(id);
    if (!o) return;
    o->done = true;
    ex->exec_report(*o, '4', '4', 0, 0, 0, reason == engine::CancelReason::Unfilled ? "unfilled remainder" : "");
    ex->forget(o);
}

inline void Exchange::BookEvents::on_modified(std::int64_t id, std::int64_t, std::int64_t qty) {
    SimOrder* o = ex->find(id);
    if (!o) return;
    ex->cl_to_exchange_[o->pending_cl_ord_id] = o->exchange_id;
    ex->exec_report(*o, '5', o->cum_qty > 0 ? '1' : '0', 0, 0, qty, {});
    o->cl_ord_id = o->pending_cl_ord_id;
    o->pending_cl_ord_id = o->pending_orig_cl_ord_id = 0;
}

} // namespace tp::exchange

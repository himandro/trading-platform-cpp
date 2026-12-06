#pragma once
// FixGateway: the broker's gateway thread. Takes child orders from the core thread, sends them to the exchange as FIX,
// and passes the exchange's execution reports back. Uses the project's own FixSession (initiator) over TCP, and
// reconnects every 2 seconds while the exchange is unreachable.
//
//   ChildOrder (ring) -> 35=D / 35=F  ->  exchange
//   exchange -> 35=8 / 35=9 -> GatewayEvent (ring)
//
// The order's outbound stamps (SOR in/out, gateway in/out) travel back with its first execution report, so the
// OMS always has them before computing the latency breakdown (no separate timing message, no race). They wait in a
// fixed ring indexed by ClOrdID (no allocation); an order unanswered for 65,536 newer orders just loses its stamps.

#include "tp/broker/messages.hpp"
#include "tp/broker/sor.hpp"
#include "tp/fix/fix_session.hpp"
#include "tp/net/net.hpp"

#include <cstdio>
#include <memory>
#include <string>
#include <vector>

namespace tp::broker {

struct GatewayConfig {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9876;
    std::string sender_comp_id = "BROKER";
    std::string target_comp_id = "EXCHANGE";
    int heartbeat_secs = 30;
};

class FixGateway {
public:
    using Session = fix::FixSession<net::TcpConnection, FixGateway>;

    FixGateway(GatewayConfig cfg, ToGateway& in, FromGateway& out)
        : cfg_(std::move(cfg)), in_(in), out_(out),
          session_(std::make_unique<Session>(fix::SessionConfig{cfg_.sender_comp_id, cfg_.target_comp_id, cfg_.heartbeat_secs, true, true}, *this)) {}

    int do_work() {
        int work = connect_if_needed();
        work += session_->poll();
        work += static_cast<int>(in_.drain([this](const ChildOrder& c) { send(c); }, 64));
        return work;
    }

    bool logged_on() const { return session_->active(); }

    // ---- FixSession callbacks

    void on_logon(Session&) { std::printf("[broker] FIX session to %s:%u is active\n", cfg_.host.c_str(), cfg_.port); }

    void on_disconnect(Session&, std::string_view why) {
        std::printf("[broker] FIX session ended: %.*s\n", static_cast<int>(why.size()), why.data());
    }

    void on_app_message(Session& s, const fix::FixReader& m) {
        const std::int64_t recv = s.last_received_ns();
        GatewayEvent e;
        switch (m.msg_type()) {
            case '8': {
                e.kind = GatewayEvent::ExecutionReport;
                e.cl_ord_id = m.get_long(fix::tag::ClOrdID, 0);
                e.orig_cl_ord_id = m.get_long(fix::tag::OrigClOrdID, 0);
                e.exec_type = m.get_char(fix::tag::ExecType, '?');
                e.ord_status = m.get_char(fix::tag::OrdStatus, '?');
                e.last_px = m.has(fix::tag::LastPx) ? m.get_decimal(fix::tag::LastPx, sbe::PRICE_SCALE, 0) : sbe::PRICE_NULL;
                e.last_qty = m.get_decimal(fix::tag::LastQty, 0, 0);
                e.leaves_qty = m.get_decimal(fix::tag::LeavesQty, 0, 0);
                e.cum_qty = m.get_decimal(fix::tag::CumQty, 0, 0);
                e.avg_px = m.get_decimal(fix::tag::AvgPx, sbe::PRICE_SCALE, sbe::PRICE_NULL);
                e.exchange_ns = m.get_long(fix::tag::ExchangeProcessingNanos, 0);
                if (Sent& slot = sent_[static_cast<std::size_t>(e.cl_ord_id) & (SENT_SLOTS - 1)]; slot.cl_ord_id == e.cl_ord_id) {
                    e.sor_in_ns = slot.sor_in; // first report: attach the stamps
                    e.sor_out_ns = slot.sor_out;
                    e.gw_in_ns = slot.gw_in;
                    e.gw_out_ns = slot.gw_out;
                    slot.cl_ord_id = 0;
                }
                break;
            }
            case '9':
                e.kind = GatewayEvent::CancelReject;
                e.cl_ord_id = m.get_long(fix::tag::ClOrdID, 0);
                e.orig_cl_ord_id = m.get_long(fix::tag::OrigClOrdID, 0);
                break;
            default:
                return;
        }
        e.recv_ns = recv;
        e.publish_ns = now_ns();
        out_.push(e);
    }

private:
    struct Sent {
        std::int64_t cl_ord_id = 0, sor_in = 0, sor_out = 0, gw_in = 0, gw_out = 0;
    };
    static constexpr std::size_t SENT_SLOTS = 65'536;

    int connect_if_needed() {
        if (session_->state() != fix::SessionState::Disconnected) return 0;
        const std::int64_t now = now_ns();
        if (now < next_connect_ns_) return 0;
        next_connect_ns_ = now + 2'000'000'000;
        try {
            conn_ = net::TcpConnection::connect(cfg_.host, cfg_.port);
        } catch (const std::exception&) {
            return 0; // exchange not up yet: try again in 2 s
        }
        session_->start(&conn_); // sends Logon
        return 1;
    }

    void send(const ChildOrder& c) {
        const std::int64_t gw_in = now_ns();
        if (!session_->active()) { // can't send: tell the OMS, which rejects the order
            GatewayEvent e;
            e.kind = GatewayEvent::NotSent;
            e.cl_ord_id = c.cl_ord_id;
            out_.push(e);
            return;
        }
        auto& w = session_->begin(c.kind == ChildOrder::New ? 'D' : 'F');
        w.field(fix::tag::ClOrdID, c.cl_ord_id);
        if (c.kind == ChildOrder::Cancel) w.field(fix::tag::OrigClOrdID, c.orig_cl_ord_id);
        if (c.kind == ChildOrder::New && c.account[0]) w.field(fix::tag::Account, view(c.account));
        w.field(fix::tag::Symbol, view(c.symbol))
            .field_char(fix::tag::Side, static_cast<char>('0' + c.side))
            .field(fix::tag::OrderQty, c.qty)
            .timestamp(fix::tag::TransactTime, fix::epoch_millis());
        if (c.kind == ChildOrder::New) {
            w.field_char(fix::tag::OrdType, static_cast<char>('0' + c.ord_type));
            if (c.price != sbe::PRICE_NULL) w.decimal(fix::tag::Price, c.price, sbe::PRICE_SCALE);
            w.field_char(fix::tag::TimeInForce, static_cast<char>('0' + c.tif));
        }
        session_->send();
        if (c.kind == ChildOrder::New) {
            sent_[static_cast<std::size_t>(c.cl_ord_id) & (SENT_SLOTS - 1)] = {c.cl_ord_id, c.sor_in_ns, c.sor_out_ns, gw_in, now_ns()};
        }
    }

    GatewayConfig cfg_;
    ToGateway& in_;
    FromGateway& out_;
    net::TcpConnection conn_;
    std::unique_ptr<Session> session_;
    std::vector<Sent> sent_ = std::vector<Sent>(SENT_SLOTS); // orders sent, waiting for their first report
    std::int64_t next_connect_ns_ = 0;
};

} // namespace tp::broker

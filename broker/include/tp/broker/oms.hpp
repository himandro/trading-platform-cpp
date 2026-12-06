#pragma once
// Oms + Sor: the broker's core thread. A port of the Java OmsAgent and SorAgent (single venue).
//
// OMS: validates client requests, de-duplicates retries by (account, clientOrderId), applies pre-trade risk
//      (max quantity, max notional, order rate per account), owns every order's state, and turns the exchange's
//      execution reports into OrderUpdates for the REST gateway.
// SOR: one venue, so every order goes unchanged to the FIX gateway; it stamps its in/out times for the latency
//      breakdown. This is where venue selection goes (phase 4).
//
// Everything here runs on one thread. Order state lives in std::unordered_map: allocation per *order*, never per
// message; simple and clear (the matching-engine style pools would be the next step).

#include "tp/broker/messages.hpp"
#include "tp/broker/order_entry_messages.hpp"
#include "tp/clock.hpp"
#include "tp/spsc_ring.hpp"

#include <string>
#include <unordered_map>

namespace tp::broker {

using ToGateway = SpscRing<ChildOrder, 4096>;
using FromGateway = SpscRing<GatewayEvent, 4096>;

struct RiskLimits {
    std::int64_t max_order_qty = 1'000'000;
    std::int64_t max_order_notional = 100'000'000; // price * qty, in currency units
    int max_orders_per_second = 0;                 // per account, 0 = off
};

class Sor {
public:
    explicit Sor(ToGateway& out) : out_(out) {}

    void route(ChildOrder c) {
        c.sor_in_ns = now_ns();
        // (venue selection and order splitting would go here)
        c.sor_out_ns = now_ns();
        out_.push(c); // spins if the gateway is 4,096 orders behind (back-pressure)
        ++routed_;
    }

    std::int64_t routed() const { return routed_; }

private:
    ToGateway& out_;
    std::int64_t routed_ = 0;
};

// Reply: anything with bool send(const std::uint8_t* msg, int len) (the order-entry connection, or a test capture)
template <typename Reply>
class Oms {
public:
    Oms(RiskLimits limits, Sor& sor, Reply& reply) : limits_(limits), sor_(sor), reply_(reply) {}

    // ---- client requests

    void on_new_order(const sbe::NewOrderRequestMsg& r) {
        const std::int64_t now = now_ns();
        const bool limit = r.ord_type == sbe::TYPE_LIMIT;
        const bool valid_side = r.side == sbe::SIDE_BUY || r.side == sbe::SIDE_SELL;
        const bool valid_type = r.ord_type == sbe::TYPE_MARKET || limit;
        const bool valid_tif = r.tif == sbe::TIF_DAY || r.tif == sbe::TIF_GTC || r.tif == sbe::TIF_IOC || r.tif == sbe::TIF_FOK;
        if (!valid_side || !valid_type || !valid_tif || r.qty == 0 || r.symbol.empty() || r.account.empty() ||
            (limit && (r.price == sbe::PRICE_NULL || r.price <= 0))) {
            return reject(r.request_id, sbe::RejectReason::InvalidOrder);
        }
        // idempotency: (account, clientOrderId) identifies a client order across retries
        std::string key;
        key.reserve(r.account.size() + 1 + r.client_order_id.size());
        key.append(r.account).append(1, '|').append(r.client_order_id);
        if (const auto it = by_client_key_.find(key); it != by_client_key_.end()) return accept(r.request_id, it->second, true);

        const auto qty = static_cast<std::int64_t>(r.qty);
        if (qty > limits_.max_order_qty || (limit && exceeds_notional(r.price, qty))) {
            return reject(r.request_id, sbe::RejectReason::RiskLimit);
        }
        if (over_rate_limit(r.account, now)) return reject(r.request_id, sbe::RejectReason::RateLimit);

        Order& o = orders_[next_id_];
        o.id = next_id_++;
        o.side = r.side;
        o.price = limit ? r.price : sbe::PRICE_NULL;
        o.qty = qty;
        o.leaves = qty;
        o.status = sbe::STATUS_PENDING_NEW;
        copy_chars(o.symbol, r.symbol);
        o.origin_ns = r.origin_nanos;
        o.rest_out_ns = r.rest_out_nanos;
        o.oms_request_ns = now;
        by_client_key_.emplace(std::move(key), o.id);

        ChildOrder c; // route first (the latency-critical path), then acknowledge the client
        c.kind = ChildOrder::New;
        c.cl_ord_id = o.id;
        c.side = r.side;
        c.ord_type = r.ord_type;
        c.tif = r.tif;
        c.price = o.price;
        c.qty = qty;
        copy_chars(c.symbol, r.symbol);
        copy_chars(c.account, r.account);
        o.oms_route_ns = now_ns(); // stamped before the hand-off: the SOR runs inside route() on this thread
        sor_.route(c);
        accept(r.request_id, o.id, false);
    }

    void on_cancel(std::uint64_t request_id, std::uint64_t order_id) {
        const auto it = orders_.find(static_cast<std::int64_t>(order_id));
        if (it == orders_.end() || terminal(it->second.status)) return reject(request_id, sbe::RejectReason::UnknownOrder);
        Order& o = it->second;
        const std::int64_t cancel_id = next_id_++; // same id space as orders, so ClOrdIDs never collide
        cancel_ids_[cancel_id] = o.id;
        ChildOrder c;
        c.kind = ChildOrder::Cancel;
        c.cl_ord_id = cancel_id;
        c.orig_cl_ord_id = o.id;
        c.side = o.side;
        c.qty = o.qty;
        std::memcpy(c.symbol, o.symbol, sizeof c.symbol);
        sor_.route(c);
        accept(request_id, static_cast<std::uint64_t>(o.id), false);
    }

    // ---- exchange events (from the gateway thread)

    void on_gateway_event(const GatewayEvent& e) {
        const std::int64_t in_ns = now_ns();
        Order* o = find(e.cl_ord_id);
        if (!o) return; // not ours (or a cancel reject for something unknown)
        switch (e.kind) {
            case GatewayEvent::ExecutionReport:
                if (e.gw_in_ns != 0 && o->gw_in_ns == 0) { // the order's outbound stamps, sent with its first report
                    o->sor_in_ns = e.sor_in_ns;
                    o->sor_out_ns = e.sor_out_ns;
                    o->gw_in_ns = e.gw_in_ns;
                    o->gw_out_ns = e.gw_out_ns;
                }
                o->status = e.ord_status;
                o->cum = e.cum_qty;
                o->leaves = e.leaves_qty;
                if (e.avg_px != sbe::PRICE_NULL) o->avg_px = e.avg_px;
                publish(*o, e.exec_type, e.last_qty, e.last_px, e.recv_ns, e.publish_ns, e.exchange_ns, in_ns);
                break;
            case GatewayEvent::NotSent: // the gateway couldn't send it (not logged on)
                o->status = sbe::STATUS_REJECTED;
                o->leaves = 0;
                publish(*o, sbe::STATUS_REJECTED, 0, 0, in_ns, 0, 0, in_ns);
                break;
            case GatewayEvent::CancelReject:
                break; // the order keeps its state; its own fill/cancel report arrives anyway
        }
    }

    std::size_t order_count() const { return orders_.size(); }

private:
    struct Order {
        std::int64_t id = 0, price = 0, qty = 0, cum = 0, leaves = 0, avg_px = 0;
        std::uint8_t side = 0;
        char status = sbe::STATUS_PENDING_NEW;
        char symbol[12]{};
        std::int64_t origin_ns = 0, rest_out_ns = 0, oms_request_ns = 0, oms_route_ns = 0;
        std::int64_t sor_in_ns = 0, sor_out_ns = 0, gw_in_ns = 0, gw_out_ns = 0;
    };

    static bool terminal(char s) {
        return s == sbe::STATUS_FILLED || s == sbe::STATUS_CANCELED || s == sbe::STATUS_REJECTED;
    }

    Order* find(std::int64_t cl_ord_id) {
        auto it = orders_.find(cl_ord_id);
        if (it != orders_.end()) return &it->second;
        const auto c = cancel_ids_.find(cl_ord_id); // reports for a cancel carry the cancel's ClOrdID
        if (c == cancel_ids_.end()) return nullptr;
        it = orders_.find(c->second);
        return it == orders_.end() ? nullptr : &it->second;
    }

    // price * qty / 10^6 > max notional, without overflowing
    bool exceeds_notional(std::int64_t price, std::int64_t qty) const {
        if (qty > 0 && price > INT64_MAX / qty) return true;
        return price * qty / 1'000'000 > limits_.max_order_notional;
    }

    bool over_rate_limit(std::string_view account, std::int64_t now) {
        if (limits_.max_orders_per_second <= 0) return false;
        auto& w = rate_windows_[std::string(account)];
        if (now - w.start >= 1'000'000'000) {
            w.start = now;
            w.count = 0;
        }
        return ++w.count > limits_.max_orders_per_second;
    }

    void accept(std::uint64_t request_id, std::int64_t order_id, bool duplicate) {
        std::uint8_t buf[64];
        reply_.send(buf, sbe::write_accepted(buf, request_id, static_cast<std::uint64_t>(order_id), duplicate));
    }

    void reject(std::uint64_t request_id, sbe::RejectReason why) {
        std::uint8_t buf[64];
        reply_.send(buf, sbe::write_rejected(buf, request_id, why));
    }

    void publish(const Order& o, char exec_type, std::int64_t last_qty, std::int64_t last_px, std::int64_t gw_recv,
                 std::int64_t gw_publish, std::int64_t exchange_ns, std::int64_t update_in) {
        sbe::OrderUpdateMsg u;
        u.order_id = static_cast<std::uint64_t>(o.id);
        u.last_px = last_px;
        u.last_qty = static_cast<std::uint64_t>(last_qty);
        u.cum_qty = static_cast<std::uint64_t>(o.cum);
        u.leaves_qty = static_cast<std::uint64_t>(o.leaves);
        u.avg_px = o.avg_px;
        u.ord_status = o.status;
        u.exec_type = exec_type;
        u.origin_nanos = o.origin_ns;
        u.rest_out_nanos = o.rest_out_ns;
        u.oms_request_nanos = o.oms_request_ns;
        u.oms_route_nanos = o.oms_route_ns;
        u.sor_in_nanos = o.sor_in_ns;
        u.sor_out_nanos = o.sor_out_ns;
        u.gateway_in_nanos = o.gw_in_ns;
        u.gateway_out_nanos = o.gw_out_ns;
        u.gateway_recv_nanos = gw_recv;
        u.gateway_publish_nanos = gw_publish;
        u.exchange_processing_nanos = exchange_ns;
        u.oms_update_in_nanos = update_in;
        u.oms_update_nanos = now_ns();
        std::uint8_t buf[256];
        reply_.send(buf, sbe::write_update(buf, u));
    }

    struct RateWindow {
        std::int64_t start = 0;
        int count = 0;
    };

    RiskLimits limits_;
    Sor& sor_;
    Reply& reply_;
    std::unordered_map<std::int64_t, Order> orders_;
    std::unordered_map<std::string, std::int64_t> by_client_key_;
    std::unordered_map<std::int64_t, std::int64_t> cancel_ids_; // cancel ClOrdID -> order id
    std::unordered_map<std::string, RateWindow> rate_windows_;
    std::int64_t next_id_ = 1;
};

} // namespace tp::broker

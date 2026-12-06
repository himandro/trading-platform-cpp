#pragma once
// Oms: the broker's order management system, on the core thread together with the Sor. A port of the Java OmsAgent.
//
//   client request ──▶ Oms: validate, de-duplicate retries, pre-trade risk ──▶ Sor (parent order / cancel)
//   Sor parent events ──▶ Oms: order state ──▶ OrderUpdate to the client (the Java REST gateway)
//
// Pre-trade risk, in order: field validation, idempotency by (account, clientOrderId), max quantity, max notional,
// price band against the live reference price (QuoteBoard, when market data is configured), and an order-rate
// limit per account.
//
// Memory, nothing allocated per order until the pre-sized tables (65,536 orders by default) have to grow:
//   * orders live in a vector indexed by order id (ids are sequential), reserved up front;
//   * (account|clientOrderId) -> order id and account -> rate window are StringKeyMaps (flat arrays, no strings);
//   * replies are encoded into stack buffers.

#include "tp/broker/messages.hpp"
#include "tp/broker/order_entry_messages.hpp"
#include "tp/broker/quote_board.hpp"
#include "tp/broker/sor.hpp"
#include "tp/clock.hpp"
#include "tp/string_key_map.hpp"

#include <cstdlib>
#include <vector>

namespace tp::broker {

struct RiskLimits {
    std::int64_t max_order_qty = 1'000'000;
    std::int64_t max_order_notional = 100'000'000; // price * qty, in currency units
    int price_band_bps = 1'000;                    // max distance of a limit price from the reference price; 0 = off
    bool require_reference_price = true;           // with market data: reject when no venue has a live price
    int max_orders_per_second = 1'000;             // per account, 0 = off
};

// Reply: anything with bool send(const std::uint8_t* msg, int len) (the order-entry connection, or a test capture)
template <typename Reply>
class Oms {
public:
    // quotes: live top of book for price bands, or nullptr without market data (no price checks).
    Oms(RiskLimits limits, Sor& sor, Reply& reply, const QuoteBoard* quotes = nullptr, std::size_t expected_orders = 65'536)
        : limits_(limits), sor_(sor), reply_(reply), quotes_(quotes), by_client_key_(expected_orders), rate_windows_(256) {
        orders_.reserve(expected_orders);
    }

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
        char key_buf[12 + 1 + 24];
        const std::size_t key_len = r.account.size() + 1 + r.client_order_id.size();
        std::memcpy(key_buf, r.account.data(), r.account.size());
        key_buf[r.account.size()] = '|';
        std::memcpy(key_buf + r.account.size() + 1, r.client_order_id.data(), r.client_order_id.size());
        const std::string_view key(key_buf, key_len);
        if (const std::int64_t* existing = by_client_key_.find(key)) return accept(r.request_id, *existing, true);

        const auto qty = static_cast<std::int64_t>(r.qty);
        if (qty > limits_.max_order_qty || (limit && exceeds_notional(r.price, qty))) {
            return risk_reject(r.request_id, sbe::RejectReason::RiskLimit);
        }
        if (const auto why = check_price(r.symbol, limit, r.price, now); why != sbe::RejectReason{}) return risk_reject(r.request_id, why);
        if (over_rate_limit(r.account, now)) return risk_reject(r.request_id, sbe::RejectReason::RateLimit);

        const std::int64_t id = static_cast<std::int64_t>(orders_.size()) + 1; // ids are sequential: index = id - 1
        Order& o = orders_.emplace_back();
        o.id = id;
        o.side = r.side;
        o.price = limit ? r.price : sbe::PRICE_NULL;
        o.qty = qty;
        o.leaves = qty;
        o.status = sbe::STATUS_PENDING_NEW;
        copy_chars(o.symbol, r.symbol);
        o.origin_ns = r.origin_nanos;
        o.rest_out_ns = r.rest_out_nanos;
        o.oms_request_ns = now;
        bool inserted;
        by_client_key_.get_or_insert(key, inserted) = id;

        ChildOrder p; // route first (the latency-critical path), then acknowledge the client
        p.kind = ChildOrder::New;
        p.cl_ord_id = id;
        p.side = r.side;
        p.ord_type = r.ord_type;
        p.tif = r.tif;
        p.price = o.price;
        p.qty = qty;
        copy_chars(p.symbol, r.symbol);
        copy_chars(p.account, r.account);
        o.oms_route_ns = now_ns(); // stamped before the hand-off: the SOR runs inside new_order() on this thread
        sor_.new_order(p);
        accept(r.request_id, id, false);
    }

    void on_cancel(std::uint64_t request_id, std::uint64_t order_id) {
        Order* o = find(static_cast<std::int64_t>(order_id));
        if (!o || terminal(o->status)) return reject(request_id, sbe::RejectReason::UnknownOrder);
        sor_.cancel(o->id); // cancels every open child at its venue
        accept(request_id, o->id, false);
    }

    // ---- parent events from the SOR

    void on_gateway_event(const GatewayEvent& e) {
        const std::int64_t in_ns = now_ns();
        Order* o = find(e.cl_ord_id);
        if (!o) return;
        switch (e.kind) {
            case GatewayEvent::ExecutionReport:
                if (e.gw_in_ns != 0 && o->gw_in_ns == 0) { // the outbound stamps, sent with the first report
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
            case GatewayEvent::NotSent: // no venue could take it (gateways not logged on)
                o->status = sbe::STATUS_REJECTED;
                o->leaves = 0;
                publish(*o, sbe::STATUS_REJECTED, 0, 0, in_ns, 0, 0, in_ns);
                break;
            case GatewayEvent::CancelReject:
                break;
        }
    }

    std::size_t order_count() const { return orders_.size(); }
    std::int64_t risk_rejects() const { return risk_rejects_; }

private:
    struct Order {
        std::int64_t id = 0, price = 0, qty = 0, cum = 0, leaves = 0, avg_px = 0;
        std::uint8_t side = 0;
        char status = sbe::STATUS_PENDING_NEW;
        char symbol[12]{};
        std::int64_t origin_ns = 0, rest_out_ns = 0, oms_request_ns = 0, oms_route_ns = 0;
        std::int64_t sor_in_ns = 0, sor_out_ns = 0, gw_in_ns = 0, gw_out_ns = 0;
    };

    struct RateWindow {
        std::int64_t start = 0;
        int count = 0;
    };

    static bool terminal(char s) {
        return s == sbe::STATUS_FILLED || s == sbe::STATUS_CANCELED || s == sbe::STATUS_REJECTED;
    }

    Order* find(std::int64_t id) {
        return id >= 1 && id <= static_cast<std::int64_t>(orders_.size()) ? &orders_[static_cast<std::size_t>(id - 1)] : nullptr;
    }

    // price * qty / 10^6 > max notional, without overflowing
    bool exceeds_notional(std::int64_t price, std::int64_t qty) const {
        if (qty > 0 && price > INT64_MAX / qty) return true;
        return price * qty / 1'000'000 > limits_.max_order_notional;
    }

    // Price band against the reference price (consolidated mid, else last trade). RejectReason{} = passed.
    sbe::RejectReason check_price(std::string_view symbol, bool limit, std::int64_t price, std::int64_t now) const {
        if (!quotes_) return {};
        const std::int64_t ref = quotes_->reference_price(quotes_->symbol_index(symbol), now);
        if (ref == NO_PRICE || ref <= 0) {
            return limits_.require_reference_price || !limit ? sbe::RejectReason::NoReferencePrice : sbe::RejectReason{};
        }
        if (!limit || limits_.price_band_bps <= 0) return {};
        const std::int64_t band = ref > INT64_MAX / limits_.price_band_bps ? INT64_MAX : ref * limits_.price_band_bps / 10'000;
        const std::int64_t distance = price > ref ? price - ref : ref - price;
        return distance > band ? sbe::RejectReason::PriceBand : sbe::RejectReason{};
    }

    // At most max_orders_per_second new orders per account in each 1-second window.
    bool over_rate_limit(std::string_view account, std::int64_t now) {
        if (limits_.max_orders_per_second <= 0) return false;
        bool inserted;
        RateWindow& w = rate_windows_.get_or_insert(account, inserted);
        if (inserted || now - w.start >= 1'000'000'000) {
            w.start = now;
            w.count = 0;
        }
        return ++w.count > limits_.max_orders_per_second;
    }

    void risk_reject(std::uint64_t request_id, sbe::RejectReason why) {
        ++risk_rejects_;
        reject(request_id, why);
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

    RiskLimits limits_;
    Sor& sor_;
    Reply& reply_;
    const QuoteBoard* quotes_;
    std::vector<Order> orders_;                           // orders_[id - 1]
    StringKeyMap<std::int64_t> by_client_key_;            // "account|clientOrderId" -> order id
    StringKeyMap<RateWindow, 12> rate_windows_;           // account -> window
    std::int64_t risk_rejects_ = 0;
};

} // namespace tp::broker

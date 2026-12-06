#pragma once
// Sor: smart order router across up to 4 venues. A port of the Java SorAgent; runs on the core thread with the OMS.
//
//   OMS ──parent order / cancel──▶ Sor ──child orders / child cancels──▶ venue A gateway (ring)
//                                   │                                  ▶ venue B gateway (ring)
//   OMS ◀──parent events (emit)──── Sor ◀──child execution reports────── gateways (rings)
//
// Routing (per parent order, from the QuoteBoard's live top of book of every venue):
//   1. Marketable part: take the venues whose best price the order can trade at, best price first, and give each
//      up to the quantity shown at its top of book.
//   2. The rest goes to the best-priced venue if the order is marketable there; otherwise it rests where the same
//      side's best price is (join the best queue); without any price, at the first venue.
//   3. FOK orders are never split: the whole order goes to the best venue.
// Without market data, or with one venue, every order goes unchanged to the first venue.
//
// Aggregation: the OMS only knows the parent. Child fills become parent fills (cumulative quantity, average price
// across venues); the parent is acknowledged with its first child; it is done when every child is done. A cancel
// cancels every open child. Each child's first report carries its outbound latency stamps (see FixGateway); the
// parent takes the stamps of the first child that answers.
//
// Memory: parents and children live in pools (vectors reused through free lists), found by id with IdIndexMap.
// Nothing is allocated per order once the pools have grown to the number of open orders.

#include "tp/broker/messages.hpp"
#include "tp/broker/order_entry_messages.hpp"
#include "tp/broker/quote_board.hpp"
#include "tp/clock.hpp"
#include "tp/hash_map.hpp"
#include "tp/spsc_ring.hpp"

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tp::broker {

using ToGateway = SpscRing<ChildOrder, 4096>;
using FromGateway = SpscRing<GatewayEvent, 4096>;

class Sor {
public:
    static constexpr int MAX_VENUES = QuoteBoard::MAX_VENUES;

    // venues: one ring per venue gateway, in QuoteBoard venue order. quotes: live quotes, or nullptr (no routing).
    Sor(std::vector<ToGateway*> venues, const QuoteBoard* quotes, std::size_t expected_open_orders = 65'536)
        : venues_(std::move(venues)), quotes_(quotes), parent_index_(expected_open_orders), child_index_(expected_open_orders * 2) {
        if (venues_.empty() || venues_.size() > MAX_VENUES) throw std::invalid_argument("1..4 venues");
        parents_.reserve(expected_open_orders);
        children_.reserve(expected_open_orders);
    }

    int venue_count() const noexcept { return static_cast<int>(venues_.size()); }

    // ---- from the OMS

    // A new parent order: p.cl_ord_id is the OMS order id; price/qty/side/type/tif/symbol/account as validated.
    void new_order(const ChildOrder& p) {
        const std::int64_t in_ns = now_ns();
        const std::int32_t pi = alloc(parents_, free_parents_);
        Parent& parent = parents_[pi];
        parent = Parent{};
        parent.order = p;
        parent_index_.put(p.cl_ord_id, pi);
        ++parent_orders_;

        std::int64_t alloc_qty[MAX_VENUES]{};
        route(parent.order, alloc_qty);
        int used = 0;
        for (int v = 0; v < venue_count(); ++v) {
            if (alloc_qty[v] > 0) {
                send_child(pi, v, alloc_qty[v], in_ns);
                ++used;
            }
        }
        if (used > 1) ++split_orders_;
    }

    // Cancels every open child of a parent. Nothing happens if the parent is unknown or done.
    void cancel(std::int64_t parent_id) {
        const std::int32_t pi = parent_index_.get(parent_id);
        if (pi == IdIndexMap::MISSING) return;
        Parent& p = parents_[pi];
        for (int k = 0; k < p.n_children; ++k) {
            Child& c = children_[p.children[k]];
            if (c.done || c.cancel_sent) continue;
            c.cancel_sent = true;
            if (c.cancel_id == 0) {
                c.cancel_id = next_child_id_++;
                child_index_.put(c.cancel_id, p.children[k]);
            }
            ChildOrder m;
            m.kind = ChildOrder::Cancel;
            m.cl_ord_id = c.cancel_id;
            m.orig_cl_ord_id = c.id;
            m.side = p.order.side;
            m.qty = c.qty;
            std::memcpy(m.symbol, p.order.symbol, sizeof m.symbol);
            venues_[static_cast<std::size_t>(c.venue)]->push(m);
        }
    }

    // ---- from the gateways

    // A child event from a venue's gateway. Calls emit(const GatewayEvent&) with the parent's event, if any:
    // an ExecutionReport for the parent (cl_ord_id = parent id, cumulative fields) or NotSent (nothing worked).
    template <typename Emit>
    void on_gateway_event(const GatewayEvent& e, Emit&& emit) {
        const std::int32_t ci = child_index_.get(e.cl_ord_id);
        if (ci == IdIndexMap::MISSING) return; // unknown, or its parent is already finished
        Child& c = children_[ci];
        if (c.done) return;
        Parent& p = parents_[c.parent];
        if (e.gw_in_ns != 0 && !p.has_stamps) { // the parent's latency breakdown follows its first answering child
            p.has_stamps = true;
            p.sor_in_ns = e.sor_in_ns;
            p.sor_out_ns = e.sor_out_ns;
            p.gw_in_ns = e.gw_in_ns;
            p.gw_out_ns = e.gw_out_ns;
        }
        switch (e.kind) {
            case GatewayEvent::CancelReject: return; // too late: the child's fill or cancel report comes anyway
            case GatewayEvent::NotSent:
                if (e.cl_ord_id == c.cancel_id) { // the cancel couldn't be sent: allow another try
                    c.cancel_sent = false;
                    return;
                }
                c.done = c.rejected = true;
                return finish_if_done(c.parent, &e, emit, /*not_sent=*/true);
            case GatewayEvent::ExecutionReport: break;
        }
        switch (e.exec_type) {
            case '0': // child accepted: the parent is acknowledged with its first child
                if (!p.acked && !p.done) {
                    p.acked = true;
                    parent_report(c.parent, '0', 0, sbe::PRICE_NULL, e, emit);
                }
                return;
            case 'F': { // child fill
                c.cum += e.last_qty;
                if (e.ord_status == sbe::STATUS_FILLED || c.cum >= c.qty) c.done = true;
                p.cum += e.last_qty;
                p.notional += e.last_px * e.last_qty;
                p.acked = true;
                stats_[c.venue].filled_qty += e.last_qty;
                if (p.cum >= p.order.qty) p.done = true;
                parent_report(c.parent, 'F', e.last_qty, e.last_px, e, emit);
                return finish_if_done(c.parent, &e, emit, false); // other children may already be done
            }
            case '4':
            case 'C': // child cancelled or expired
                c.done = true;
                return finish_if_done(c.parent, &e, emit, false);
            case '8': // child rejected
                c.done = c.rejected = true;
                return finish_if_done(c.parent, &e, emit, false);
            default: return; // '5' replaced etc.: not used
        }
    }

    // ---- statistics (core thread)

    struct VenueStats {
        std::int64_t child_orders = 0, child_qty = 0, filled_qty = 0;
    };
    std::int64_t parent_orders() const noexcept { return parent_orders_; }
    std::int64_t split_orders() const noexcept { return split_orders_; }
    const VenueStats& venue_stats(int v) const noexcept { return stats_[v]; }
    std::size_t open_parents() const noexcept { return parent_index_.size(); }

private:
    struct Parent {
        ChildOrder order;             // the parent as the OMS sent it
        std::int64_t cum = 0, notional = 0; // notional = sum(lastPx * lastQty)
        bool acked = false, done = false, has_stamps = false;
        std::int64_t sor_in_ns = 0, sor_out_ns = 0, gw_in_ns = 0, gw_out_ns = 0;
        std::int32_t children[MAX_VENUES]{};
        int n_children = 0;
    };

    struct Child {
        std::int64_t id = 0, cancel_id = 0, qty = 0, cum = 0;
        std::int32_t parent = 0;
        int venue = 0;
        bool done = false, rejected = false, cancel_sent = false;
    };

    template <typename T>
    static std::int32_t alloc(std::vector<T>& pool, std::vector<std::int32_t>& free) {
        if (!free.empty()) {
            const std::int32_t i = free.back();
            free.pop_back();
            return i;
        }
        pool.emplace_back();
        return static_cast<std::int32_t>(pool.size() - 1);
    }

    // Fills alloc_qty with the quantity per venue.
    void route(const ChildOrder& p, std::int64_t (&alloc_qty)[MAX_VENUES]) const {
        const int n = venue_count();
        const int s = quotes_ == nullptr || n == 1 ? -1 : quotes_->symbol_index(view(p.symbol));
        if (s < 0) {
            alloc_qty[0] = p.qty;
            return;
        }
        const std::int64_t now = now_ns();
        const bool buy = p.side == sbe::SIDE_BUY, market = p.ord_type == sbe::TYPE_MARKET;
        Quote q[MAX_VENUES];
        int order[MAX_VENUES];
        int m = 0;
        for (int v = 0; v < n; ++v) {
            const bool usable = quotes_->read(v, s, q[v]) && q[v].live && quotes_->venue_alive(v, now);
            if (!usable) q[v].bid = q[v].ask = NO_PRICE; // ignore it for joining, too
            const bool marketable = usable && (buy ? q[v].has_ask() && (market || p.price >= q[v].ask)
                                                   : q[v].has_bid() && (market || p.price <= q[v].bid));
            if (marketable) order[m++] = v;
        }
        // best price first; on equal prices the larger size first, then the lower venue index (stable sort)
        std::stable_sort(order, order + m, [&](int a, int b) {
            const std::int64_t pa = buy ? q[a].ask : q[a].bid, pb = buy ? q[b].ask : q[b].bid;
            if (pa != pb) return buy ? pa < pb : pa > pb;
            return (buy ? q[a].ask_qty : q[a].bid_qty) > (buy ? q[b].ask_qty : q[b].bid_qty);
        });
        if (m > 0 && p.tif == sbe::TIF_FOK) { // all or nothing: one venue
            alloc_qty[order[0]] = p.qty;
            return;
        }
        std::int64_t remaining = p.qty;
        for (int i = 0; i < m && remaining > 0; ++i) {
            const int v = order[i];
            const std::int64_t take = std::min(remaining, buy ? q[v].ask_qty : q[v].bid_qty);
            alloc_qty[v] += take;
            remaining -= take;
        }
        if (remaining > 0) alloc_qty[m > 0 ? order[0] : join_venue(q, buy)] += remaining;
    }

    // Where a passive order rests: the venue with the best price on its own side, else the first venue.
    int join_venue(const Quote (&q)[MAX_VENUES], bool buy) const {
        int best = 0;
        std::int64_t best_px = NO_PRICE;
        for (int v = 0; v < venue_count(); ++v) {
            const std::int64_t px = buy ? (q[v].has_bid() ? q[v].bid : NO_PRICE) : (q[v].has_ask() ? q[v].ask : NO_PRICE);
            if (px == NO_PRICE) continue;
            if (best_px == NO_PRICE || (buy ? px > best_px : px < best_px)) {
                best_px = px;
                best = v;
            }
        }
        return best;
    }

    void send_child(std::int32_t pi, int venue, std::int64_t qty, std::int64_t in_ns) {
        const std::int32_t ci = alloc(children_, free_children_);
        Child& c = children_[ci];
        c = Child{};
        c.id = next_child_id_++;
        c.parent = pi;
        c.venue = venue;
        c.qty = qty;
        child_index_.put(c.id, ci);
        Parent& p = parents_[pi];
        p.children[p.n_children++] = ci;

        ChildOrder m = p.order;
        m.kind = ChildOrder::New;
        m.cl_ord_id = c.id;
        m.qty = qty;
        m.sor_in_ns = in_ns;
        m.sor_out_ns = now_ns();
        venues_[static_cast<std::size_t>(venue)]->push(m); // spins if the gateway is 4,096 orders behind
        stats_[venue].child_orders += 1;
        stats_[venue].child_qty += qty;
    }

    // When every child is done but the parent isn't filled: cancelled, or rejected if nothing ever worked.
    template <typename Emit>
    void finish_if_done(std::int32_t pi, const GatewayEvent* src, Emit& emit, bool not_sent) {
        Parent& p = parents_[pi];
        if (!p.done) {
            bool all_done = true, all_rejected = true;
            for (int k = 0; k < p.n_children; ++k) {
                all_done &= children_[p.children[k]].done;
                all_rejected &= children_[p.children[k]].rejected;
            }
            if (!all_done) return;
            p.done = true;
            const bool nothing_worked = all_rejected && p.cum == 0 && !p.acked;
            if (nothing_worked && not_sent) {
                GatewayEvent r;
                r.kind = GatewayEvent::NotSent; // the OMS rejects the order
                r.cl_ord_id = p.order.cl_ord_id;
                emit(r);
            } else {
                parent_report(pi, nothing_worked ? '8' : '4', 0, sbe::PRICE_NULL, *src, emit);
            }
        }
        release(pi);
    }

    // The parent's event: its cumulative state plus this child event's exchange stamps.
    template <typename Emit>
    void parent_report(std::int32_t pi, char exec_type, std::int64_t last_qty, std::int64_t last_px, const GatewayEvent& src, Emit& emit) {
        const Parent& p = parents_[pi];
        GatewayEvent r;
        r.kind = GatewayEvent::ExecutionReport;
        r.cl_ord_id = p.order.cl_ord_id;
        r.exec_type = exec_type;
        r.ord_status = p.cum >= p.order.qty ? sbe::STATUS_FILLED
                     : p.done               ? (exec_type == '8' ? sbe::STATUS_REJECTED : sbe::STATUS_CANCELED)
                     : p.cum > 0            ? sbe::STATUS_PARTIAL
                                            : sbe::STATUS_NEW;
        r.last_qty = last_qty;
        r.last_px = last_px;
        r.cum_qty = p.cum;
        r.leaves_qty = p.done ? 0 : p.order.qty - p.cum;
        r.avg_px = p.cum == 0 ? 0 : p.notional / p.cum;
        r.recv_ns = src.recv_ns;
        r.publish_ns = src.publish_ns;
        r.exchange_ns = src.exchange_ns;
        if (p.has_stamps) {
            r.sor_in_ns = p.sor_in_ns;
            r.sor_out_ns = p.sor_out_ns;
            r.gw_in_ns = p.gw_in_ns;
            r.gw_out_ns = p.gw_out_ns;
        }
        emit(r);
        if (p.done) release(pi);
    }

    // A finished parent: forget it and its children (late events for them are ignored), reuse the slots.
    void release(std::int32_t pi) {
        Parent& p = parents_[pi];
        if (parent_index_.remove(p.order.cl_ord_id) == IdIndexMap::MISSING) return; // already released
        for (int k = 0; k < p.n_children; ++k) {
            const Child& c = children_[p.children[k]];
            child_index_.remove(c.id);
            if (c.cancel_id != 0) child_index_.remove(c.cancel_id);
            free_children_.push_back(p.children[k]);
        }
        free_parents_.push_back(pi);
    }

    std::vector<ToGateway*> venues_;
    const QuoteBoard* quotes_;
    std::vector<Parent> parents_;
    std::vector<Child> children_;
    std::vector<std::int32_t> free_parents_, free_children_;
    IdIndexMap parent_index_, child_index_; // parent id -> slot; child id and child cancel id -> slot
    std::int64_t next_child_id_ = 1;
    std::int64_t parent_orders_ = 0, split_orders_ = 0;
    VenueStats stats_[MAX_VENUES];
};

} // namespace tp::broker

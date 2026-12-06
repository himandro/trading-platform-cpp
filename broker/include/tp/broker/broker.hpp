#pragma once
// Broker: wires the broker's three threads together.
//
//                        ┌──────────── core thread ────────────┐       ┌── gateway thread ──┐
//   Java REST ──TCP/SBE──▶ OrderEntryServer ─▶ Oms ─▶ Sor ──ring A──▶ FixGateway A ──FIX──▶ exchange A
//              ◀──────────  OrderUpdate      ◀─ Oms ◀─ Sor ◀─ring A── FixGateway A ◀────────
//                                                      Sor ──ring B──▶ FixGateway B ──FIX──▶ exchange B
//                                    ▲          ▲                     └────────────────────┘
//                                    └ QuoteBoard ◀── market-data thread: MarketDataFeed ◀──UDP── feeds A, B
//
//   * core thread: order entry, OMS and SOR together (one owner of all order state; no hand-off between them).
//   * gateway thread: every venue's FIX session (I/O only).
//   * market-data thread: the venue feeds -> QuoteBoard (seqlocks), read by the OMS (price bands) and SOR (routing).
//
// Each *_work() is one pass of a thread's loop; run() starts the threads. Tests call the *_work() functions directly.

#include "tp/broker/fix_gateway.hpp"
#include "tp/broker/market_data.hpp"
#include "tp/broker/oms.hpp"
#include "tp/broker/order_entry.hpp"
#include "tp/broker/sor.hpp"
#include "tp/cpu.hpp"

#include <atomic>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

namespace tp::broker {

struct VenueConfig {
    std::string name = "A";
    GatewayConfig gateway;                // FIX connection to the venue
    std::optional<FeedEndpoints> feed = FeedEndpoints{"239.100.1.1", 30001, "239.100.1.2", 30002};
};

// The two local exchanges, as the Java broker and both exchange simulators (C++ and Java) define them.
inline VenueConfig venue_a() { return VenueConfig{}; }
inline VenueConfig venue_b() {
    VenueConfig v;
    v.name = "B";
    v.gateway.port = 9886;
    v.gateway.target_comp_id = "EXCHB";
    v.feed = FeedEndpoints{"239.100.2.1", 30011, "239.100.2.2", 30012};
    return v;
}

struct BrokerConfig {
    std::uint16_t order_entry_port = 9100; // 0 = any free port
    std::vector<VenueConfig> venues = {venue_a()};
    bool market_data = true;               // false: no QuoteBoard, so no price bands and no smart routing
    std::int64_t feed_stale_ms = 3'000;    // a venue whose feed is silent this long is treated as down
    RiskLimits risk;
};

class Broker {
public:
    explicit Broker(const BrokerConfig& cfg) : entry_(std::make_unique<OrderEntryServer>(cfg.order_entry_port)) {
        if (cfg.venues.empty() || cfg.venues.size() > QuoteBoard::MAX_VENUES) throw std::invalid_argument("1..4 venues");
        std::vector<std::string> names;
        std::vector<ToGateway*> rings;
        std::vector<std::optional<FeedEndpoints>> feeds;
        for (const auto& v : cfg.venues) {
            auto& venue = venues_.emplace_back(std::make_unique<Venue>(v));
            names.push_back(v.name);
            rings.push_back(venue->to_gateway.get());
            feeds.push_back(v.feed);
        }
        if (cfg.market_data) {
            quotes_ = std::make_unique<QuoteBoard>(names, cfg.feed_stale_ms);
            feed_ = std::make_unique<MarketDataFeed>(*quotes_, feeds);
        }
        sor_ = std::make_unique<Sor>(rings, quotes_.get());
        oms_ = std::make_unique<Oms<OrderEntryServer>>(cfg.risk, *sor_, *entry_, quotes_.get());
    }

    // Core thread: client requests in, venue events in, updates out.
    int core_work() {
        int work = entry_->poll([this](std::uint16_t templ, std::uint16_t block, const std::uint8_t* body) {
            if (templ == sbe::NewOrderRequest && block >= sbe::BLOCK_NEW_ORDER_V2) oms_->on_new_order(sbe::read_new_order(body, block));
            else if (templ == sbe::CancelOrderRequest && block >= sbe::BLOCK_CANCEL)
                oms_->on_cancel(sbe::get<std::uint64_t>(body, 0), sbe::get<std::uint64_t>(body, 8));
        });
        for (auto& v : venues_) {
            work += static_cast<int>(v->from_gateway->drain([this](const GatewayEvent& e) {
                sor_->on_gateway_event(e, [this](const GatewayEvent& parent) { oms_->on_gateway_event(parent); });
            }, 64));
        }
        return work;
    }

    // Gateway thread: every venue's FIX session.
    int gateway_work() {
        int work = 0;
        for (auto& v : venues_) work += v->gateway.do_work();
        return work;
    }

    // Market-data thread (0 if market data is off).
    int market_data_work() { return feed_ ? feed_->do_work() : 0; }

    // Runs the loops on their own threads until `running` turns false. cpu < 0 = don't pin.
    template <typename Idle>
    void run(std::atomic<bool>& running, int core_cpu, int gateway_cpu, int md_cpu) {
        std::thread gw([&] {
            if (gateway_cpu >= 0) pin_current_thread(gateway_cpu);
            Idle idle;
            while (running.load(std::memory_order_relaxed)) idle.idle(gateway_work());
        });
        std::thread md;
        if (feed_) {
            md = std::thread([&] {
                if (md_cpu >= 0) pin_current_thread(md_cpu);
                Idle idle;
                while (running.load(std::memory_order_relaxed)) idle.idle(market_data_work());
            });
        }
        if (core_cpu >= 0) pin_current_thread(core_cpu);
        Idle idle;
        while (running.load(std::memory_order_relaxed)) idle.idle(core_work());
        gw.join();
        if (md.joinable()) md.join();
    }

    std::uint16_t order_entry_port() const { return entry_->port(); }
    int venue_count() const { return static_cast<int>(venues_.size()); }
    bool exchange_connected(int venue = 0) const { return venues_[static_cast<std::size_t>(venue)]->gateway.logged_on(); }
    bool all_exchanges_connected() const {
        for (const auto& v : venues_) if (!v->gateway.logged_on()) return false;
        return true;
    }
    bool client_connected() const { return entry_->connected(); }

    QuoteBoard* quotes() { return quotes_.get(); }            // nullptr without market data
    MarketDataFeed* market_data() { return feed_.get(); }     // nullptr without market data
    const Sor& sor() const { return *sor_; }
    const Oms<OrderEntryServer>& oms() const { return *oms_; }

private:
    struct Venue {
        std::unique_ptr<ToGateway> to_gateway = std::make_unique<ToGateway>(); // rings are large: on the heap
        std::unique_ptr<FromGateway> from_gateway = std::make_unique<FromGateway>();
        FixGateway gateway;
        explicit Venue(const VenueConfig& v) : gateway(v.gateway, *to_gateway, *from_gateway) {}
    };

    std::unique_ptr<OrderEntryServer> entry_;
    std::vector<std::unique_ptr<Venue>> venues_;
    std::unique_ptr<QuoteBoard> quotes_;
    std::unique_ptr<MarketDataFeed> feed_;
    std::unique_ptr<Sor> sor_;
    std::unique_ptr<Oms<OrderEntryServer>> oms_;
};

} // namespace tp::broker

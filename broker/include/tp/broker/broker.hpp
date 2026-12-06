#pragma once
// Broker: wires the core thread (order entry + OMS + SOR) and the gateway thread (FIX) together with two SpscRings.
//
//   Java REST ──TCP/SBE──▶ OrderEntryServer ─▶ Oms ─▶ Sor ──ring──▶ FixGateway ──FIX/TCP──▶ exchange
//              ◀──────────  OrderUpdate      ◀─ Oms ◀──────ring──── FixGateway ◀───────────
//
// Each side's do_work() is one pass of its loop; run() starts the two threads. Tests call do_work() directly.

#include "tp/broker/fix_gateway.hpp"
#include "tp/broker/oms.hpp"
#include "tp/broker/order_entry.hpp"
#include "tp/cpu.hpp"

#include <atomic>
#include <memory>
#include <thread>

namespace tp::broker {

struct BrokerConfig {
    std::uint16_t order_entry_port = 9100; // 0 = any free port
    GatewayConfig gateway;
    RiskLimits risk;
};

class Broker {
public:
    explicit Broker(BrokerConfig cfg)
        : to_gateway_(std::make_unique<ToGateway>()), from_gateway_(std::make_unique<FromGateway>()),
          entry_(std::make_unique<OrderEntryServer>(cfg.order_entry_port)), sor_(*to_gateway_),
          oms_(cfg.risk, sor_, *entry_), gateway_(cfg.gateway, *to_gateway_, *from_gateway_) {}

    // Core thread: client requests in, exchange events in, updates out.
    int core_work() {
        int work = entry_->poll([this](std::uint16_t templ, std::uint16_t block, const std::uint8_t* body) {
            if (templ == sbe::NewOrderRequest && block >= sbe::BLOCK_NEW_ORDER_V2) oms_.on_new_order(sbe::read_new_order(body, block));
            else if (templ == sbe::CancelOrderRequest && block >= sbe::BLOCK_CANCEL)
                oms_.on_cancel(sbe::get<std::uint64_t>(body, 0), sbe::get<std::uint64_t>(body, 8));
        });
        work += static_cast<int>(from_gateway_->drain([this](const GatewayEvent& e) { oms_.on_gateway_event(e); }, 64));
        return work;
    }

    // Gateway thread.
    int gateway_work() { return gateway_.do_work(); }

    // Runs both loops on their own threads until `running` turns false. cpu < 0 = don't pin.
    template <typename Idle>
    void run(std::atomic<bool>& running, int core_cpu, int gateway_cpu) {
        std::thread gw([&] {
            if (gateway_cpu >= 0) pin_current_thread(gateway_cpu);
            Idle idle;
            while (running.load(std::memory_order_relaxed)) idle.idle(gateway_work());
        });
        if (core_cpu >= 0) pin_current_thread(core_cpu);
        Idle idle;
        while (running.load(std::memory_order_relaxed)) idle.idle(core_work());
        gw.join();
    }

    std::uint16_t order_entry_port() const { return entry_->port(); }
    bool exchange_connected() const { return gateway_.logged_on(); }
    bool client_connected() const { return entry_->connected(); }

private:
    std::unique_ptr<ToGateway> to_gateway_;     // rings are large: on the heap
    std::unique_ptr<FromGateway> from_gateway_;
    std::unique_ptr<OrderEntryServer> entry_;
    Sor sor_;
    Oms<OrderEntryServer> oms_;
    FixGateway gateway_;
};

} // namespace tp::broker

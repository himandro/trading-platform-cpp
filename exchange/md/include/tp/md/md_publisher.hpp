#pragma once
// MarketDataPublisher: turns order-book events into the L2 feed. Same rules as the Java publisher:
//
//   * Incremental channel: BookLevelUpdate and Trade messages are appended to one packet; flush() sends it. The
//     exchange flushes after each incoming order, so everything one order causes travels in one packet. A packet
//     that would exceed 1,472 bytes is sent early.
//   * Every BookLevelUpdate/Trade gets the instrument's next rptSeq; every packet the channel's next sequence number.
//   * A Heartbeat goes out when the incremental channel has been idle for the heartbeat interval.
//   * Snapshot channel: InstrumentDefinition and BookSnapshot (chunked, 67 levels per packet), on a timer.

#include "tp/md/md_messages.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <string_view>
#include <vector>

namespace tp::md {

// Where packets go: a UDP socket in production, a capture in tests.
struct PacketSink {
    virtual ~PacketSink() = default;
    virtual void send(const std::uint8_t* data, int len) = 0;
};

inline std::uint64_t epoch_nanos() {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::system_clock::now().time_since_epoch()).count());
}

class MarketDataPublisher {
public:
    static constexpr int MAX_SECURITY_ID = 1023;

    MarketDataPublisher(PacketSink& incremental, PacketSink& snapshots, std::int64_t heartbeat_ms)
        : inc_sink_(incremental), snap_sink_(snapshots), heartbeat_ns_(heartbeat_ms * 1'000'000), rpt_seq_(MAX_SECURITY_ID + 1, 0) {}

    // ---- incremental (call from the matching thread)

    std::uint64_t level_update(std::uint32_t security_id, BookSide side, std::int64_t price, std::uint64_t qty,
                               std::uint32_t order_count, std::uint64_t transact_time) {
        reserve(MESSAGE_HEADER + BLOCK_LEVEL_UPDATE);
        const std::uint64_t seq = ++rpt_seq_[security_id];
        inc_pos_ += write_level_update(inc_ + inc_pos_, security_id, seq, price, qty, transact_time, order_count, side);
        ++inc_count_;
        return seq;
    }

    std::uint64_t trade(std::uint32_t security_id, std::int64_t price, std::uint64_t qty, AggressorSide aggressor,
                        std::uint64_t trade_id, std::uint64_t transact_time) {
        reserve(MESSAGE_HEADER + BLOCK_TRADE);
        const std::uint64_t seq = ++rpt_seq_[security_id];
        inc_pos_ += write_trade(inc_ + inc_pos_, security_id, seq, price, qty, trade_id, transact_time, aggressor);
        ++inc_count_;
        return seq;
    }

    // Sends the pending incremental packet, if any.
    void flush() {
        if (inc_count_ == 0) return;
        put_packet_header(inc_, ++inc_seq_, epoch_nanos(), inc_count_, CHANNEL_INCREMENTAL);
        inc_sink_.send(inc_, inc_pos_);
        ++packets_;
        inc_pos_ = PACKET_HEADER;
        inc_count_ = 0;
        last_inc_send_ns_ = steady_ns();
    }

    bool heartbeat_if_idle(std::int64_t now_steady_ns) {
        if (inc_count_ != 0 || now_steady_ns - last_inc_send_ns_ < heartbeat_ns_) return false;
        inc_pos_ += write_heartbeat(inc_ + inc_pos_, epoch_nanos());
        ++inc_count_;
        flush();
        return true;
    }

    // ---- snapshot channel

    void instrument_definition(std::uint32_t security_id, std::string_view symbol, std::int64_t tick_size,
                               std::int64_t min_price, std::int64_t max_price) {
        const int len = PACKET_HEADER + write_definition(snap_ + PACKET_HEADER, security_id, tick_size, min_price, max_price, symbol);
        send_snapshot_packet(len);
    }

    // Full book of one instrument, bids best-first then asks best-first, in chunks of 67 levels.
    // `levels` must provide for_each_level(Side, fn(price_ticks, qty, count)) like OrderBook does.
    template <typename Book, typename SideT>
    int snapshot(std::uint32_t security_id, const Book& book, std::int64_t tick_to_price, SideT buy, SideT sell) {
        flush(); // so lastRptSeq covers everything already sent
        levels_.clear();
        book.for_each_level(buy, [&](std::int64_t px, std::int64_t q, std::int32_t n) { levels_.push_back({px * tick_to_price, q, n, BookSide::Bid}); });
        book.for_each_level(sell, [&](std::int64_t px, std::int64_t q, std::int32_t n) { levels_.push_back({px * tick_to_price, q, n, BookSide::Ask}); });
        const int total = static_cast<int>(levels_.size());
        const int chunks = std::max(1, (total + SNAPSHOT_LEVELS_PER_PACKET - 1) / SNAPSHOT_LEVELS_PER_PACKET);
        const std::uint64_t now = epoch_nanos(), last_rpt = rpt_seq_[security_id];
        for (int c = 0; c < chunks; ++c) {
            const int first = c * SNAPSHOT_LEVELS_PER_PACKET;
            const int n = std::min(SNAPSHOT_LEVELS_PER_PACKET, total - first);
            int pos = PACKET_HEADER;
            pos += write_snapshot_start(snap_ + pos, security_id, last_rpt, inc_seq_, now, static_cast<std::uint16_t>(c + 1),
                                        static_cast<std::uint16_t>(chunks), static_cast<std::uint16_t>(n));
            for (int i = first; i < first + n; ++i) {
                const Level& l = levels_[static_cast<std::size_t>(i)];
                pos += write_snapshot_level(snap_ + pos, l.price, static_cast<std::uint64_t>(l.qty), static_cast<std::uint32_t>(l.count), l.side);
            }
            send_snapshot_packet(pos);
        }
        return chunks;
    }

    std::uint64_t rpt_seq(std::uint32_t security_id) const { return rpt_seq_[security_id]; }
    std::uint64_t incremental_sequence() const { return inc_seq_; }
    std::uint64_t packets_sent() const { return packets_; }

private:
    struct Level {
        std::int64_t price, qty;
        std::int32_t count;
        BookSide side;
    };

    static std::int64_t steady_ns() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    void reserve(int len) {
        if (inc_count_ > 0 && inc_pos_ + len > MAX_PACKET) flush();
    }

    void send_snapshot_packet(int len) {
        put_packet_header(snap_, ++snap_seq_, epoch_nanos(), 1, CHANNEL_SNAPSHOT);
        snap_sink_.send(snap_, len);
        ++packets_;
    }

    PacketSink& inc_sink_;
    PacketSink& snap_sink_;
    std::int64_t heartbeat_ns_;
    std::uint8_t inc_[MAX_PACKET]{};
    std::uint8_t snap_[MAX_PACKET]{};
    int inc_pos_ = PACKET_HEADER;
    std::uint16_t inc_count_ = 0;
    std::uint64_t inc_seq_ = 0, snap_seq_ = 0, packets_ = 0;
    std::int64_t last_inc_send_ns_ = steady_ns();
    std::vector<std::uint64_t> rpt_seq_;
    std::vector<Level> levels_; // reused between snapshots
};

} // namespace tp::md

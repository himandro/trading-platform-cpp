#pragma once
// Market-data wire format: byte-for-byte the same as the Java feed (market-data-schema.xml, SBE schemaId 2,
// version 1, little-endian), so Java receivers (FeedMonitor, the ops console, the broker's feed handler) can read
// a C++ exchange's feed and vice versa.
//
// One UDP packet (at most 1,472 bytes):
//   [ packet header, 20 bytes ][ message ][ message ] ...
//   packet header:  u64 sequenceNumber | u64 sendingTime (epoch ns) | u16 messageCount | u16 channelId
//   each message:   [ SBE header: u16 blockLength | u16 templateId | u16 schemaId=2 | u16 version=1 ][ block ][ groups ]
//
// The messages are written field by field at their schema offsets (rather than with packed structs), so the code
// shows the layout plainly and works on any compiler.

#include <cstdint>
#include <cstring>
#include <string_view>

namespace tp::md {

inline constexpr int PACKET_HEADER = 20;
inline constexpr int MESSAGE_HEADER = 8;
inline constexpr int MAX_PACKET = 1472; // fits a 1,500-byte Ethernet frame without IP fragmentation
inline constexpr std::uint16_t SCHEMA_ID = 2, SCHEMA_VERSION = 1;
inline constexpr std::uint16_t CHANNEL_INCREMENTAL = 1, CHANNEL_SNAPSHOT = 2;
inline constexpr std::int64_t PRICE_NULL = INT64_MIN;
inline constexpr int PRICE_EXPONENT = -6; // prices are mantissas: 1500.25 = 1'500'250'000

enum Template : std::uint16_t { InstrumentDefinition = 1, BookLevelUpdate = 2, Trade = 3, BookSnapshot = 4, Heartbeat = 5 };
inline constexpr std::uint16_t BLOCK_DEFINITION = 40, BLOCK_LEVEL_UPDATE = 41, BLOCK_TRADE = 45, BLOCK_SNAPSHOT = 32,
                               BLOCK_HEARTBEAT = 8, BLOCK_SNAPSHOT_LEVEL = 21, GROUP_HEADER = 4;

// Snapshot levels per packet: (1472 - 20 - 8 - 32 - 4) / 21 = 67
inline constexpr int SNAPSHOT_LEVELS_PER_PACKET =
    (MAX_PACKET - PACKET_HEADER - MESSAGE_HEADER - BLOCK_SNAPSHOT - GROUP_HEADER) / BLOCK_SNAPSHOT_LEVEL;

enum class BookSide : std::uint8_t { Bid = 1, Ask = 2 };
enum class AggressorSide : std::uint8_t { Buy = 1, Sell = 2 };

// ---- little-endian field access (x86 and ARM are little-endian, so memcpy is the whole job)

template <typename T>
inline void put(std::uint8_t* p, int off, T v) { std::memcpy(p + off, &v, sizeof v); }

template <typename T>
inline T get(const std::uint8_t* p, int off) {
    T v;
    std::memcpy(&v, p + off, sizeof v);
    return v;
}

inline void put_header(std::uint8_t* p, std::uint16_t block, std::uint16_t templ) {
    put<std::uint16_t>(p, 0, block);
    put<std::uint16_t>(p, 2, templ);
    put<std::uint16_t>(p, 4, SCHEMA_ID);
    put<std::uint16_t>(p, 6, SCHEMA_VERSION);
}

inline void put_packet_header(std::uint8_t* p, std::uint64_t seq, std::uint64_t sending_time, std::uint16_t count,
                              std::uint16_t channel) {
    put(p, 0, seq);
    put(p, 8, sending_time);
    put(p, 16, count);
    put(p, 18, channel);
}

// Each writer puts SBE header + block at p and returns the bytes written.

inline int write_level_update(std::uint8_t* p, std::uint32_t security_id, std::uint64_t rpt_seq, std::int64_t price,
                              std::uint64_t qty, std::uint64_t transact_time, std::uint32_t order_count, BookSide side) {
    put_header(p, BLOCK_LEVEL_UPDATE, BookLevelUpdate);
    std::uint8_t* b = p + MESSAGE_HEADER;
    put(b, 0, security_id);
    put(b, 4, rpt_seq);
    put(b, 12, price);
    put(b, 20, qty);
    put(b, 28, transact_time);
    put(b, 36, order_count);
    put(b, 40, static_cast<std::uint8_t>(side));
    return MESSAGE_HEADER + BLOCK_LEVEL_UPDATE;
}

inline int write_trade(std::uint8_t* p, std::uint32_t security_id, std::uint64_t rpt_seq, std::int64_t price,
                       std::uint64_t qty, std::uint64_t trade_id, std::uint64_t transact_time, AggressorSide aggressor) {
    put_header(p, BLOCK_TRADE, Trade);
    std::uint8_t* b = p + MESSAGE_HEADER;
    put(b, 0, security_id);
    put(b, 4, rpt_seq);
    put(b, 12, price);
    put(b, 20, qty);
    put(b, 28, trade_id);
    put(b, 36, transact_time);
    put(b, 44, static_cast<std::uint8_t>(aggressor));
    return MESSAGE_HEADER + BLOCK_TRADE;
}

inline int write_heartbeat(std::uint8_t* p, std::uint64_t transact_time) {
    put_header(p, BLOCK_HEARTBEAT, Heartbeat);
    put(p + MESSAGE_HEADER, 0, transact_time);
    return MESSAGE_HEADER + BLOCK_HEARTBEAT;
}

inline int write_definition(std::uint8_t* p, std::uint32_t security_id, std::int64_t tick_size, std::int64_t min_price,
                            std::int64_t max_price, std::string_view symbol) {
    put_header(p, BLOCK_DEFINITION, InstrumentDefinition);
    std::uint8_t* b = p + MESSAGE_HEADER;
    put(b, 0, security_id);
    put(b, 4, tick_size);
    put(b, 12, min_price);
    put(b, 20, max_price);
    std::memset(b + 28, 0, 12); // char[12], NUL-padded
    std::memcpy(b + 28, symbol.data(), symbol.size() < 12 ? symbol.size() : 12);
    return MESSAGE_HEADER + BLOCK_DEFINITION;
}

// Snapshot: header + block + group header; then append `count` levels with write_snapshot_level.
inline int write_snapshot_start(std::uint8_t* p, std::uint32_t security_id, std::uint64_t last_rpt_seq,
                                std::uint64_t last_incremental_seq, std::uint64_t transact_time, std::uint16_t chunk,
                                std::uint16_t chunk_count, std::uint16_t count) {
    put_header(p, BLOCK_SNAPSHOT, BookSnapshot);
    std::uint8_t* b = p + MESSAGE_HEADER;
    put(b, 0, security_id);
    put(b, 4, last_rpt_seq);
    put(b, 12, last_incremental_seq);
    put(b, 20, transact_time);
    put(b, 28, chunk);
    put(b, 30, chunk_count);
    put<std::uint16_t>(b, BLOCK_SNAPSHOT, BLOCK_SNAPSHOT_LEVEL); // groupSizeEncoding.blockLength
    put<std::uint16_t>(b, BLOCK_SNAPSHOT + 2, count);           // groupSizeEncoding.numInGroup
    return MESSAGE_HEADER + BLOCK_SNAPSHOT + GROUP_HEADER;
}

inline int write_snapshot_level(std::uint8_t* p, std::int64_t price, std::uint64_t qty, std::uint32_t order_count, BookSide side) {
    put(p, 0, price);
    put(p, 8, qty);
    put(p, 16, order_count);
    put(p, 20, static_cast<std::uint8_t>(side));
    return BLOCK_SNAPSHOT_LEVEL;
}

} // namespace tp::md

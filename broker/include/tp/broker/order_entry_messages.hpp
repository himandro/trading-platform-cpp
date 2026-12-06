#pragma once
// Order-entry messages between the Java REST gateway and the C++ broker: byte-for-byte the Java broker's SBE schema
// (trading-sbe-schema.xml, schemaId 1, version 3, little-endian). On the TCP connection each message is preceded by
// its length: [ u32 length ][ SBE header (8) ][ block ].
//
//   REST -> broker:  NewOrderRequest (20), CancelOrderRequest (21)
//   broker -> REST:  RequestAccepted (30), RequestRejected (31), OrderUpdate (32)
//
// Prices are int64 mantissas with exponent -6 (1500.25 = 1'500'250'000), as everywhere in the broker.

#include <cstdint>
#include <cstring>
#include <string_view>

namespace tp::broker::sbe {

inline constexpr std::uint16_t SCHEMA_ID = 1, SCHEMA_VERSION = 3;
inline constexpr int HEADER = 8;
inline constexpr std::int64_t PRICE_NULL = INT64_MIN;
inline constexpr int PRICE_SCALE = 6;

enum Template : std::uint16_t { NewOrderRequest = 20, CancelOrderRequest = 21, RequestAccepted = 30, RequestRejected = 31, OrderUpdate = 32 };
inline constexpr std::uint16_t BLOCK_NEW_ORDER = 91, BLOCK_NEW_ORDER_V2 = 83, BLOCK_CANCEL = 16, BLOCK_ACCEPTED = 17,
                               BLOCK_REJECTED = 9, BLOCK_UPDATE = 154;

enum class RejectReason : std::uint8_t { InvalidOrder = 1, RiskLimit = 2, SystemBusy = 3, UnknownOrder = 4, PriceBand = 5,
                                         NoReferencePrice = 6, RateLimit = 7 };

// SBE enum values equal the FIX digits ('0' + value)
inline constexpr std::uint8_t SIDE_BUY = 1, SIDE_SELL = 2, TYPE_MARKET = 1, TYPE_LIMIT = 2, TIF_DAY = 0, TIF_GTC = 1,
                              TIF_IOC = 3, TIF_FOK = 4;

// Order status (FIX 39, plus 'A' = pending new)
inline constexpr char STATUS_PENDING_NEW = 'A', STATUS_NEW = '0', STATUS_PARTIAL = '1', STATUS_FILLED = '2',
                      STATUS_CANCELED = '4', STATUS_REJECTED = '8';

template <typename T> inline void put(std::uint8_t* p, int off, T v) { std::memcpy(p + off, &v, sizeof v); }
template <typename T> inline T get(const std::uint8_t* p, int off) { T v; std::memcpy(&v, p + off, sizeof v); return v; }

inline void put_header(std::uint8_t* p, std::uint16_t block, std::uint16_t templ) {
    put<std::uint16_t>(p, 0, block);
    put<std::uint16_t>(p, 2, templ);
    put<std::uint16_t>(p, 4, SCHEMA_ID);
    put<std::uint16_t>(p, 6, SCHEMA_VERSION);
}

// Fixed-length ASCII field, NUL-padded on the wire; the view stops at the first NUL.
inline std::string_view get_chars(const std::uint8_t* p, int off, int len) {
    const char* s = reinterpret_cast<const char*>(p + off);
    int n = 0;
    while (n < len && s[n] != 0) ++n;
    return {s, static_cast<std::size_t>(n)};
}

// ---- decoded inbound messages (views into the receive buffer)

struct NewOrderRequestMsg {
    std::uint64_t request_id;
    std::int64_t origin_nanos, price;
    std::uint64_t qty;
    std::string_view client_order_id, account, symbol;
    std::uint8_t side, ord_type, tif;
    std::int64_t rest_out_nanos; // 0 if the sender uses schema version 2
};

inline NewOrderRequestMsg read_new_order(const std::uint8_t* b, std::uint16_t block) {
    return {get<std::uint64_t>(b, 0), get<std::int64_t>(b, 8), get<std::int64_t>(b, 16), get<std::uint64_t>(b, 24),
            get_chars(b, 32, 24), get_chars(b, 56, 12), get_chars(b, 68, 12), b[80], b[81], b[82],
            block >= BLOCK_NEW_ORDER ? get<std::int64_t>(b, 83) : 0};
}

// ---- outbound writers: header + block at p, return the bytes written

inline int write_accepted(std::uint8_t* p, std::uint64_t request_id, std::uint64_t order_id, bool duplicate) {
    put_header(p, BLOCK_ACCEPTED, RequestAccepted);
    std::uint8_t* b = p + HEADER;
    put(b, 0, request_id);
    put(b, 8, order_id);
    put<std::uint8_t>(b, 16, duplicate ? 1 : 0);
    return HEADER + BLOCK_ACCEPTED;
}

inline int write_rejected(std::uint8_t* p, std::uint64_t request_id, RejectReason reason) {
    put_header(p, BLOCK_REJECTED, RequestRejected);
    std::uint8_t* b = p + HEADER;
    put(b, 0, request_id);
    put<std::uint8_t>(b, 8, static_cast<std::uint8_t>(reason));
    return HEADER + BLOCK_REJECTED;
}

// OrderUpdate: the order's state after an event, plus every latency stamp the REST gateway needs for its breakdown
// (all System.nanoTime / steady_clock values of this machine).
struct OrderUpdateMsg {
    std::uint64_t order_id = 0;
    std::int64_t last_px = PRICE_NULL;
    std::uint64_t last_qty = 0, cum_qty = 0, leaves_qty = 0;
    std::int64_t avg_px = 0;
    char ord_status = STATUS_NEW, exec_type = '0';
    std::int64_t origin_nanos = 0, rest_out_nanos = 0, oms_request_nanos = 0, oms_route_nanos = 0, sor_in_nanos = 0,
                 sor_out_nanos = 0, gateway_in_nanos = 0, gateway_out_nanos = 0, gateway_recv_nanos = 0,
                 gateway_publish_nanos = 0, exchange_processing_nanos = 0, oms_update_in_nanos = 0, oms_update_nanos = 0;
};

inline int write_update(std::uint8_t* p, const OrderUpdateMsg& u) {
    put_header(p, BLOCK_UPDATE, OrderUpdate);
    std::uint8_t* b = p + HEADER;
    put(b, 0, u.order_id);
    put(b, 8, u.last_px);
    put(b, 16, u.last_qty);
    put(b, 24, u.cum_qty);
    put(b, 32, u.leaves_qty);
    put(b, 40, u.avg_px);
    put(b, 48, u.origin_nanos);
    put(b, 56, u.oms_request_nanos);
    put(b, 64, u.gateway_recv_nanos);
    put(b, 72, u.oms_update_nanos);
    put(b, 80, u.ord_status);
    put(b, 81, u.exec_type);
    put(b, 82, u.rest_out_nanos);
    put(b, 90, u.oms_route_nanos);
    put(b, 98, u.sor_in_nanos);
    put(b, 106, u.sor_out_nanos);
    put(b, 114, u.gateway_in_nanos);
    put(b, 122, u.gateway_out_nanos);
    put(b, 130, u.gateway_publish_nanos);
    put(b, 138, u.exchange_processing_nanos);
    put(b, 146, u.oms_update_in_nanos);
    return HEADER + BLOCK_UPDATE;
}

} // namespace tp::broker::sbe

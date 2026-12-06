#pragma once
// Messages between the broker's two threads, passed through SpscRings by value. Plain fixed-size structs: inside one
// process there is no need for an encoding, and copying ~100 bytes is cheaper than encoding/decoding.
//
//   core thread (OMS + SOR) --ChildOrder-->   gateway thread (FIX to the exchange)
//   core thread             <--GatewayEvent-- gateway thread

#include <cstdint>
#include <cstring>
#include <string_view>

namespace tp::broker {

inline void copy_chars(char (&dst)[12], std::string_view src) {
    std::memset(dst, 0, sizeof dst);
    std::memcpy(dst, src.data(), src.size() < sizeof dst ? src.size() : sizeof dst);
}

inline std::string_view view(const char (&s)[12]) {
    std::size_t n = 0;
    while (n < sizeof s && s[n] != 0) ++n;
    return {s, n};
}

struct ChildOrder {
    enum Kind : std::uint8_t { New = 1, Cancel = 2 };
    Kind kind = New;
    std::uint8_t side = 0, ord_type = 0, tif = 0;        // SBE enum values (FIX digit = '0' + value)
    std::int64_t cl_ord_id = 0, orig_cl_ord_id = 0;      // ClOrdID = the OMS order id; cancels get a new one
    std::int64_t price = 0;                              // mantissa, exponent -6
    std::int64_t qty = 0;
    std::int64_t sor_in_ns = 0, sor_out_ns = 0;          // latency stamps
    char symbol[12]{};
    char account[12]{};
};

struct GatewayEvent {
    enum Kind : std::uint8_t { ExecutionReport = 1, NotSent = 2, CancelReject = 3 };
    Kind kind = ExecutionReport;
    char exec_type = 0, ord_status = 0;
    std::int64_t cl_ord_id = 0, orig_cl_ord_id = 0;
    std::int64_t last_px = 0, last_qty = 0, leaves_qty = 0, cum_qty = 0, avg_px = 0; // prices: mantissa, exponent -6
    std::int64_t recv_ns = 0, publish_ns = 0, exchange_ns = 0;                      // this report's stamps
    std::int64_t sor_in_ns = 0, sor_out_ns = 0, gw_in_ns = 0, gw_out_ns = 0;          // the order's outbound stamps
};

} // namespace tp::broker

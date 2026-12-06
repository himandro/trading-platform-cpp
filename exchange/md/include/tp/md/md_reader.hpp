#pragma once
// PacketReader: decodes one market-data packet and calls a handler per message. Used by tests and tools; the
// mirror image of md_messages.hpp.

#include "tp/md/md_messages.hpp"

#include <string>
#include <vector>

namespace tp::md {

struct LevelUpdateMsg { std::uint32_t security_id; std::uint64_t rpt_seq; std::int64_t price; std::uint64_t qty; std::uint32_t order_count; BookSide side; };
struct TradeMsg { std::uint32_t security_id; std::uint64_t rpt_seq; std::int64_t price; std::uint64_t qty; std::uint64_t trade_id; AggressorSide aggressor; };
struct DefinitionMsg { std::uint32_t security_id; std::string symbol; };
struct SnapshotLevel { std::int64_t price; std::uint64_t qty; std::uint32_t order_count; BookSide side; };
struct SnapshotMsg { std::uint32_t security_id; std::uint64_t last_rpt_seq; std::uint16_t chunk, chunk_count; std::vector<SnapshotLevel> levels; };

// Handler needs: on_packet(channel, seq, count), on_level(const LevelUpdateMsg&), on_trade(const TradeMsg&),
// on_definition(const DefinitionMsg&), on_snapshot(const SnapshotMsg&), on_heartbeat().
// Returns false if the packet is malformed.
template <typename Handler>
bool read_packet(const std::uint8_t* p, int len, Handler& h) {
    if (len < PACKET_HEADER) return false;
    const auto seq = get<std::uint64_t>(p, 0);
    const auto count = get<std::uint16_t>(p, 16);
    const auto channel = get<std::uint16_t>(p, 18);
    h.on_packet(channel, seq, count);
    int pos = PACKET_HEADER;
    for (int i = 0; i < count; ++i) {
        if (pos + MESSAGE_HEADER > len) return false;
        const auto block = get<std::uint16_t>(p, pos);
        const auto templ = get<std::uint16_t>(p, pos + 2);
        if (get<std::uint16_t>(p, pos + 4) != SCHEMA_ID) return false;
        const std::uint8_t* b = p + pos + MESSAGE_HEADER;
        if (pos + MESSAGE_HEADER + block > len) return false;
        int size = MESSAGE_HEADER + block;
        switch (templ) {
            case BookLevelUpdate:
                h.on_level(LevelUpdateMsg{get<std::uint32_t>(b, 0), get<std::uint64_t>(b, 4), get<std::int64_t>(b, 12),
                                          get<std::uint64_t>(b, 20), get<std::uint32_t>(b, 36), static_cast<BookSide>(b[40])});
                break;
            case Trade:
                h.on_trade(TradeMsg{get<std::uint32_t>(b, 0), get<std::uint64_t>(b, 4), get<std::int64_t>(b, 12),
                                    get<std::uint64_t>(b, 20), get<std::uint64_t>(b, 28), static_cast<AggressorSide>(b[44])});
                break;
            case InstrumentDefinition: {
                const char* s = reinterpret_cast<const char*>(b + 28);
                std::size_t n = 0;
                while (n < 12 && s[n] != 0) ++n;
                h.on_definition(DefinitionMsg{get<std::uint32_t>(b, 0), std::string(s, n)});
                break;
            }
            case BookSnapshot: {
                const auto group_block = get<std::uint16_t>(b, block);
                const auto n = get<std::uint16_t>(b, block + 2);
                size += GROUP_HEADER + group_block * n;
                if (pos + size > len) return false;
                SnapshotMsg s{get<std::uint32_t>(b, 0), get<std::uint64_t>(b, 4), get<std::uint16_t>(b, 28), get<std::uint16_t>(b, 30), {}};
                const std::uint8_t* g = b + block + GROUP_HEADER;
                for (int k = 0; k < n; ++k, g += group_block) {
                    s.levels.push_back({get<std::int64_t>(g, 0), get<std::uint64_t>(g, 8), get<std::uint32_t>(g, 16), static_cast<BookSide>(g[20])});
                }
                h.on_snapshot(s);
                break;
            }
            case Heartbeat: h.on_heartbeat(); break;
            default: break; // unknown template: skip it by its blockLength
        }
        pos += size;
    }
    return true;
}

} // namespace tp::md

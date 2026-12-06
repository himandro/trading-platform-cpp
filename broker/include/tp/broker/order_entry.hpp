#pragma once
// OrderEntryServer: the TCP port the Java REST gateway connects to. Messages are SBE (order_entry_messages.hpp),
// each preceded by a u32 length. One client at a time; when it disconnects, the next one is accepted.

#include "tp/broker/order_entry_messages.hpp"
#include "tp/net/net.hpp"

#include <cstdio>
#include <cstring>

namespace tp::broker {

class OrderEntryServer {
public:
    explicit OrderEntryServer(std::uint16_t port) : listener_("127.0.0.1", port) {}

    std::uint16_t port() const { return listener_.port(); }
    bool connected() const { return client_.is_open(); }

    // Accepts a client if none, reads what has arrived and calls on_message(template_id, block_length, body) for
    // every complete message. Returns the number of messages handled.
    template <typename Fn>
    int poll(Fn&& on_message) {
        if (!client_.is_open()) {
            client_ = listener_.accept();
            if (client_.is_open()) {
                in_len_ = 0;
                std::printf("[broker] order-entry client connected\n");
            }
            return client_.is_open() ? 1 : 0;
        }
        const int n = client_.read(reinterpret_cast<char*>(in_) + in_len_, CAPACITY - in_len_);
        if (n < 0) {
            std::printf("[broker] order-entry client disconnected\n");
            client_.close();
            return 0;
        }
        in_len_ += n;
        int pos = 0, handled = 0;
        while (in_len_ - pos >= 4) {
            std::uint32_t len;
            std::memcpy(&len, in_ + pos, 4);
            if (len < sbe::HEADER || len > 4096) { // not our protocol: drop the connection
                client_.close();
                return handled;
            }
            if (in_len_ - pos - 4 < static_cast<int>(len)) break; // incomplete
            const std::uint8_t* m = in_ + pos + 4;
            const auto block = sbe::get<std::uint16_t>(m, 0), templ = sbe::get<std::uint16_t>(m, 2);
            if (sbe::get<std::uint16_t>(m, 4) == sbe::SCHEMA_ID && sbe::HEADER + block <= static_cast<int>(len)) {
                on_message(templ, block, m + sbe::HEADER);
                ++handled;
            }
            pos += 4 + static_cast<int>(len);
        }
        if (pos > 0) {
            std::memmove(in_, in_ + pos, static_cast<std::size_t>(in_len_ - pos));
            in_len_ -= pos;
        }
        return handled;
    }

    // Sends one SBE message (header + block), length-prefixed. False if no client.
    bool send(const std::uint8_t* msg, int len) {
        if (!client_.is_open()) return false;
        std::uint8_t frame[4 + 512];
        const auto l = static_cast<std::uint32_t>(len);
        std::memcpy(frame, &l, 4);
        std::memcpy(frame + 4, msg, static_cast<std::size_t>(len));
        return client_.write_all(reinterpret_cast<const char*>(frame), 4 + len);
    }

private:
    static constexpr int CAPACITY = 64 * 1024;
    net::TcpListener listener_;
    net::TcpConnection client_;
    std::uint8_t in_[CAPACITY];
    int in_len_ = 0;
};

} // namespace tp::broker

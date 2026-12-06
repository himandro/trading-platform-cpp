#pragma once
// MiniHttpServer: a tiny HTTP/1.1 server for operational endpoints (GET only, one request per connection),
// running on its own thread so it never touches a latency-critical loop. Enough for the ops console's
// "GET /stats"; not a general web server.
//
//   MiniHttpServer http(9877, [](std::string_view path) -> HttpResponse { ... });

#include "tp/net/net.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <string>
#include <string_view>
#include <thread>

namespace tp::net {

struct HttpResponse {
    int status = 200;
    std::string body;
    std::string content_type = "application/json";
};

class MiniHttpServer {
public:
    using Handler = std::function<HttpResponse(std::string_view path)>;

    // Port 0 picks a free port (see port()). `tick` (optional) runs about every 10 ms on the server thread.
    MiniHttpServer(std::uint16_t port, Handler handler, std::function<void()> tick = {})
        : listener_("127.0.0.1", port), handler_(std::move(handler)), tick_(std::move(tick)), thread_([this] { loop(); }) {}

    MiniHttpServer(const MiniHttpServer&) = delete;
    MiniHttpServer& operator=(const MiniHttpServer&) = delete;

    ~MiniHttpServer() {
        running_ = false;
        thread_.join();
    }

    std::uint16_t port() const { return listener_.port(); }

private:
    void loop() {
        while (running_.load(std::memory_order_relaxed)) {
            TcpConnection c = listener_.accept();
            if (c.is_open()) serve(c);
            else std::this_thread::sleep_for(std::chrono::milliseconds(10)); // not latency-critical
            if (tick_) tick_();
        }
    }

    void serve(TcpConnection& c) {
        std::string req;
        char buf[2048];
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (req.find("\r\n\r\n") == std::string::npos && req.size() < 16 * 1024) {
            const int n = c.read(buf, sizeof buf);
            if (n < 0 || std::chrono::steady_clock::now() > deadline) return;
            if (n == 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            else req.append(buf, static_cast<std::size_t>(n));
        }
        // request line: METHOD SP PATH SP VERSION
        const auto sp1 = req.find(' '), sp2 = req.find(' ', sp1 + 1);
        HttpResponse r;
        if (sp1 == std::string::npos || sp2 == std::string::npos) {
            r = {400, "{\"error\":\"bad request\"}"};
        } else if (req.compare(0, sp1, "GET") != 0) {
            r = {405, "{\"error\":\"use GET\"}"};
        } else {
            std::string_view path(req.data() + sp1 + 1, sp2 - sp1 - 1);
            if (const auto q = path.find('?'); q != std::string_view::npos) path = path.substr(0, q);
            r = handler_(path);
        }
        const char* reason = r.status == 200 ? "OK" : r.status == 404 ? "Not Found" : r.status == 405 ? "Method Not Allowed" : "Error";
        std::string out = "HTTP/1.1 " + std::to_string(r.status) + " " + reason + "\r\nContent-Type: " + r.content_type +
                          "\r\nContent-Length: " + std::to_string(r.body.size()) + "\r\nConnection: close\r\n\r\n" + r.body;
        c.write_all(out.data(), static_cast<int>(out.size()));
        c.close();
    }

    TcpListener listener_;
    Handler handler_;
    std::function<void()> tick_;
    std::atomic<bool> running_{true};
    std::thread thread_; // last: starts after everything above is constructed
};

} // namespace tp::net

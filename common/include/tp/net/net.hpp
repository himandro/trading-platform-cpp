#pragma once
// Small, non-blocking socket wrappers for Windows (Winsock) and POSIX. Just what the exchange and broker need:
//
//   TcpListener   accept connections without blocking
//   TcpConnection read whatever has arrived (never blocks), write a whole message
//   UdpSender     send datagrams to a unicast address or a multicast group (on the loopback interface)
//   UdpReceiver   receive datagrams without blocking (tests and tools)
//
// TCP connections use TCP_NODELAY: small messages go out immediately instead of waiting to be batched (Nagle).

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

namespace tp::net {

#if defined(_WIN32)
using socket_t = SOCKET;
inline constexpr socket_t INVALID = INVALID_SOCKET;
inline int last_error() { return WSAGetLastError(); }
inline bool would_block(int e) { return e == WSAEWOULDBLOCK; }
inline void close_socket(socket_t s) { closesocket(s); }
inline void set_nonblocking(socket_t s) {
    u_long on = 1;
    ioctlsocket(s, FIONBIO, &on);
}
// Winsock must be initialised once per process.
inline void init() {
    static const bool ok = [] {
        WSADATA d;
        return WSAStartup(MAKEWORD(2, 2), &d) == 0;
    }();
    if (!ok) throw std::runtime_error("WSAStartup failed");
}
#else
using socket_t = int;
inline constexpr socket_t INVALID = -1;
inline int last_error() { return errno; }
inline bool would_block(int e) { return e == EAGAIN || e == EWOULDBLOCK; }
inline void close_socket(socket_t s) { ::close(s); }
inline void set_nonblocking(socket_t s) { fcntl(s, F_SETFL, fcntl(s, F_GETFL, 0) | O_NONBLOCK); }
inline void init() {}
#endif

inline sockaddr_in make_address(const std::string& host, std::uint16_t port) {
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (inet_pton(AF_INET, host.c_str(), &a.sin_addr) != 1) throw std::invalid_argument("bad IPv4 address: " + host);
    return a;
}

inline bool is_multicast(const std::string& host) {
    const auto a = make_address(host, 0);
    const std::uint32_t ip = ntohl(a.sin_addr.s_addr);
    return (ip >> 28) == 0xE; // 224.0.0.0/4
}

// Owns a socket handle; closes it on destruction. Move-only.
class Socket {
public:
    Socket() = default;
    explicit Socket(socket_t s) : s_(s) {}
    Socket(Socket&& o) noexcept : s_(std::exchange(o.s_, INVALID)) {}
    Socket& operator=(Socket&& o) noexcept {
        if (this != &o) {
            close();
            s_ = std::exchange(o.s_, INVALID);
        }
        return *this;
    }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    ~Socket() { close(); }

    void close() {
        if (s_ != INVALID) close_socket(std::exchange(s_, INVALID));
    }
    bool valid() const { return s_ != INVALID; }
    socket_t get() const { return s_; }

private:
    socket_t s_ = INVALID;
};

// ---------------------------------------------------------------------------------------------- TCP

class TcpConnection {
public:
    TcpConnection() = default;
    explicit TcpConnection(Socket s) : s_(std::move(s)) {
        if (!s_.valid()) return;
        set_nonblocking(s_.get());
        int on = 1;
        setsockopt(s_.get(), IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&on), sizeof on);
    }

    // Blocking connect, then switches to non-blocking.
    static TcpConnection connect(const std::string& host, std::uint16_t port) {
        init();
        Socket s(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
        const auto a = make_address(host, port);
        if (::connect(s.get(), reinterpret_cast<const sockaddr*>(&a), sizeof a) != 0) {
            throw std::runtime_error("connect to " + host + ":" + std::to_string(port) + " failed");
        }
        return TcpConnection(std::move(s));
    }

    // Bytes read (> 0), 0 if nothing has arrived yet, -1 if the connection is closed or broken.
    int read(char* buf, int len) {
        if (!s_.valid()) return -1;
        const int n = ::recv(s_.get(), buf, len, 0);
        if (n > 0) return n;
        if (n == 0) return -1; // orderly shutdown by the peer
        return would_block(last_error()) ? 0 : -1;
    }

    // Writes the whole buffer (waits if the socket's send buffer is full). False if the connection broke.
    bool write_all(const char* data, int len) {
        while (len > 0) {
            if (!s_.valid()) return false;
            const int n = ::send(s_.get(), data, len, 0);
            if (n > 0) {
                data += n;
                len -= n;
            } else if (n < 0 && !would_block(last_error())) {
                return false;
            }
        }
        return true;
    }

    bool is_open() const { return s_.valid(); }
    void close() { s_.close(); }

private:
    Socket s_;
};

class TcpListener {
public:
    // Port 0 picks a free port; see port().
    TcpListener(const std::string& host, std::uint16_t port) {
        init();
        s_ = Socket(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
        int on = 1;
        setsockopt(s_.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&on), sizeof on);
        const auto a = make_address(host, port);
        if (::bind(s_.get(), reinterpret_cast<const sockaddr*>(&a), sizeof a) != 0 || ::listen(s_.get(), 8) != 0) {
            throw std::runtime_error("cannot listen on " + host + ":" + std::to_string(port));
        }
        set_nonblocking(s_.get());
    }

    // A new connection, or an invalid one if nobody is waiting.
    TcpConnection accept() {
        const socket_t c = ::accept(s_.get(), nullptr, nullptr);
        return c == INVALID ? TcpConnection() : TcpConnection(Socket(c));
    }

    std::uint16_t port() const {
        sockaddr_in a{};
        socklen_t len = sizeof a;
        getsockname(s_.get(), reinterpret_cast<sockaddr*>(&a), &len);
        return ntohs(a.sin_port);
    }

private:
    Socket s_;
};

// ---------------------------------------------------------------------------------------------- UDP

class UdpSender {
public:
    UdpSender(const std::string& host, std::uint16_t port) : to_(make_address(host, port)) {
        init();
        s_ = Socket(::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP));
        set_nonblocking(s_.get());
        if (is_multicast(host)) {
            // Send on the loopback interface, TTL 1 (never leaves the machine), and deliver to local listeners.
            in_addr lo{};
            inet_pton(AF_INET, "127.0.0.1", &lo);
            setsockopt(s_.get(), IPPROTO_IP, IP_MULTICAST_IF, reinterpret_cast<const char*>(&lo), sizeof lo);
            int ttl = 1, loop = 1;
            setsockopt(s_.get(), IPPROTO_IP, IP_MULTICAST_TTL, reinterpret_cast<const char*>(&ttl), sizeof ttl);
            setsockopt(s_.get(), IPPROTO_IP, IP_MULTICAST_LOOP, reinterpret_cast<const char*>(&loop), sizeof loop);
        }
    }

    // Never blocks: if the OS can't take the datagram it is counted as dropped (UDP has no retransmission).
    bool send(const void* data, int len) {
        const int n = ::sendto(s_.get(), static_cast<const char*>(data), len, 0, reinterpret_cast<const sockaddr*>(&to_), sizeof to_);
        if (n == len) {
            ++sent_;
            return true;
        }
        ++dropped_;
        return false;
    }

    std::uint64_t sent() const { return sent_; }
    std::uint64_t dropped() const { return dropped_; }

private:
    Socket s_;
    sockaddr_in to_;
    std::uint64_t sent_ = 0, dropped_ = 0;
};

class UdpReceiver {
public:
    // Unicast: binds host:port (port 0 = any free port). Multicast: binds the port and joins the group on loopback.
    UdpReceiver(const std::string& host, std::uint16_t port) {
        init();
        s_ = Socket(::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP));
        int on = 1;
        setsockopt(s_.get(), SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&on), sizeof on);
        int rcvbuf = 8 << 20;
        setsockopt(s_.get(), SOL_SOCKET, SO_RCVBUF, reinterpret_cast<const char*>(&rcvbuf), sizeof rcvbuf);
        const bool mc = is_multicast(host);
        const auto a = mc ? make_address("0.0.0.0", port) : make_address(host, port);
        if (::bind(s_.get(), reinterpret_cast<const sockaddr*>(&a), sizeof a) != 0) {
            throw std::runtime_error("cannot bind UDP " + host + ":" + std::to_string(port));
        }
        if (mc) {
            ip_mreq m{};
            inet_pton(AF_INET, host.c_str(), &m.imr_multiaddr);
            inet_pton(AF_INET, "127.0.0.1", &m.imr_interface);
            setsockopt(s_.get(), IPPROTO_IP, IP_ADD_MEMBERSHIP, reinterpret_cast<const char*>(&m), sizeof m);
        }
        set_nonblocking(s_.get());
    }

    // Bytes of one datagram, or 0 if none is waiting.
    int receive(char* buf, int len) {
        const int n = ::recvfrom(s_.get(), buf, len, 0, nullptr, nullptr);
        return n > 0 ? n : 0;
    }

    std::uint16_t port() const {
        sockaddr_in a{};
        socklen_t len = sizeof a;
        getsockname(s_.get(), reinterpret_cast<sockaddr*>(&a), &len);
        return ntohs(a.sin_port);
    }

private:
    Socket s_;
};

} // namespace tp::net

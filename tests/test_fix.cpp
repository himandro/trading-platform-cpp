#include "test.hpp"
#include "tp/fix/fix_session.hpp"

#include <algorithm>
#include <string>
#include <vector>

using namespace tp::fix;

namespace {
std::string pipes(std::string_view m) { // SOH -> '|' for readable assertions
    std::string s(m);
    std::replace(s.begin(), s.end(), SOH, '|');
    return s;
}
} // namespace

TEST_CASE("fix: UTC timestamp formatting") {
    char buf[32];
    CHECK_EQ(std::string(buf, format_utc_millis(0, buf)), std::string("19700101-00:00:00.000"));
    CHECK_EQ(std::string(buf, format_utc_millis(1'709'251'199'999, buf)), std::string("20240229-23:59:59.999")); // leap day
    CHECK_EQ(std::string(buf, format_utc_millis(4'102'444'800'123, buf)), std::string("21000101-00:00:00.123"));
}

TEST_CASE("fix: writer frames the message, body length and checksum") {
    FixWriter w;
    w.reset().field_char(tag::MsgType, '0').field(tag::SenderCompID, "A").field(tag::TargetCompID, "B").field(tag::MsgSeqNum, 7);
    const std::string raw(w.finish()); // finish() once per message
    const std::string m = pipes(raw);
    // body = "35=0|49=A|56=B|34=7|" = 20 bytes
    CHECK_EQ(m.substr(0, 15), std::string("8=FIX.4.4|9=20|"));
    // checksum: byte sum of everything before "10=" mod 256, three digits
    unsigned sum = 0;
    for (std::size_t i = 0; i + 7 < raw.size(); ++i) sum += static_cast<unsigned char>(raw[i]);
    char expected[8];
    std::snprintf(expected, sizeof expected, "10=%03u|", sum % 256);
    CHECK_EQ(m.substr(m.size() - 7), std::string(expected));
}

TEST_CASE("fix: decimals written and read back") {
    FixWriter w;
    w.reset().decimal(44, 150025, 2).decimal(31, 150050, 2).decimal(6, 15000000, 4).decimal(32, 0, 2).decimal(99, -125, 2);
    const std::string raw(w.finish());
    const std::string m = pipes(raw);
    CHECK(m.find("|44=1500.25|") != std::string::npos);
    CHECK(m.find("|31=1500.5|") != std::string::npos);
    CHECK(m.find("|6=1500|") != std::string::npos);
    CHECK(m.find("|32=0|") != std::string::npos);
    CHECK(m.find("|99=-1.25|") != std::string::npos);

    FixReader r;
    CHECK(r.parse(raw.data(), static_cast<int>(raw.size())));
    CHECK_EQ(r.get_decimal(44, 2, -1), 150025);
    CHECK_EQ(r.get_decimal(31, 2, -1), 150050);
    CHECK_EQ(r.get_decimal(44, 0, -1), 1500);   // extra digits truncated
    CHECK_EQ(r.get_decimal(99, 2, -1), -125);
    CHECK_EQ(r.get_decimal(12345, 2, -1), -1);  // missing
    // BodyLength counts the bytes from after "9=...|" up to (not including) "10="
    const std::size_t body_start = raw.find('', raw.find("9=")) + 1;
    CHECK_EQ(r.get_long(9, -1), static_cast<std::int64_t>(raw.size() - 7 - body_start));
}

// ---- two sessions talking through in-memory pipes

namespace {
struct Pipe {
    std::string data;
};

struct MemTransport {
    Pipe* in;
    Pipe* out;
    bool open = true;
    int read(char* b, int len) {
        if (!open) return -1;
        const int n = std::min<int>(len, static_cast<int>(in->data.size()));
        std::copy_n(in->data.data(), n, b);
        in->data.erase(0, static_cast<std::size_t>(n));
        return n;
    }
    bool write_all(const char* d, int len) {
        if (!open) return false;
        out->data.append(d, static_cast<std::size_t>(len));
        return true;
    }
    void close() { open = false; }
};

struct RecordingApp {
    std::vector<std::string> events;
    template <typename S> void on_logon(S&) { events.push_back("logon"); }
    template <typename S> void on_app_message(S&, const FixReader& m) { events.push_back("app:" + std::string(m.get(tag::ClOrdID))); }
    template <typename S> void on_disconnect(S&, std::string_view why) { events.push_back("down:" + std::string(why)); }
};
} // namespace

TEST_CASE("fix session: logon, application message, logout") {
    Pipe a_to_b, b_to_a;
    MemTransport ta{&b_to_a, &a_to_b}, tb{&a_to_b, &b_to_a};
    RecordingApp app_a, app_b;
    FixSession<MemTransport, RecordingApp> initiator({"BROKER", "EXCHANGE", 30, true, true}, app_a);
    FixSession<MemTransport, RecordingApp> acceptor({"EXCHANGE", "BROKER", 30, true, false}, app_b);
    acceptor.start(&tb);
    initiator.start(&ta);                       // sends Logon
    acceptor.poll();                            // answers Logon, becomes active
    initiator.poll();
    CHECK(initiator.active());
    CHECK(acceptor.active());

    initiator.begin('D').field(tag::ClOrdID, 42).field(tag::Symbol, "INFY");
    CHECK(initiator.send());
    acceptor.poll();
    CHECK((app_b.events == std::vector<std::string>{"logon", "app:42"}));

    initiator.logout("bye");
    acceptor.poll();                            // confirms and disconnects
    initiator.poll();
    CHECK(initiator.state() == SessionState::Disconnected);
    CHECK(acceptor.state() == SessionState::Disconnected);
    CHECK_EQ(app_a.events.back(), std::string("down:logout confirmed"));
}

TEST_CASE("fix session: wrong CompID and garbage are rejected") {
    Pipe a_to_b, b_to_a;
    MemTransport ta{&b_to_a, &a_to_b}, tb{&a_to_b, &b_to_a};
    RecordingApp app_a, app_b;
    FixSession<MemTransport, RecordingApp> initiator({"STRANGER", "EXCHANGE", 30, true, true}, app_a);
    FixSession<MemTransport, RecordingApp> acceptor({"EXCHANGE", "BROKER", 30, true, false}, app_b);
    acceptor.start(&tb);
    initiator.start(&ta);
    acceptor.poll();
    CHECK(acceptor.state() == SessionState::Disconnected);
    CHECK_EQ(acceptor.last_disconnect_reason(), std::string("CompID problem"));

    Pipe junk_in, junk_out;
    junk_in.data = "hello world, not FIX";
    MemTransport tj{&junk_in, &junk_out};
    RecordingApp app_j;
    FixSession<MemTransport, RecordingApp> s({"EXCHANGE", "BROKER", 30, true, false}, app_j);
    s.start(&tj);
    s.poll();
    CHECK_EQ(s.last_disconnect_reason(), std::string("garbled data on the wire"));
}

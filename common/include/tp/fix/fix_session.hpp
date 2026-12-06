#pragma once
// FixSession: the FIX 4.4 session layer. A port of the Java FixSession, which interoperates with QuickFIX/J.
//
//   * Logon / Logout handshake, heartbeats, test requests, timeouts
//   * Sequence numbers in both directions, gap detection with ResendRequest, SequenceReset
//   * Framing ("8=...|9=<len>|...|10=nnn|") and checksum validation
//
// Single-threaded and non-blocking: call poll() from the owner's loop; send application messages from the same
// thread with begin(type) ... send().
//
// Template parameters (resolved at compile time, no virtual calls):
//   Transport: int read(char*, int) -> bytes / 0 nothing yet / -1 closed;  bool write_all(const char*, int);  void close()
//   App:       void on_logon(Session&);  void on_app_message(Session&, const FixReader&);
//              void on_disconnect(Session&, std::string_view reason)
//
// Limitations, as in the Java version: sequence numbers live in memory (reset on logon), and a ResendRequest is
// answered with SequenceReset-GapFill (messages are not stored for replay).

#include "tp/clock.hpp"
#include "tp/fix/fix_reader.hpp"
#include "tp/fix/fix_tags.hpp"
#include "tp/fix/fix_writer.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <string_view>

namespace tp::fix {

struct SessionConfig {
    std::string sender_comp_id;
    std::string target_comp_id;
    int heartbeat_secs = 30;
    bool reset_seq_num_on_logon = true;
    bool initiator = false;
};

enum class SessionState { Disconnected, AwaitingLogon, LogonSent, Active, LogoutSent };

template <typename Transport, typename App>
class FixSession {
public:
    FixSession(SessionConfig cfg, App& app) : cfg_(std::move(cfg)), app_(app), heartbeat_ns_(cfg_.heartbeat_secs * 1'000'000'000LL) {}

    // Attaches a connected transport. An initiator sends Logon right away; an acceptor waits for one.
    void start(Transport* t) {
        transport_ = t;
        in_len_ = 0;
        test_request_outstanding_ = false;
        resend_requested_up_to_ = 0;
        heartbeat_ns_ = cfg_.heartbeat_secs * 1'000'000'000LL;
        last_sent_ns_ = last_received_ns_ = now_ns();
        if (cfg_.reset_seq_num_on_logon) next_out_ = next_in_ = 1;
        if (cfg_.initiator) {
            state_ = SessionState::LogonSent;
            send_logon();
        } else {
            state_ = SessionState::AwaitingLogon;
        }
    }

    // ---- sending application messages

    // Starts a message with the standard header. Add fields, then call send(). Only while active().
    FixWriter& begin(char msg_type) { return header(msg_type, next_out_); }

    bool send() { return transmit(true); }

    void logout(std::string_view text = {}) {
        if (state_ == SessionState::Disconnected) return;
        header('5', next_out_);
        if (!text.empty()) writer_.field(tag::Text, text);
        if (transmit(true)) state_ = SessionState::LogoutSent;
    }

    // ---- receiving

    // Reads what has arrived, handles complete messages, runs timers. Returns the number of messages handled.
    int poll() {
        if (state_ == SessionState::Disconnected) return 0;
        const int n = transport_->read(in_ + in_len_, IN_CAPACITY - in_len_);
        if (n < 0) {
            disconnect("connection closed by peer");
            return 0;
        }
        in_len_ += n;
        int work = 0, pos = 0;
        while (state_ != SessionState::Disconnected) {
            const int frame = frame_length(pos);
            if (frame == 0) break;
            if (frame < 0) {
                disconnect("garbled data on the wire");
                return work;
            }
            if (checksum_ok(pos, frame)) {
                on_message(pos, frame);
                ++work;
            } // a bad checksum is ignored; the gap is recovered through a ResendRequest
            pos += frame;
        }
        if (state_ == SessionState::Disconnected) return work;
        if (pos > 0) {
            std::memmove(in_, in_ + pos, static_cast<std::size_t>(in_len_ - pos));
            in_len_ -= pos;
        }
        if (in_len_ == IN_CAPACITY) {
            disconnect("inbound message too large");
            return work;
        }
        check_timers();
        return work;
    }

    SessionState state() const { return state_; }
    bool active() const { return state_ == SessionState::Active; }
    // Steady-clock nanoseconds when the message being processed was parsed (for processing-time measurement).
    std::int64_t last_received_ns() const { return last_received_ns_; }
    const std::string& last_disconnect_reason() const { return disconnect_reason_; }
    const SessionConfig& config() const { return cfg_; }

private:
    static constexpr int IN_CAPACITY = 64 * 1024;

    FixWriter& header(char msg_type, std::int64_t seq) {
        return writer_.reset()
            .field_char(tag::MsgType, msg_type)
            .field(tag::SenderCompID, cfg_.sender_comp_id)
            .field(tag::TargetCompID, cfg_.target_comp_id)
            .field(tag::MsgSeqNum, seq)
            .timestamp(tag::SendingTime, epoch_millis());
    }

    bool transmit(bool consumes_seq) {
        const std::string_view msg = writer_.finish();
        if (!transport_->write_all(msg.data(), static_cast<int>(msg.size()))) {
            disconnect("write failed");
            return false;
        }
        if (consumes_seq) ++next_out_;
        last_sent_ns_ = now_ns();
        return true;
    }

    void send_logon() {
        header('A', next_out_).field(tag::EncryptMethod, 0).field(tag::HeartBtInt, cfg_.heartbeat_secs);
        if (cfg_.reset_seq_num_on_logon) writer_.field_char(tag::ResetSeqNumFlag, 'Y');
        transmit(true);
    }

    void send_heartbeat(const FixReader* test_request) {
        header('0', next_out_);
        if (test_request && test_request->has(tag::TestReqID)) writer_.field(tag::TestReqID, test_request->get(tag::TestReqID));
        transmit(true);
    }

    void send_test_request() {
        header('1', next_out_).field(tag::TestReqID, ++test_request_counter_);
        transmit(true);
        test_request_outstanding_ = true;
        test_request_sent_ns_ = now_ns();
    }

    void send_resend_request(std::int64_t from) {
        header('2', next_out_).field(tag::BeginSeqNo, from).field(tag::EndSeqNo, 0);
        transmit(true);
    }

    // We don't store sent messages: answer a ResendRequest by gap-filling up to our next sequence number.
    void send_gap_fill(std::int64_t begin) {
        if (begin < 1) begin = 1;
        if (begin >= next_out_) return;
        header('4', begin)
            .field_char(tag::PossDupFlag, 'Y')
            .timestamp(tag::OrigSendingTime, epoch_millis())
            .field_char(tag::GapFillFlag, 'Y')
            .field(tag::NewSeqNo, next_out_);
        transmit(false);
    }

    // Length of the complete message at pos: 0 = incomplete, -1 = not a FIX frame.
    int frame_length(int pos) const {
        const int avail = in_len_ - pos;
        if (avail < 2) return 0;
        if (in_[pos] != '8' || in_[pos + 1] != '=') return -1;
        int i = pos + 2;
        const int scan_limit = std::min(in_len_, pos + 32);
        while (i < scan_limit && in_[i] != SOH) ++i;
        if (i >= scan_limit) return in_len_ >= pos + 32 ? -1 : 0;
        ++i;
        if (i + 2 > in_len_) return 0;
        if (in_[i] != '9' || in_[i + 1] != '=') return -1;
        i += 2;
        int body = 0, digits = 0;
        while (i < in_len_ && in_[i] != SOH) {
            const int d = in_[i] - '0';
            if (d < 0 || d > 9 || ++digits > 7) return -1;
            body = body * 10 + d;
            ++i;
        }
        if (i >= in_len_) return 0;
        if (digits == 0) return -1;
        const int total = (i + 1 - pos) + body + 7; // + "10=nnn|"
        if (total > IN_CAPACITY) return -1;
        if (pos + total > in_len_) return 0;
        const int t = pos + total - 7;
        if (in_[t] != '1' || in_[t + 1] != '0' || in_[t + 2] != '=' || in_[pos + total - 1] != SOH) return -1;
        return total;
    }

    bool checksum_ok(int pos, int frame) const {
        const int t = pos + frame - 7;
        unsigned sum = 0;
        for (int i = pos; i < t; ++i) sum += static_cast<unsigned char>(in_[i]);
        const int expected = (in_[t + 3] - '0') * 100 + (in_[t + 4] - '0') * 10 + (in_[t + 5] - '0');
        return static_cast<int>(sum & 0xFF) == expected;
    }

    void on_message(int pos, int frame) {
        if (!reader_.parse(in_ + pos, frame)) {
            disconnect("unparseable message");
            return;
        }
        last_received_ns_ = now_ns();
        test_request_outstanding_ = false;

        if (reader_.get(tag::SenderCompID) != cfg_.target_comp_id || reader_.get(tag::TargetCompID) != cfg_.sender_comp_id) {
            logout_and_disconnect("CompID problem");
            return;
        }
        const char type = reader_.msg_type();
        const std::int64_t seq = reader_.get_long(tag::MsgSeqNum, -1);
        if (seq <= 0) {
            logout_and_disconnect("MsgSeqNum missing or invalid");
            return;
        }
        if ((state_ == SessionState::AwaitingLogon || state_ == SessionState::LogonSent) && type != 'A') {
            logout_and_disconnect("first message was not Logon");
            return;
        }
        if (type == 'A' && reader_.get_char(tag::ResetSeqNumFlag, 'N') == 'Y') next_in_ = seq; // counterparty reset
        if (type == '4' && reader_.get_char(tag::GapFillFlag, 'N') != 'Y') {                  // SequenceReset-Reset
            const std::int64_t ns = reader_.get_long(tag::NewSeqNo, -1);
            if (ns > next_in_) next_in_ = ns;
            return;
        }
        if (seq < next_in_) {
            if (reader_.get_char(tag::PossDupFlag, 'N') == 'Y') return; // duplicate, already processed
            logout_and_disconnect("MsgSeqNum too low");
            return;
        }
        if (seq > next_in_) { // gap: handle what matters for the session, ask for the rest again
            if (type == 'A') on_logon();
            if (type == '5') {
                on_logout();
                return;
            }
            if (seq > resend_requested_up_to_) {
                send_resend_request(next_in_);
                resend_requested_up_to_ = seq;
            }
            return;
        }
        ++next_in_;
        switch (type) {
            case 'A': on_logon(); break;
            case '0': break;
            case '1': send_heartbeat(&reader_); break;
            case '2': send_gap_fill(reader_.get_long(tag::BeginSeqNo, next_out_)); break;
            case '3': break; // session-level reject: nothing to do in this minimal engine
            case '4': {
                const std::int64_t ns = reader_.get_long(tag::NewSeqNo, -1);
                if (ns > next_in_) next_in_ = ns;
                break;
            }
            case '5': on_logout(); break;
            default:
                if (state_ == SessionState::Active) app_.on_app_message(*this, reader_);
        }
    }

    void on_logon() {
        if (state_ == SessionState::AwaitingLogon) {
            const std::int64_t hb = reader_.get_long(tag::HeartBtInt, cfg_.heartbeat_secs);
            if (hb > 0) heartbeat_ns_ = hb * 1'000'000'000LL;
            send_logon();
            state_ = SessionState::Active;
            app_.on_logon(*this);
        } else if (state_ == SessionState::LogonSent) {
            state_ = SessionState::Active;
            app_.on_logon(*this);
        }
    }

    void on_logout() {
        if (state_ != SessionState::LogoutSent) {
            header('5', next_out_);
            transmit(true);
            disconnect("logout by counterparty");
        } else {
            disconnect("logout confirmed");
        }
    }

    void check_timers() {
        const std::int64_t now = now_ns();
        if (state_ == SessionState::Active && now - last_sent_ns_ >= heartbeat_ns_) send_heartbeat(nullptr);
        if (state_ == SessionState::Disconnected) return;
        const std::int64_t idle = now - last_received_ns_;
        if (state_ != SessionState::Active) {
            if (idle >= 2 * heartbeat_ns_) disconnect("timed out waiting for logon/logout");
            return;
        }
        if (test_request_outstanding_) {
            if (now - test_request_sent_ns_ >= heartbeat_ns_) disconnect("heartbeat timeout");
        } else if (idle >= heartbeat_ns_ + heartbeat_ns_ / 5) {
            send_test_request();
        }
    }

    void logout_and_disconnect(std::string_view reason) {
        header('5', next_out_).field(tag::Text, reason);
        transmit(true);
        disconnect(reason);
    }

    void disconnect(std::string_view reason) {
        if (state_ == SessionState::Disconnected) return;
        state_ = SessionState::Disconnected;
        disconnect_reason_ = std::string(reason);
        if (transport_) transport_->close();
        app_.on_disconnect(*this, reason);
    }

    SessionConfig cfg_;
    App& app_;
    Transport* transport_ = nullptr;
    FixWriter writer_;
    FixReader reader_;
    SessionState state_ = SessionState::Disconnected;
    std::int64_t next_out_ = 1, next_in_ = 1;
    std::int64_t heartbeat_ns_;
    std::int64_t last_sent_ns_ = 0, last_received_ns_ = 0;
    bool test_request_outstanding_ = false;
    std::int64_t test_request_sent_ns_ = 0, test_request_counter_ = 0, resend_requested_up_to_ = 0;
    std::string disconnect_reason_;
    char in_[IN_CAPACITY];
    int in_len_ = 0;
};

} // namespace tp::fix

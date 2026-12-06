#pragma once
// FixWriter: builds one FIX message in a fixed buffer, without allocating.
//
// Fields are appended as "tag=value<SOH>". FIX needs the body length *before* the body, so the writer leaves
// room at the front of the buffer and finish() writes "8=FIX.4.4|9=<length>|" right-aligned in front of the
// body, then appends "10=<checksum>|". The checksum is the byte sum of everything before it, modulo 256.

#include <chrono>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace tp::fix {

inline constexpr char SOH = '\x01';

// Writes epoch milliseconds as FIX UTCTimestamp "YYYYMMDD-HH:MM:SS.sss" (21 chars). No gmtime, no locks.
inline int format_utc_millis(std::int64_t epoch_ms, char* out) {
    std::int64_t days = epoch_ms / 86'400'000;
    std::int64_t ms = epoch_ms % 86'400'000;
    if (ms < 0) { ms += 86'400'000; --days; }
    // civil-from-days (Howard Hinnant's algorithm): days since 1970-01-01 -> year, month, day
    days += 719'468;
    const std::int64_t era = (days >= 0 ? days : days - 146'096) / 146'097;
    const std::int64_t doe = days - era * 146'097;
    const std::int64_t yoe = (doe - doe / 1460 + doe / 36'524 - doe / 146'096) / 365;
    const std::int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const std::int64_t mp = (5 * doy + 2) / 153;
    const std::int64_t d = doy - (153 * mp + 2) / 5 + 1;
    const std::int64_t m = mp < 10 ? mp + 3 : mp - 9;
    const std::int64_t y = yoe + era * 400 + (m <= 2);
    const auto put = [&](int pos, std::int64_t v, int digits) {
        for (int i = digits - 1; i >= 0; --i, v /= 10) out[pos + i] = static_cast<char>('0' + v % 10);
    };
    put(0, y, 4); put(4, m, 2); put(6, d, 2);
    out[8] = '-';
    put(9, ms / 3'600'000, 2); out[11] = ':';
    put(12, ms / 60'000 % 60, 2); out[14] = ':';
    put(15, ms / 1000 % 60, 2); out[17] = '.';
    put(18, ms % 1000, 3);
    return 21;
}

inline std::int64_t epoch_millis() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

class FixWriter {
public:
    explicit FixWriter(std::string_view begin_string = "FIX.4.4") {
        prefix_len_ = 0;
        for (char c : std::string_view("8=")) prefix_[prefix_len_++] = c;
        for (char c : begin_string) prefix_[prefix_len_++] = c;
        prefix_[prefix_len_++] = SOH;
        prefix_[prefix_len_++] = '9';
        prefix_[prefix_len_++] = '=';
        reset();
    }

    FixWriter& reset() {
        pos_ = RESERVE;
        return *this;
    }

    FixWriter& field(int tag, std::int64_t v) {
        put_tag(tag);
        put_int(v);
        buf_[pos_++] = SOH;
        return *this;
    }

    FixWriter& field(int tag, std::string_view v) {
        put_tag(tag);
        std::memcpy(buf_ + pos_, v.data(), v.size());
        pos_ += static_cast<int>(v.size());
        buf_[pos_++] = SOH;
        return *this;
    }

    FixWriter& field_char(int tag, char c) {
        put_tag(tag);
        buf_[pos_++] = c;
        buf_[pos_++] = SOH;
        return *this;
    }

    // Fixed-point decimal: decimal(44, 150025, 2) writes "44=1500.25". Trailing zeros are dropped ("1500.5", "1500").
    FixWriter& decimal(int tag, std::int64_t mantissa, int scale) {
        put_tag(tag);
        if (mantissa < 0) { buf_[pos_++] = '-'; mantissa = -mantissa; }
        std::int64_t div = 1;
        for (int i = 0; i < scale; ++i) div *= 10;
        put_int(mantissa / div);
        std::int64_t frac = mantissa % div;
        if (frac != 0) {
            int digits = scale;
            while (frac % 10 == 0) { frac /= 10; --digits; }
            buf_[pos_++] = '.';
            for (int i = digits - 1; i >= 0; --i, frac /= 10) buf_[pos_ + i] = static_cast<char>('0' + frac % 10);
            pos_ += digits;
        }
        buf_[pos_++] = SOH;
        return *this;
    }

    FixWriter& timestamp(int tag, std::int64_t epoch_ms) {
        put_tag(tag);
        pos_ += format_utc_millis(epoch_ms, buf_ + pos_);
        buf_[pos_++] = SOH;
        return *this;
    }

    // Completes the message (BeginString, BodyLength, CheckSum) and returns it.
    std::string_view finish() {
        const int body_len = pos_ - RESERVE;
        char digits[12];
        int nd = 0;
        for (int v = body_len; v > 0 || nd == 0; v /= 10) digits[nd++] = static_cast<char>('0' + v % 10);
        start_ = RESERVE - 1 - nd - prefix_len_;
        std::memcpy(buf_ + start_, prefix_, prefix_len_);
        for (int i = 0; i < nd; ++i) buf_[RESERVE - 2 - i] = digits[i];
        buf_[RESERVE - 1] = SOH;
        unsigned sum = 0;
        for (int i = start_; i < pos_; ++i) sum += static_cast<unsigned char>(buf_[i]);
        sum &= 0xFF;
        buf_[pos_++] = '1';
        buf_[pos_++] = '0';
        buf_[pos_++] = '=';
        buf_[pos_++] = static_cast<char>('0' + sum / 100);
        buf_[pos_++] = static_cast<char>('0' + sum / 10 % 10);
        buf_[pos_++] = static_cast<char>('0' + sum % 10);
        buf_[pos_++] = SOH;
        return {buf_ + start_, static_cast<std::size_t>(pos_ - start_)};
    }

private:
    static constexpr int RESERVE = 32; // room for "8=FIX.4.4|9=nnnnn|"
    static constexpr int CAPACITY = 4096;

    void put_tag(int tag) {
        put_int(tag);
        buf_[pos_++] = '=';
    }

    void put_int(std::int64_t v) {
        if (v < 0) { buf_[pos_++] = '-'; v = -v; }
        char tmp[20];
        int n = 0;
        do { tmp[n++] = static_cast<char>('0' + v % 10); v /= 10; } while (v != 0);
        while (n) buf_[pos_++] = tmp[--n];
    }

    char buf_[CAPACITY];
    char prefix_[24];
    int prefix_len_ = 0, pos_ = RESERVE, start_ = 0;
};

} // namespace tp::fix

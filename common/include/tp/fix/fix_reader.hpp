#pragma once
// FixReader: indexes the fields of one received FIX message without copying it.
//
// parse() records where each "tag=value" sits in the caller's buffer; the get_* functions find a tag by a short
// linear scan (FIX order messages have a few dozen fields at most) and convert the value on demand.

#include "tp/fix/fix_tags.hpp"
#include "tp/fix/fix_writer.hpp"

#include <cstdint>
#include <string_view>

namespace tp::fix {

class FixReader {
public:
    static constexpr int MAX_FIELDS = 128;

    // Indexes a complete message. False if it isn't well formed.
    bool parse(const char* data, int len) {
        n_ = 0;
        int i = 0;
        while (i < len) {
            int tag = 0;
            int digits = 0;
            while (i < len && data[i] != '=') {
                const int d = data[i] - '0';
                if (d < 0 || d > 9 || ++digits > 6) return false;
                tag = tag * 10 + d;
                ++i;
            }
            if (i >= len || digits == 0 || n_ == MAX_FIELDS) return false;
            const int start = ++i;
            while (i < len && data[i] != SOH) ++i;
            if (i >= len) return false;
            fields_[n_++] = {tag, data + start, i - start};
            ++i;
        }
        return n_ > 0;
    }

    bool has(int tag) const { return find(tag) != nullptr; }

    std::string_view get(int tag) const {
        const Field* f = find(tag);
        return f ? std::string_view(f->value, static_cast<std::size_t>(f->len)) : std::string_view();
    }

    char msg_type() const { return get_char(tag::MsgType, '?'); }

    char get_char(int tag, char dflt) const {
        const Field* f = find(tag);
        return f && f->len > 0 ? f->value[0] : dflt;
    }

    std::int64_t get_long(int tag, std::int64_t dflt) const {
        const Field* f = find(tag);
        if (!f || f->len == 0) return dflt;
        std::int64_t v = 0;
        int i = 0;
        const bool neg = f->value[0] == '-';
        if (neg) i = 1;
        if (i == f->len) return dflt;
        for (; i < f->len; ++i) {
            const int d = f->value[i] - '0';
            if (d < 0 || d > 9) return dflt;
            v = v * 10 + d;
        }
        return neg ? -v : v;
    }

    // Decimal as a fixed-point mantissa: get_decimal(44, 2, -1) turns "1500.25" into 150025 and "1500.5" into 150050.
    // Digits beyond `scale` are truncated.
    std::int64_t get_decimal(int tag, int scale, std::int64_t dflt) const {
        const Field* f = find(tag);
        if (!f || f->len == 0) return dflt;
        int i = 0;
        const bool neg = f->value[0] == '-';
        if (neg) i = 1;
        std::int64_t v = 0;
        int frac = -1;
        bool any = false;
        for (; i < f->len; ++i) {
            const char c = f->value[i];
            if (c == '.') {
                if (frac >= 0) return dflt;
                frac = 0;
                continue;
            }
            const int d = c - '0';
            if (d < 0 || d > 9) return dflt;
            any = true;
            if (frac >= 0) {
                if (frac == scale) continue;
                ++frac;
            }
            v = v * 10 + d;
        }
        if (!any) return dflt;
        for (int k = frac < 0 ? 0 : frac; k < scale; ++k) v *= 10;
        return neg ? -v : v;
    }

    int field_count() const { return n_; }

private:
    struct Field {
        int tag;
        const char* value;
        int len;
    };

    const Field* find(int tag) const {
        for (int i = 0; i < n_; ++i) {
            if (fields_[i].tag == tag) return &fields_[i];
        }
        return nullptr;
    }

    Field fields_[MAX_FIELDS];
    int n_ = 0;
};

} // namespace tp::fix

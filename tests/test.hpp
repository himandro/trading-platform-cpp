#pragma once
// A minimal test framework: TEST_CASE registers a function, CHECK / CHECK_EQ record failures, test_main.cpp runs
// everything. Enough for this project, and nothing to download or learn.

#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace tp::test {

struct Case {
    const char* name;
    std::function<void()> fn;
};

inline std::vector<Case>& registry() {
    static std::vector<Case> cases;
    return cases;
}

inline int& failures() {
    static int n = 0;
    return n;
}

struct Register {
    Register(const char* name, std::function<void()> fn) { registry().push_back({name, std::move(fn)}); }
};

template <typename A, typename B>
void check_eq(const A& a, const B& b, const char* ea, const char* eb, const char* file, int line) {
    if (a == b) return;
    std::ostringstream os;
    os << "  " << file << ":" << line << ": CHECK_EQ(" << ea << ", " << eb << ") failed: " << a << " != " << b;
    std::puts(os.str().c_str());
    ++failures();
}

} // namespace tp::test

#define TP_CAT2(a, b) a##b
#define TP_CAT(a, b) TP_CAT2(a, b)
#define TEST_CASE(name)                                                                            \
    static void TP_CAT(test_fn_, __LINE__)();                                                      \
    static tp::test::Register TP_CAT(test_reg_, __LINE__)(name, &TP_CAT(test_fn_, __LINE__));     \
    static void TP_CAT(test_fn_, __LINE__)()

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr)) {                                                                             \
            std::printf("  %s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #expr);                 \
            ++tp::test::failures();                                                                \
        }                                                                                          \
    } while (0)

#define CHECK_EQ(a, b) tp::test::check_eq((a), (b), #a, #b, __FILE__, __LINE__)

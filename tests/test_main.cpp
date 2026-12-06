#include "test.hpp"

#include <chrono>
#include <cstring>

// Runs every TEST_CASE (or only those whose name contains argv[1]). Exit code 0 = all passed.
int main(int argc, char** argv) {
    const char* filter = argc > 1 ? argv[1] : nullptr;
    int run = 0, failed_cases = 0;
    for (const auto& c : tp::test::registry()) {
        if (filter && !std::strstr(c.name, filter)) continue;
        const int before = tp::test::failures();
        const auto t0 = std::chrono::steady_clock::now();
        c.fn();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
        const bool ok = tp::test::failures() == before;
        std::printf("%s %s (%lld ms)\n", ok ? "PASS" : "FAIL", c.name, static_cast<long long>(ms));
        ++run;
        if (!ok) ++failed_cases;
    }
    std::printf("\n%d test cases, %d failed\n", run, failed_cases);
    return failed_cases == 0 ? 0 : 1;
}

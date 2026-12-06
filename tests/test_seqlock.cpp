#include "test.hpp"
#include "tp/seqlock.hpp"

#include <atomic>
#include <thread>

namespace {
struct Wide { // 7 words: a reader that saw a mix of two writes would find unequal fields
    std::int64_t a, b, c, d, e, f, g;
};
} // namespace

TEST_CASE("seqlock: load returns what was stored") {
    tp::Seqlock<Wide> s;
    CHECK_EQ(s.load().a, 0);
    s.store(Wide{1, 2, 3, 4, 5, 6, 7});
    const Wide w = s.load();
    CHECK(w.a == 1 && w.d == 4 && w.g == 7);
    CHECK_EQ(s.version(), 2u); // the constructor's store + this one
}

TEST_CASE("seqlock: a reader never sees a torn value while the writer races it") {
    tp::Seqlock<Wide> s;
    std::atomic<bool> done{false};
    std::thread writer([&] {
        for (std::int64_t i = 1; i <= 2'000'000; ++i) s.store(Wide{i, i, i, i, i, i, i});
        done = true;
    });
    std::int64_t torn = 0, reads = 0, last = 0, backwards = 0;
    while (!done.load()) {
        const Wide w = s.load();
        ++reads;
        if (w.a != w.b || w.a != w.c || w.a != w.d || w.a != w.e || w.a != w.f || w.a != w.g) ++torn;
        if (w.a < last) ++backwards;
        last = w.a;
    }
    writer.join();
    CHECK(reads > 1000);
    CHECK_EQ(torn, 0);
    CHECK_EQ(backwards, 0);
    CHECK_EQ(s.load().a, 2'000'000);
}

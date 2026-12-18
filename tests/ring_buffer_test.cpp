// ring_buffer_test.cpp
//
// Correctness tests for marpul::RingBuffer. No test framework: a tiny CHECK
// macro and a non-zero exit code on failure, so it runs anywhere with
// `ctest` and under ThreadSanitizer / AddressSanitizer / UBSan.
//
// The stress tests verify, with N producers and one consumer:
//   * nothing is lost       (every (producer, seq) pair is received)
//   * nothing is duplicated (each pair is received exactly once)
//   * per-producer order    (each producer's sequence numbers arrive in order)
//   * payload integrity     (a checksum computed from the payload fields)
//   * counter consistency   (published() == consumed() == total sent)
//
// Scale: set MARPUL_TEST_SCALE (e.g. 0.1) to shrink the message counts for
// slow environments such as sanitizer builds.

#include "marpul/ring_buffer.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

static int g_failures = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "  CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

static double test_scale() {
    const char* s = std::getenv("MARPUL_TEST_SCALE");
    if (!s) return 1.0;
    double v = std::atof(s);
    return v > 0.0 ? v : 1.0;
}

// ---------------------------------------------------------------------------
// Single-threaded behaviour
// ---------------------------------------------------------------------------

static void test_empty_returns_false() {
    marpul::RingBuffer<16, 8> ring;
    bool called = false;
    CHECK(!ring.consume_one([&](const uint8_t*, uint32_t) { called = true; }));
    CHECK(!called);
    CHECK(ring.approx_fill() == 0);
}

static void test_fifo_order_across_many_laps() {
    constexpr size_t kCap = 16;
    marpul::RingBuffer<8, kCap> ring;
    uint64_t next_send = 0, next_recv = 0;

    // 1,000 laps of the ring, publishing and draining 10 at a time.
    for (int round = 0; round < 1000 * static_cast<int>(kCap) / 10; ++round) {
        for (int i = 0; i < 10; ++i) {
            uint64_t v = next_send++;
            CHECK(ring.publish(reinterpret_cast<const uint8_t*>(&v), sizeof(v)));
        }
        for (int i = 0; i < 10; ++i) {
            bool got = ring.consume_one([&](const uint8_t* d, uint32_t n) {
                CHECK(n == sizeof(uint64_t));
                uint64_t v;
                std::memcpy(&v, d, sizeof(v));
                CHECK(v == next_recv);
                ++next_recv;
            });
            CHECK(got);
        }
    }
    CHECK(next_send == next_recv);
    CHECK(ring.published() == next_send);
    CHECK(ring.consumed() == next_recv);
    CHECK(ring.approx_fill() == 0);
}

static void test_variable_sizes_preserved() {
    constexpr size_t kSlot = 64;
    marpul::RingBuffer<kSlot, 8> ring;
    for (uint32_t size = 1; size <= kSlot; ++size) {
        uint8_t buf[kSlot];
        for (uint32_t i = 0; i < size; ++i) buf[i] = static_cast<uint8_t>(size * 31 + i);
        CHECK(ring.publish(buf, size));
        bool got = ring.consume_one([&](const uint8_t* d, uint32_t n) {
            CHECK(n == size);
            CHECK(std::memcmp(d, buf, size) == 0);
        });
        CHECK(got);
    }
}

static void test_invalid_sizes_rejected_without_side_effects() {
    marpul::RingBuffer<16, 8> ring;
    uint8_t buf[64] = {};
    CHECK(!ring.publish(buf, 0));
    CHECK(!ring.publish(buf, 17));   // larger than the slot
    CHECK(!ring.publish(buf, 64));
    CHECK(ring.published() == 0);
    CHECK(ring.approx_fill() == 0);  // no slot was claimed

    // The ring must still work normally afterwards.
    CHECK(ring.publish(buf, 16));
    CHECK(ring.consume_one([](const uint8_t*, uint32_t n) { CHECK(n == 16); }));
}

static void test_consume_loop_drains_on_stop() {
    marpul::RingBuffer<8, 64> ring;
    for (uint64_t i = 0; i < 40; ++i) ring.publish(reinterpret_cast<const uint8_t*>(&i), sizeof(i));
    std::atomic<bool> stop{true};  // already stopped: loop must still drain
    uint64_t count = 0;
    ring.consume_loop(stop, [&](const uint8_t*, uint32_t) { ++count; });
    CHECK(count == 40);
}

// ---------------------------------------------------------------------------
// Multi-producer stress
// ---------------------------------------------------------------------------

struct Payload {
    uint32_t producer;
    uint32_t pad;
    uint64_t seq;
    uint64_t checksum;
};

static uint64_t checksum_of(uint32_t producer, uint64_t seq) {
    uint64_t x = (static_cast<uint64_t>(producer) << 48) ^ (seq * 0x9E3779B97F4A7C15ull);
    x ^= x >> 29;
    x *= 0xBF58476D1CE4E5B9ull;
    x ^= x >> 32;
    return x;
}

template <size_t Capacity>
static void run_stress(const char* name, unsigned producers, uint64_t per_producer) {
    std::printf("  %-34s producers=%u per_producer=%llu capacity=%zu\n",
                name, producers, static_cast<unsigned long long>(per_producer), Capacity);

    using Ring = marpul::RingBuffer<sizeof(Payload), Capacity>;
    auto ring = std::make_unique<Ring>();

    const uint64_t total = per_producer * producers;
    std::vector<uint64_t> next_expected(producers, 0);
    uint64_t received = 0;
    uint64_t bad_order = 0, bad_checksum = 0, bad_producer = 0;

    std::thread consumer([&] {
        unsigned idle = 0;
        while (received < total) {
            bool got = ring->consume_one([&](const uint8_t* d, uint32_t n) {
                Payload p;
                if (n != sizeof(p)) { ++bad_checksum; return; }
                std::memcpy(&p, d, sizeof(p));
                if (p.producer >= producers) { ++bad_producer; return; }
                if (p.checksum != checksum_of(p.producer, p.seq)) ++bad_checksum;
                if (p.seq != next_expected[p.producer]) ++bad_order;
                next_expected[p.producer] = p.seq + 1;
                ++received;
            });
            if (got) {
                idle = 0;
            } else if (++idle > 256) {
                std::this_thread::yield();  // keep progress when cores < threads
            }
        }
    });

    std::vector<std::thread> prods;
    for (unsigned id = 0; id < producers; ++id) {
        prods.emplace_back([&, id] {
            for (uint64_t s = 0; s < per_producer; ++s) {
                Payload p{id, 0, s, checksum_of(id, s)};
                ring->publish(reinterpret_cast<const uint8_t*>(&p), sizeof(p));
            }
        });
    }
    for (auto& t : prods) t.join();
    consumer.join();

    CHECK(received == total);
    CHECK(bad_order == 0);      // per-producer FIFO, no duplicates, no gaps
    CHECK(bad_checksum == 0);   // payload not torn or corrupted
    CHECK(bad_producer == 0);
    for (unsigned id = 0; id < producers; ++id) CHECK(next_expected[id] == per_producer);
    CHECK(ring->published() == total);
    CHECK(ring->consumed() == total);
    CHECK(ring->approx_fill() == 0);
}

int main() {
    const double scale = test_scale();
    auto n = [&](uint64_t base) {
        uint64_t v = static_cast<uint64_t>(static_cast<double>(base) * scale);
        return v < 1000 ? 1000 : v;
    };

    struct Case { const char* name; void (*fn)(); };
    const Case cases[] = {
        {"empty_returns_false", test_empty_returns_false},
        {"fifo_order_across_many_laps", test_fifo_order_across_many_laps},
        {"variable_sizes_preserved", test_variable_sizes_preserved},
        {"invalid_sizes_rejected", test_invalid_sizes_rejected_without_side_effects},
        {"consume_loop_drains_on_stop", test_consume_loop_drains_on_stop},
    };
    for (const auto& c : cases) {
        int before = g_failures;
        c.fn();
        std::printf("[%s] %s\n", g_failures == before ? " OK " : "FAIL", c.name);
    }

    // Stress. Tiny ring = constant backpressure and wrap-around; larger rings
    // exercise the common path. Producer counts include > cores to force
    // preemption in the middle of claim/publish.
    auto stress = [&](auto fn) {
        int before = g_failures;
        fn();
        return g_failures == before;
    };
    bool ok = true;
    std::printf("stress:\n");
    ok &= stress([&] { run_stress<8>("tiny ring, 1 producer", 1, n(200000)); });
    ok &= stress([&] { run_stress<8>("tiny ring, 4 producers", 4, n(100000)); });
    ok &= stress([&] { run_stress<1024>("medium ring, 2 producers", 2, n(300000)); });
    ok &= stress([&] { run_stress<1024>("medium ring, 8 producers", 8, n(60000)); });
    ok &= stress([&] { run_stress<65536>("large ring, 4 producers", 4, n(200000)); });

    if (g_failures == 0 && ok) {
        std::printf("ALL TESTS PASSED\n");
        return 0;
    }
    std::printf("%d CHECK(S) FAILED\n", g_failures);
    return 1;
}

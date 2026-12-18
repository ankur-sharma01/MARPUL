// throughput_bench.cpp
//
// Multi-producer / single-consumer throughput: marpul::RingBuffer versus a
// mutex-protected bounded queue with the same interface and capacity.
//
// Method: P producers each publish `per_producer` 16-byte records; one
// consumer drains them. The clock runs from the moment all threads are
// released until the consumer has received every record. Each configuration is
// run `runs` times after one warmup run; the table reports the MEDIAN
// throughput and the min..max range across runs.
//
// Usage: throughput_bench [per_producer=1000000] [runs=7] [pin=0|1]
//   pin=1 pins the consumer to core 0 and producers to cores 1.. (mod cores).
//
// Interpret with care: contention effects only appear with more than one core.
// Always record the environment block that is printed at the top.

#include "bench_common.hpp"
#include "mutex_queue.hpp"

#include <marpul/cpu_affinity.hpp>
#include <marpul/ring_buffer.hpp>

#include <atomic>
#include <cstdlib>
#include <memory>

struct Record {
    uint64_t producer;
    uint64_t seq;
};

template <typename Queue>
static double run_once(unsigned producers, uint64_t per_producer, bool pin) {
    auto q = std::make_unique<Queue>();
    const uint64_t total = per_producer * producers;
    const unsigned hw = std::max(1u, std::thread::hardware_concurrency());

    std::atomic<unsigned> ready{0};
    std::atomic<bool> go{false};
    uint64_t t_start = 0, t_end = 0;

    std::thread consumer([&] {
        if (pin) marpul::pin_to_core(0);
        ready.fetch_add(1);
        while (!go.load(std::memory_order_acquire)) {}
        uint64_t got = 0;
        unsigned idle = 0;
        while (got < total) {
            if (q->consume_one([&](const uint8_t*, uint32_t) { ++got; })) {
                idle = 0;
            } else if (++idle > 256) {
                std::this_thread::yield();
            }
        }
        t_end = bench::now_ns();
    });

    std::vector<std::thread> prods;
    for (unsigned id = 0; id < producers; ++id) {
        prods.emplace_back([&, id] {
            if (pin) marpul::pin_to_core(static_cast<int>((id + 1) % hw));
            ready.fetch_add(1);
            while (!go.load(std::memory_order_acquire)) {}
            for (uint64_t s = 0; s < per_producer; ++s) {
                Record r{id, s};
                q->publish(reinterpret_cast<const uint8_t*>(&r), sizeof(r));
            }
        });
    }

    while (ready.load() < producers + 1) {}
    t_start = bench::now_ns();
    go.store(true, std::memory_order_release);
    for (auto& t : prods) t.join();
    consumer.join();

    const double secs = static_cast<double>(t_end - t_start) / 1e9;
    return static_cast<double>(total) / secs / 1e6;  // million msgs / second
}

template <typename Queue>
static void measure(const char* name, unsigned producers, uint64_t per_producer, int runs, bool pin) {
    run_once<Queue>(producers, per_producer / 10 + 1, pin);  // warmup, discarded
    std::vector<double> mps;
    for (int r = 0; r < runs; ++r) mps.push_back(run_once<Queue>(producers, per_producer, pin));
    std::sort(mps.begin(), mps.end());
    std::printf("%-22s producers=%u  median=%8.3f Mmsg/s   range=[%8.3f .. %8.3f]\n",
                name, producers, bench::median(mps), mps.front(), mps.back());
}

int main(int argc, char** argv) {
    const uint64_t per_producer = (argc > 1) ? std::strtoull(argv[1], nullptr, 10) : 1'000'000;
    const int runs = (argc > 2) ? std::atoi(argv[2]) : 7;
    const bool pin = (argc > 3) ? std::atoi(argv[3]) != 0 : false;

    bench::print_environment();
    if (std::thread::hardware_concurrency() < 2) {
        std::printf("# WARNING: only 1 hardware thread. Threads time-slice on one core, so these\n"
                    "# numbers say nothing about contention. Run on 2+ (ideally 4+) real cores.\n");
    }
    std::printf("# per_producer=%llu runs=%d pin=%d  slot=16B capacity=65536\n",
                static_cast<unsigned long long>(per_producer), runs, pin ? 1 : 0);

    using Ring = marpul::RingBuffer<sizeof(Record), 65536>;
    using Mtx  = bench::MutexQueue<sizeof(Record), 65536>;

    for (unsigned p : {1u, 2u, 4u}) {
        measure<Mtx>("mutex + bounded queue", p, per_producer, runs, pin);
        measure<Ring>("marpul::RingBuffer", p, per_producer, runs, pin);
        std::printf("\n");
    }
    return 0;
}

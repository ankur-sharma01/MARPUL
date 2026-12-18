// ring_buffer_bench.cpp
//
// Producer->consumer publish-to-consume LATENCY benchmark for ring_buffer.hpp.
//
// Runs the same paced workload with the two threads (a) left on the default
// scheduler and (b) pinned to separate cores, `runs` times each after a warmup,
// and reports, per configuration, the MEDIAN across runs of p50 / p95 / p99
// plus the WORST max seen in any run. Medians across runs make the result
// robust to one noisy run; the worst max shows the true tail.
//
// SCHED_FIFO is deliberately not enabled here: a real-time busy-spinning
// consumer that outranks everything else on a machine with only one or two
// cores (laptop, shared CI runner, small VM) will starve the producer and hang
// the process. cpu_affinity.hpp still provides set_realtime_priority() for
// dedicated-core hosts; to benchmark it, run on such a host and record it.
//
// Usage: ring_buffer_bench [messages=5000] [producer_core=0] [consumer_core=1]
//                          [runs=5] [pace_us=500]
//   pace_us = sleep between publishes (500 ~ a 2 kHz feed). 0 = unpaced burst.

#include "bench_common.hpp"

#include <marpul/cpu_affinity.hpp>
#include <marpul/ring_buffer.hpp>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <memory>

struct Msg {
    int64_t send_ns;
};

struct RunResult {
    std::vector<double> latencies_us;
    bool timed_out{false};
};

static RunResult run_once(size_t n_messages, bool pin, int producer_core, int consumer_core, int pace_us) {
    using Ring = marpul::RingBuffer<sizeof(Msg), 65536>;
    auto ring = std::make_unique<Ring>();

    std::atomic<bool> stop{false};
    std::vector<double> latencies;
    latencies.reserve(n_messages);

    std::thread consumer([&] {
        if (pin) marpul::pin_to_core(consumer_core);
        size_t received = 0;
        auto last_progress = bench::Clock::now();
        while (received < n_messages) {
            bool got = ring->consume_one([&](const uint8_t* data, uint32_t size) {
                Msg m{};
                std::memcpy(&m, data, size);
                const uint64_t t_now = bench::now_ns();
                latencies.push_back(static_cast<double>(t_now - static_cast<uint64_t>(m.send_ns)) / 1000.0);
                ++received;
            });
            if (got) {
                last_progress = bench::Clock::now();
            } else {
                if (bench::Clock::now() - last_progress > std::chrono::seconds(5)) {
                    stop.store(true, std::memory_order_relaxed);  // producer stalled: bail out
                    return;
                }
                MARPUL_CPU_RELAX();
            }
        }
    });

    std::thread producer([&] {
        if (pin) marpul::pin_to_core(producer_core);
        for (size_t i = 0; i < n_messages && !stop.load(std::memory_order_relaxed); ++i) {
            Msg m{static_cast<int64_t>(bench::now_ns())};
            ring->publish(reinterpret_cast<const uint8_t*>(&m), sizeof(m));
            if (pace_us > 0) std::this_thread::sleep_for(std::chrono::microseconds(pace_us));
        }
    });

    producer.join();
    consumer.join();
    return RunResult{std::move(latencies), stop.load(std::memory_order_relaxed)};
}

static void measure(const char* label, size_t n, bool pin, int pc, int cc, int runs, int pace_us) {
    run_once(std::min<size_t>(n, 1000), pin, pc, cc, pace_us);  // warmup, discarded
    std::vector<double> p50, p95, p99, mx;
    int stalled = 0;
    for (int r = 0; r < runs; ++r) {
        RunResult res = run_once(n, pin, pc, cc, pace_us);
        if (res.timed_out || res.latencies_us.empty()) { ++stalled; continue; }
        std::sort(res.latencies_us.begin(), res.latencies_us.end());
        p50.push_back(bench::percentile_sorted(res.latencies_us, 0.50));
        p95.push_back(bench::percentile_sorted(res.latencies_us, 0.95));
        p99.push_back(bench::percentile_sorted(res.latencies_us, 0.99));
        mx.push_back(res.latencies_us.back());
    }
    if (p50.empty()) {
        std::printf("%-26s stalled in all %d runs, no result\n", label, runs);
        return;
    }
    std::printf("%-26s p50=%7.2fus  p95=%7.2fus  p99=%7.2fus  worst-max=%9.2fus  (median of %zu runs, n=%zu/run%s)\n",
                label, bench::median(p50), bench::median(p95), bench::median(p99),
                *std::max_element(mx.begin(), mx.end()), p50.size(), n,
                stalled ? ", some runs stalled" : "");
}

int main(int argc, char** argv) {
    const size_t n   = (argc > 1) ? static_cast<size_t>(std::atoll(argv[1])) : 5000;
    int producer_core = (argc > 2) ? std::atoi(argv[2]) : 0;
    int consumer_core = (argc > 3) ? std::atoi(argv[3]) : 1;
    const int runs   = (argc > 4) ? std::atoi(argv[4]) : 5;
    const int pace   = (argc > 5) ? std::atoi(argv[5]) : 500;

    bench::print_environment();
    const unsigned hw = std::thread::hardware_concurrency();
    if (hw < 2) {
        std::printf("# WARNING: 1 hardware thread. Producer and consumer share core 0, so pinning\n"
                    "# cannot separate them and the two rows are not comparable evidence.\n");
        producer_core = consumer_core = 0;
    } else {
        producer_core %= static_cast<int>(hw);
        consumer_core %= static_cast<int>(hw);
    }
    std::printf("# messages=%zu runs=%d pace_us=%d producer_core=%d consumer_core=%d\n",
                n, runs, pace, producer_core, consumer_core);

    measure("default scheduler:", n, false, producer_core, consumer_core, runs, pace);
    measure("pinned to separate cores:", n, true, producer_core, consumer_core, runs, pace);
    return 0;
}

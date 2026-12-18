# MARPUL

[![CI](https://github.com/ankur-sharma01/MARPUL/actions/workflows/ci.yml/badge.svg)](https://github.com/ankur-sharma01/MARPUL/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C%2B%2B-17-blue)
![Platform](https://img.shields.io/badge/platform-Linux-lightgrey)

**A small, header-only C++17 library for low-latency messaging between threads**: a bounded, mutex-free
multi-producer / single-consumer ring buffer, plus helpers for core pinning and real-time scheduling.
It ships with stress tests, sanitizer runs in CI, and reproducible benchmarks against a mutex-based baseline.

MARPUL was extracted from a private low-latency data pipeline running on a 4-core ARM VPS. This repository
contains only the reusable parts.

## Highlights

- **Mutex-free hot path.** Producers contend on a single `fetch_add`; each slot carries its own sequence number, so producers and the consumer never share a lock.
- **Wait, don't drop.** A full ring makes producers wait (spin, then yield) rather than dropping or overwriting records, and `stalls()` lets a monitor see a slow consumer.
- **Cache-conscious layout.** Slot sequence counters, queue positions and statistics counters each sit on their own cache line.
- **Faster than a mutex queue under contention** (measured, see [Benchmarks](#benchmarks)): 19-27 M msgs/s with 1-4 producers, versus 3-10 M msgs/s for a mutex-protected bounded queue.
- **Tested for correctness.** Multi-producer stress tests verify no loss, no duplication, per-producer ordering and payload integrity; they pass under ThreadSanitizer, AddressSanitizer and UBSan, and they caught all 6 deliberately injected bugs.
- **Honest about its limits.** It is mutex-free but not strictly lock-free; see [Limitations](#limitations).

## Quick start

Requires a Linux system with CMake 3.16+ and GCC or Clang with C++17 support.

```bash
git clone https://github.com/ankur-sharma01/MARPUL.git
cd MARPUL
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

The library is header-only. To use it in your own project, add `include/` to your include path and link
with your platform's thread library (`-pthread`), or add this repository as a CMake subdirectory and link
the `marpul::marpul` target.

## Usage

### Ring buffer

```cpp
#include <marpul/ring_buffer.hpp>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

struct Tick {
    uint32_t producer;
    uint32_t seq;
    double   price;
};

int main() {
    // 1024 slots (power of two), each large enough for one Tick.
    marpul::RingBuffer<sizeof(Tick), 1024> ring;

    // Exactly one consumer thread.
    std::atomic<bool> stop{false};
    uint64_t received = 0;
    std::thread consumer([&] {
        ring.consume_loop(stop, [&](const uint8_t* data, uint32_t size) {
            Tick t;
            std::memcpy(&t, data, size);
            ++received;
        });  // consume_loop drains everything still queued once `stop` is set
    });

    // Any number of producer threads.
    std::vector<std::thread> producers;
    for (uint32_t id = 0; id < 4; ++id) {
        producers.emplace_back([&, id] {
            for (uint32_t seq = 0; seq < 100000; ++seq) {
                Tick t{id, seq, 100.0 + seq * 0.01};
                // Waits while the ring is full; returns false only for an invalid size.
                ring.publish(reinterpret_cast<const uint8_t*>(&t), sizeof(t));
            }
        });
    }

    for (auto& p : producers) p.join();
    stop.store(true);
    consumer.join();

    std::printf("published=%llu consumed=%llu received=%llu\n",
                (unsigned long long)ring.published(),
                (unsigned long long)ring.consumed(),
                (unsigned long long)received);
    return 0;
}
```

- `SlotBytes` is the payload capacity of each slot; `Capacity` is the number of slots and must be a power of two, at least 8.
- `publish(data, size)` is safe from any number of threads. It returns `false` (without claiming a slot) if `size` is 0 or larger than `SlotBytes`.
- `consume_one(handler)` and `consume_loop(stop, handler)` must be called from a single consumer thread.

### Thread placement and scheduling

```cpp
#include <marpul/cpu_affinity.hpp>

std::thread consumer([] {
    marpul::pin_to_core(2);                 // keep this thread on logical CPU 2
    marpul::set_realtime_priority(50);      // SCHED_FIFO; may fail without privileges, so check the result
    // ... hot loop ...
});
```

## API reference

### `marpul::RingBuffer<SlotBytes, Capacity>` (`include/marpul/ring_buffer.hpp`)

| Member | Called from | Description |
|---|---|---|
| `bool publish(const uint8_t* data, uint32_t size)` | any producer thread | Waits until a slot is free, copies the payload, publishes it. Returns `false` for an invalid size. |
| `bool consume_one(Handler&& handler)` | the consumer thread | If a record is ready, calls `handler(const uint8_t*, uint32_t)` and returns `true`; otherwise returns `false` immediately. |
| `void consume_loop(const std::atomic<bool>& stop, Handler&& handler)` | the consumer thread | Consumes until `stop` is set, then drains whatever is still queued. |
| `size_t approx_fill()` | any thread | Approximate number of queued records (monitoring only). |
| `uint64_t published()` / `consumed()` | any thread | Totals so far. Equal once the ring is drained. |
| `uint64_t stalls()` | any thread | How many times a producer waited past 100,000 iterations (a slow-consumer signal). |

### `marpul/cpu_affinity.hpp` (Linux)

| Function | Description |
|---|---|
| `pin_to_core(core)` | Pin the calling thread to one logical CPU. |
| `set_realtime_priority(1..99)` | `SCHED_FIFO` priority for the calling thread. Typically needs `CAP_SYS_NICE` or an `rtprio` limit; returns `false` otherwise. |
| `lock_memory()` | `mlockall(MCL_CURRENT \| MCL_FUTURE)`. Call once from the main thread before starting workers. |
| `pretouch_stack(bytes)` | Touch stack pages up front to avoid a page fault on the hot path. |
| `disable_thp_hint(addr, size)` | `madvise(MADV_NOHUGEPAGE)` for a region. |
| `setup_hot_thread(core, priority)` | Pin + priority + stack pre-touch in one call. |
| `current_cpu()` / `verify_cpu(expected, name)` | Check where a thread is actually running. |

## How it works

Each slot has a sequence counter that cycles through three states: *free for position p*, *published (p+1)*,
and *free for the next lap (p+Capacity)*. A producer claims a position with one relaxed `fetch_add`, waits
until its slot is free, copies the payload, and publishes it with a release store. The consumer reads
positions in order with acquire loads, so records arrive in claim order and each producer's records
arrive in the order that producer published them.

[`docs/design.md`](docs/design.md) covers the protocol, the reasoning for every memory order, false sharing,
the backpressure policy, what is and is not guaranteed, and the test evidence.

## Correctness and testing

`tests/ring_buffer_test.cpp` contains:

- **5 unit tests:** empty ring, FIFO order across many laps, variable record sizes, invalid sizes rejected without side effects, and draining on stop.
- **5 multi-producer stress configurations:** 1-8 producers on rings of 8, 1,024 and 65,536 slots. Every record carries a producer id, a sequence number and a checksum; the consumer verifies that nothing is lost or duplicated, each producer's sequence arrives gap-free and in order, payloads are intact, and the counters agree.

GitHub Actions runs the suite with GCC and Clang (Release, `-Werror`), and under ThreadSanitizer and
AddressSanitizer + UBSan. To run the sanitizer builds locally:

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DMARPUL_BUILD_BENCH=OFF -DMARPUL_SANITIZE=thread
cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure

cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DMARPUL_BUILD_BENCH=OFF -DMARPUL_SANITIZE="address,undefined"
cmake --build build-asan -j && ctest --test-dir build-asan --output-on-failure
```

**Mutation testing.** To check that the tests can actually detect bugs, six defects were injected one at a
time (weakened memory orders, a missing wait for a free slot, a wrong sequence update) and the suite was
run under ThreadSanitizer. All six were detected. Details are in [`docs/design.md`](docs/design.md#6-how-it-is-tested).

## Benchmarks

Two benchmarks print the machine and compiler they ran on, do a warmup, repeat each measurement and report
medians:

- `throughput_bench`: million messages per second with 1, 2 and 4 producers, compared with a mutex-protected
  bounded queue (`bench/mutex_queue.hpp`) of the same capacity and interface.
- `ring_buffer_bench`: publish-to-consume latency on a paced 2 kHz feed, with the two threads on the default
  scheduler versus pinned to separate cores.

Reproduce everything with:

```bash
scripts/run_benchmarks.sh 1000000 7      # writes results/<date>-<host>-<commit>.txt
```

### Results (18 December 2026)

**Machine:** Intel Core i5-13500H laptop, Ubuntu on **WSL2** (a virtual machine; kernel 6.6.87.2-microsoft-standard-WSL2),
16 logical CPUs (2 threads per core), g++ 13.3.0, Release build, median of 7 runs. WSL2 adds scheduling noise,
which matters most for tail latency.

**Throughput**: 16-byte records, 65,536-slot queue, 1,000,000 messages per producer, threads not pinned.

| Producers | Mutex + bounded queue | `RingBuffer` | Ratio |
|---|---|---|---|
| 1 | 9.70 Mmsg/s (range 9.04-10.36) | 22.52 Mmsg/s (range 18.07-25.93) | 2.3x |
| 2 | 7.91 Mmsg/s (range 7.20-8.35) | 19.45 Mmsg/s (range 17.53-61.38) | 2.5x |
| 4 | 3.07 Mmsg/s (range 2.94-3.19) | 26.71 Mmsg/s (range 23.44-29.98) | 8.7x |

The mutex queue slows down as producers are added, while the ring buffer holds roughly 19-27 Mmsg/s. One
2-producer run reached 61 Mmsg/s; the median is the figure to read.

**Latency**: paced 2 kHz feed, 5,000 messages per run, producer and consumer on separate physical cores
(CPU pairs chosen from `lscpu -e` so they do not share a core). Values are p50 / p95 / p99.

| Producer, consumer CPUs | Default scheduler | Pinned to those CPUs |
|---|---|---|
| 0, 2 | 0.19 / 0.42 / 14.74 us | 0.21 / 0.46 / 79.48 us |
| 0, 4 | 0.23 / 0.42 / 24.87 us | 0.22 / 0.47 / 55.11 us |
| 2, 6 | 0.22 / 0.40 / 13.29 us | 0.20 / 0.47 / 37.48 us |
| 4, 8 | 0.19 / 0.44 / 11.50 us | 0.20 / 0.50 / 39.52 us |

Reproduce a row with `./build/ring_buffer_bench 5000 <producer_cpu> <consumer_cpu> 7 500`.

**What the numbers show**

- Median publish-to-consume latency is about **0.2 us** (the measurement includes reading the clock twice).
- **Core pinning did not help in this environment.** p50 and p95 were unchanged, and pinned p99 was 2.2x to
  5.4x *worse* in all four CPU pairs. A likely cause is that WSL2 pinning binds a thread to a *virtual* CPU
  that the Windows host can still preempt, whereas the default scheduler can migrate the thread. This has not
  been verified; results on native Linux or a dedicated-core server are still to be recorded.
- Worst-case latency was roughly 0.8-1.0 ms with or without pinning, which reflects host scheduling noise,
  not the queue.
- An earlier run that pinned both threads to CPUs 0 and 1, which are two hardware threads of the *same* physical
  core, was not a fair test of pinning and is not included above.

`SCHED_FIFO` is deliberately not used by the portable benchmark: a real-time, busy-spinning consumer on a
machine with only one or two available cores can starve the producer and hang the process.
`set_realtime_priority()` is available for dedicated-core hosts.

## Repository layout

| Path | Purpose |
|---|---|
| `include/marpul/ring_buffer.hpp` | MPSC ring buffer |
| `include/marpul/cpu_affinity.hpp` | pinning, real-time priority, memory-locking helpers |
| `tests/ring_buffer_test.cpp` | unit and multi-producer stress tests |
| `bench/throughput_bench.cpp` | throughput versus a mutex-queue baseline |
| `bench/ring_buffer_bench.cpp` | publish-to-consume latency, default versus pinned |
| `bench/mutex_queue.hpp`, `bench/bench_common.hpp` | baseline queue and shared benchmark helpers |
| `scripts/run_benchmarks.sh` | builds, runs both benchmarks, saves output plus environment to `results/` |
| `docs/design.md` | protocol, memory-order rationale, guarantees, test evidence |
| `.github/workflows/ci.yml` | GCC, Clang and sanitizer jobs |

## Platform support

- **Linux** with GCC or Clang (C++17). Developed and tested on Ubuntu 24.04 with GCC 13.3, including under WSL2.
- Native Windows and macOS are not supported: `cpu_affinity.hpp` uses Linux APIs (`pthread_setaffinity_np`,
  `sched_getcpu`, `mlockall`).
- x86-64 and AArch64 use an architecture-specific spin-wait instruction; other architectures fall back to `std::this_thread::yield()`.

## Limitations

- **Single consumer only.** Multiple consumers would need a different scheme.
- **Not lock-free in the strict progress-guarantee sense.** There are no mutexes, but a producer descheduled between
  claiming a slot and publishing it blocks the consumer at that slot, and a stalled consumer blocks producers once
  the ring is full. "Mutex-free" is the accurate description.
- **No non-blocking `try_publish`.** A producer claims its position before it can know whether the slot is free.
- **Global order is claim order**, which is not necessarily the order in which the application events happened.
- **Benchmarks so far come from one virtualized machine.** Treat the figures as indicative of this setup, and rerun
  `scripts/run_benchmarks.sh` on your own hardware.

## Future work

- Record benchmark results on native Linux and on an ARM server, and re-test whether pinning helps there.
- Measure the effect of the padded statistics counters by comparing against an unpadded build.
- Shard or compile out the statistics counters, which add an atomic read-modify-write to the hot path.
- A native Windows port of `cpu_affinity.hpp`.


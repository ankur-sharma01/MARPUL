#pragma once
// Small helpers shared by the benchmarks: timing, statistics, environment info.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

namespace bench {

using Clock = std::chrono::steady_clock;

inline uint64_t now_ns() noexcept {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count());
}

// Percentile of an already-sorted vector (nearest-rank on [0, n-1]).
inline double percentile_sorted(const std::vector<double>& v, double p) {
    if (v.empty()) return 0.0;
    return v[static_cast<size_t>(p * static_cast<double>(v.size() - 1))];
}

inline double median(std::vector<double> v) {
    if (v.empty()) return 0.0;
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return (n % 2) ? v[n / 2] : 0.5 * (v[n / 2 - 1] + v[n / 2]);
}

inline std::string cpu_model() {
    std::ifstream f("/proc/cpuinfo");
    std::string line;
    while (std::getline(f, line)) {
        for (const char* key : {"model name", "Model name", "Hardware", "Processor"}) {
            if (line.rfind(key, 0) == 0) {
                auto pos = line.find(':');
                if (pos != std::string::npos) return line.substr(pos + 2);
            }
        }
    }
    return "unknown (/proc/cpuinfo has no model name; common on ARM)";
}

inline void print_environment() {
    std::printf("# environment\n");
    std::printf("#   cpu model            : %s\n", cpu_model().c_str());
    std::printf("#   hardware_concurrency : %u\n", std::thread::hardware_concurrency());
#if defined(__clang__)
    std::printf("#   compiler             : clang %s\n", __clang_version__);
#elif defined(__GNUC__)
    std::printf("#   compiler             : gcc %s\n", __VERSION__);
#endif
#ifdef NDEBUG
    std::printf("#   build                : NDEBUG (release)\n");
#else
    std::printf("#   build                : assertions enabled (NOT a release build; do not quote numbers)\n");
#endif
}

}  // namespace bench

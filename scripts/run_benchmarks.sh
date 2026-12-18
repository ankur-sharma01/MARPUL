#!/usr/bin/env bash
# Builds in Release, runs both benchmarks and writes everything (including the
# environment) to results/<date>-<host>-<commit>.txt so a number can always be
# traced back to the machine and commit that produced it.
#
# Usage: scripts/run_benchmarks.sh [per_producer_msgs=1000000] [runs=7]
set -euo pipefail
cd "$(dirname "$0")/.."

PER=${1:-1000000}
RUNS=${2:-7}
BUILD=${BUILD_DIR:-build-bench}

cmake -S . -B "$BUILD" -DCMAKE_BUILD_TYPE=Release -DMARPUL_BUILD_TESTS=OFF >/dev/null
cmake --build "$BUILD" -j >/dev/null

mkdir -p results
COMMIT=$(git rev-parse --short HEAD 2>/dev/null || echo nogit)
OUT="results/$(date +%Y-%m-%d)-$(hostname -s)-${COMMIT}.txt"

{
  echo "# marpul benchmark run"
  echo "# date      : $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "# commit    : ${COMMIT}$(git diff --quiet 2>/dev/null || echo ' (dirty working tree)')"
  echo "# kernel    : $(uname -srm)"
  if command -v lscpu >/dev/null; then lscpu | grep -E 'Model name|Architecture|^CPU\(s\)|Thread|Core|Socket|MHz' | sed 's/^/# /'; fi
  GOV=/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor
  [ -r "$GOV" ] && echo "# governor  : $(cat $GOV)  (use 'performance' for stable numbers)"
  echo
  echo "## throughput: marpul::RingBuffer vs mutex + bounded queue"
  "$BUILD/throughput_bench" "$PER" "$RUNS" 0
  echo
  echo "## publish-to-consume latency, paced 2 kHz feed"
  "$BUILD/ring_buffer_bench" 5000 0 1 "$RUNS" 500
} | tee "$OUT"

echo
echo "Saved to $OUT"

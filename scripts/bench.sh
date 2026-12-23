#!/usr/bin/env bash
# Runs the comparison benchmarks and prints Markdown tables for the README.
#
#   ./scripts/bench.sh                 # full run, a few minutes
#   COUNT=1 BENCHTIME=200ms ./scripts/bench.sh   # quick smoke run
#
# The raw `go test` output is saved to bench.raw.txt (git-ignored) so you can
# re-render the tables or feed it to benchstat without re-running.
set -euo pipefail
cd "$(dirname "$0")/.."

COUNT="${COUNT:-6}"
BENCHTIME="${BENCHTIME:-1s}"
PATTERN='^Benchmark(Overhead|PoolThroughput|Latency|Ordering|Safety|RetryCost|BatchThroughput)_'

echo "Running benchmarks (count=${COUNT}, benchtime=${BENCHTIME})..." >&2
go test ./benchmarks -run '^$' -bench "$PATTERN" -benchmem \
  -benchtime="$BENCHTIME" -count="$COUNT" | tee bench.raw.txt >&2

echo >&2
go run scripts/benchtable.go < bench.raw.txt

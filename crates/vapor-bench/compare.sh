#!/usr/bin/env bash
# Runs the benchmark suite against vapor and Redis on this machine, and writes each report to a
# directory. docs/benchmarks.md reports what this printed.
#
#   crates/vapor-bench/compare.sh [OUT_DIR] [extra flags for `vapor-bench suite`]
#
# It builds vapor and vapor-bench with --release from this checkout, then for each scenario
# starts a fresh vapor and a fresh redis-server (from PATH), runs the scenario against one and
# then the other, and stops them. A third server, an idle redis-server, is the control that the
# latency runs probe alongside. redis-benchmark, if it's installed, cross-checks the small-value
# numbers. Everything it starts is stopped when it exits, however it exits.
#
# Environment:
#   VAPOR_BENCH_SCENARIOS   which to run, of: small large latency transactions blobs
#                           redis-benchmark (default: all of them)
#   VAPOR_BENCH_SERVERS     which servers, of: vapor redis (default: both)
#   VAPOR_BENCH_PURGE_DELAY what vapor gets as MIMALLOC_PURGE_DELAY: a number of milliseconds,
#                           or "unset" (the default: the binary as it runs anywhere, image
#                           included)
#   VAPOR_BENCH_PORT        the first of the three ports it uses (default 16379)

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-$ROOT/target/bench/$(date +%Y%m%d-%H%M%S)}
shift || true
SCENARIOS=${VAPOR_BENCH_SCENARIOS:-small large latency transactions blobs redis-benchmark}
read -r -a order <<<"${VAPOR_BENCH_SERVERS:-vapor redis}"
PURGE_DELAY=${VAPOR_BENCH_PURGE_DELAY:-unset}
PORT=${VAPOR_BENCH_PORT:-16379}
VAPOR_PORT=$PORT
REDIS_PORT=$((PORT + 1))
CONTROL_PORT=$((PORT + 2))

# Redis refuses a value over 512 MiB, or a request over 1 GiB, unless told otherwise. vapor has
# neither limit by default. Persistence is off, as vapor has none.
REDIS_FLAGS=(--save '' --appendonly no --proto-max-bulk-len 2gb --client-query-buffer-limit 4gb)

mkdir -p "$OUT"
(cd "$ROOT" && cargo build --release --locked -p vapor-server -p vapor-bench)
VAPOR=$ROOT/target/release/vapor
BENCH=$ROOT/target/release/vapor-bench

STARTED=()
cleanup() {
  for pid in ${STARTED[@]+"${STARTED[@]}"}; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
}
trap cleanup EXIT

wait_ready() {
  for _ in $(seq 100); do
    if redis-cli -p "$1" ping >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "the server on port $1 didn't start" >&2
  exit 1
}

# Starts a server and sets SERVER_PID.
start() {
  case $1 in
    vapor)
      if [ "$PURGE_DELAY" = unset ]; then
        env -u MIMALLOC_PURGE_DELAY "$VAPOR" --port "$VAPOR_PORT" --loglevel warning 2>>"$OUT/vapor.log" &
      else
        MIMALLOC_PURGE_DELAY=$PURGE_DELAY "$VAPOR" --port "$VAPOR_PORT" --loglevel warning 2>>"$OUT/vapor.log" &
      fi
      ;;
    redis) redis-server --port "$REDIS_PORT" "${REDIS_FLAGS[@]}" >>"$OUT/redis.log" 2>&1 & ;;
  esac
  SERVER_PID=$!
  STARTED+=("$SERVER_PID")
  wait_ready "$(port "$1")"
}

stop() {
  kill "$1"
  wait "$1" 2>/dev/null || true
}

port() {
  case $1 in
    vapor) echo "$VAPOR_PORT" ;;
    redis) echo "$REDIS_PORT" ;;
  esac
}

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit: $(git -C "$ROOT" rev-parse HEAD)"
  echo "machine: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(sysctl -n hw.ncpu 2>/dev/null || nproc) cores, $(($(sysctl -n hw.memsize 2>/dev/null || echo 0) / 1073741824)) GiB"
  echo "os: $(uname -sr)"
  echo "vapor: $("$VAPOR" --version), $(cd "$ROOT" && rustc --version)"
  echo "redis: $(redis-server --version)"
  echo "vapor environment: MIMALLOC_PURGE_DELAY=$PURGE_DELAY"
  echo "redis flags: ${REDIS_FLAGS[*]}"
  echo "suite flags: $*"
  echo "load before: $(uptime)"
} >"$OUT/environment.txt"

redis-server --port "$CONTROL_PORT" --save '' --appendonly no >>"$OUT/control.log" 2>&1 &
STARTED+=("$!")
wait_ready "$CONTROL_PORT"

for scenario in $SCENARIOS; do
  for name in "${order[@]}"; do
    echo "== $scenario: $name" >&2
    start "$name"
    if [ "$scenario" = redis-benchmark ]; then
      # Each test gets about as many requests as fill a few seconds at the rates seen here.
      for pipeline in 1 16; do
        for conns in 1 16 64 256; do
          requests=$((pipeline == 1 ? 1000000 : 10000000))
          if [ "$conns" = 1 ]; then requests=$((requests / 5)); fi
          redis-benchmark -p "$(port "$name")" -t set,get -c "$conns" -P "$pipeline" \
            -n "$requests" -r 100000 -d 64 --threads 4 --csv |
            sed "s/^/\"$conns\",\"$pipeline\",/"
        done
      done >"$OUT/$scenario-$name.csv"
    else
      "$BENCH" --addr "127.0.0.1:$(port "$name")" --label "$name" suite --only "$scenario" \
        --pid "$SERVER_PID" --control "127.0.0.1:$CONTROL_PORT" "$@" \
        >"$OUT/$scenario-$name.md" 2>"$OUT/$scenario-$name.log"
    fi
    stop "$SERVER_PID"
  done
  # Take turns going first, so neither always runs on a machine the other has just warmed.
  if [ "${#order[@]}" = 2 ]; then
    order=("${order[1]}" "${order[0]}")
  fi
done

echo "load after: $(uptime)" >>"$OUT/environment.txt"
echo "reports are in $OUT" >&2

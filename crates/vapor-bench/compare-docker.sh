#!/usr/bin/env bash
# Runs the benchmark suite against vapor and redis:7.4 in Docker, with the load generator in a
# container on the same Docker network, so that neither server pays for the port forwarding
# between the host and Docker's VM and the other doesn't.
#
#   crates/vapor-bench/compare-docker.sh [OUT_DIR] [extra flags for `vapor-bench suite`]
#
# It builds the vapor image from this checkout's Dockerfile, and vapor-bench in a rust:alpine
# container (a static binary, which runs in the redis:7.4 image it's then run from). Each
# scenario gets fresh servers. Every container, network, volume and image it makes is removed
# when it exits, however it exits.
#
# Environment:
#   VAPOR_BENCH_SCENARIOS   which to run, of: small large latency transactions blobs
#                           redis-benchmark (default: all of them)

set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${1:-$ROOT/target/bench/docker-$(date +%Y%m%d-%H%M%S)}
shift || true
SCENARIOS=${VAPOR_BENCH_SCENARIOS:-small large latency transactions blobs redis-benchmark}
RUST_VERSION=$(sed -n 's/^channel = "\(.*\)"/\1/p' "$ROOT/rust-toolchain.toml")
PREFIX=vapor-bench-$$
NETWORK=$PREFIX
IMAGE=$PREFIX-vapor:local
CARGO_VOLUME=$PREFIX-cargo
REDIS_FLAGS=(--save '' --appendonly no --proto-max-bulk-len 2gb --client-query-buffer-limit 4gb)

mkdir -p "$OUT/bin"

cleanup() {
  docker rm -f "$PREFIX-vapor" "$PREFIX-redis" "$PREFIX-control" >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
  docker volume rm "$CARGO_VOLUME" >/dev/null 2>&1 || true
  docker image rm "$IMAGE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== building the vapor image" >&2
docker build --quiet -t "$IMAGE" "$ROOT" >/dev/null
echo "== building vapor-bench" >&2
docker run --rm -v "$ROOT:/src:ro" -v "$OUT/bin:/out" -v "$CARGO_VOLUME:/usr/local/cargo/registry" \
  -e RUSTUP_TOOLCHAIN="$RUST_VERSION" -e CARGO_TARGET_DIR=/tmp/target -w /src \
  "rust:$RUST_VERSION-alpine" \
  sh -c 'cargo build --release --locked -p vapor-bench && cp /tmp/target/release/vapor-bench /out/'

docker network create "$NETWORK" >/dev/null
docker run -d --name "$PREFIX-control" --network "$NETWORK" redis:7.4 \
  redis-server --save '' --appendonly no >/dev/null

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "commit: $(git -C "$ROOT" rev-parse HEAD)"
  echo "docker: $(docker version --format '{{.Server.Version}}'), VM $(docker info --format '{{.NCPU}} cpus, {{.MemTotal}} bytes')"
  echo "vapor: $(docker run --rm "$IMAGE" --version) (this checkout's Dockerfile)"
  echo "redis: $(docker run --rm redis:7.4 redis-server --version)"
  echo "redis flags: ${REDIS_FLAGS[*]}"
  echo "suite flags: $*"
  echo "load before: $(uptime)"
} >"$OUT/environment.txt"

start() {
  case $1 in
    vapor) docker run -d --name "$PREFIX-vapor" --network "$NETWORK" "$IMAGE" --loglevel warning ;;
    redis) docker run -d --name "$PREFIX-redis" --network "$NETWORK" redis:7.4 \
      redis-server "${REDIS_FLAGS[@]}" ;;
  esac >/dev/null
  for _ in $(seq 100); do
    if docker run --rm --network "$NETWORK" redis:7.4 redis-cli -h "$PREFIX-$1" ping >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.2
  done
  echo "$1 didn't start" >&2
  exit 1
}

# Runs a command in a throwaway container on the network, with vapor-bench at /bench.
client() {
  docker run --rm --network "$NETWORK" -v "$OUT/bin:/bench:ro" redis:7.4 "$@"
}

# Samples a container's memory, as Docker counts it, every two seconds into a file.
sample_memory() {
  while docker stats --no-stream --format '{{.MemUsage}}' "$1" 2>/dev/null; do
    sleep 2
  done | while read -r line; do echo "$(date +%s) $line"; done >"$2"
}

order=(vapor redis)
for scenario in $SCENARIOS; do
  for name in "${order[@]}"; do
    echo "== $scenario: $name" >&2
    start "$name"
    host="$PREFIX-$name"
    if [ "$scenario" = redis-benchmark ]; then
      for pipeline in 1 16; do
        for conns in 1 16 64 256; do
          requests=$((pipeline == 1 ? 1000000 : 10000000))
          if [ "$conns" = 1 ]; then requests=$((requests / 5)); fi
          client redis-benchmark -h "$host" -t set,get -c "$conns" -P "$pipeline" \
            -n "$requests" -r 100000 -d 64 --threads 4 --csv |
            sed "s/^/\"$conns\",\"$pipeline\",/"
        done
      done >"$OUT/$scenario-$name.csv"
    else
      sampler=""
      if [ "$scenario" = blobs ]; then
        sample_memory "$host" "$OUT/blobs-$name-docker-stats.txt" &
        sampler=$!
      fi
      client /bench/vapor-bench --addr "$host:6379" --label "$name (Docker)" suite \
        --only "$scenario" --control "$PREFIX-control:6379" "$@" \
        >"$OUT/$scenario-$name.md" 2>"$OUT/$scenario-$name.log"
      if [ -n "$sampler" ]; then
        kill "$sampler" 2>/dev/null || true
      fi
    fi
    docker rm -f "$host" >/dev/null
  done
  order=("${order[1]}" "${order[0]}")
done

echo "load after: $(uptime)" >>"$OUT/environment.txt"
echo "reports are in $OUT" >&2

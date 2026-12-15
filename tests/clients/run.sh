#!/usr/bin/env bash
# Runs the client smoke tests against vapor: tests/clients/run.sh [ioredis|redis-py|go-redis ...]
#
# With no names it runs all three. It builds vapor (or takes the binary in VAPOR_BIN), starts it
# on a free port, runs each client's program against it, and stops it. Each program installs its
# own pinned dependencies first: npm ci from package-lock.json, pip --require-hashes from
# requirements.txt, and go.sum. Needs node and npm, python3 (or PYTHON) and go on the PATH, for
# the clients it runs.
#
# Environment:
#   VAPOR_BIN      a vapor binary to test instead of building one
#   CLIENTS_DIR    where the Python virtualenv and vapor's log go (default target/clients)
#   PYTHON         the Python to make the virtualenv with (default python3)
#
# See "Testing" in docs/design.md.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=${CLIENTS_DIR:-$root/target/clients}
mkdir -p "$work"
work=$(cd "$work" && pwd)

clients=("$@")
if [ ${#clients[@]} -eq 0 ]; then
  clients=(ioredis redis-py go-redis)
fi
for client in "${clients[@]}"; do
  if [ ! -d "$here/$client" ]; then
    echo "no client named $client: ioredis, redis-py or go-redis" >&2
    exit 2
  fi
done

if [ -n "${VAPOR_BIN:-}" ]; then
  vapor=$VAPOR_BIN
else
  echo "Building vapor"
  (cd "$root" && cargo build --release --locked -p vapor-server)
  vapor=$root/target/release/vapor
fi

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
# As the image runs it: freed memory goes back to the system at once.
export MIMALLOC_PURGE_DELAY=0
# Only what's given here: no VAPOR_* setting from the environment changes the server.
env $(env | grep -o '^VAPOR_[A-Z_]*' | sed 's/^/-u /') \
  "$vapor" --port "$port" >"$work/vapor.log" 2>&1 &
server=$!
stop() {
  if kill -0 "$server" 2>/dev/null; then
    kill -TERM "$server"
    wait "$server" || true
  fi
}
trap stop EXIT

for _ in $(seq 1 100); do
  if "$vapor" --healthcheck --port "$port" 2>/dev/null; then
    break
  fi
  if ! kill -0 "$server" 2>/dev/null; then
    echo "vapor exited at startup:" >&2
    cat "$work/vapor.log" >&2
    exit 1
  fi
  sleep 0.1
done
export VAPOR_ADDR=127.0.0.1:$port
echo "vapor is answering on $VAPOR_ADDR"

failed=()
for client in "${clients[@]}"; do
  echo "== $client"
  case $client in
    ioredis)
      (cd "$here/ioredis" && npm ci --no-audit --no-fund --loglevel=error && node smoke.mjs) || failed+=("$client")
      ;;
    redis-py)
      (
        set -e
        venv=$work/redis-py-venv
        "${PYTHON:-python3}" -m venv --clear "$venv"
        "$venv/bin/python" -m pip install --quiet --disable-pip-version-check --require-hashes \
          -r "$here/redis-py/requirements.txt"
        "$venv/bin/python" "$here/redis-py/smoke.py"
      ) || failed+=("$client")
      ;;
    go-redis)
      (cd "$here/go-redis" && go run .) || failed+=("$client")
      ;;
  esac
done

if ! kill -0 "$server" 2>/dev/null; then
  echo "vapor exited during the run:" >&2
  cat "$work/vapor.log" >&2
  exit 1
fi
if [ ${#failed[@]} -gt 0 ]; then
  echo "failed: ${failed[*]}" >&2
  exit 1
fi
echo "all clients passed: ${clients[*]}"

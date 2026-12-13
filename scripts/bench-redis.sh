#!/usr/bin/env bash
# Compares LSM-KV's Redis-protocol server with real Redis, both driven by redis-benchmark.
#
# Run it inside WSL (or any Linux) from a copy of the repository in the Linux file system: /mnt/c and
# /mnt/d are slow enough to distort the result. It needs:
#   - redis-server, redis-cli and redis-benchmark:  sudo apt install -y redis-server redis-tools
#   - JDK 25 in $JAVA_HOME, or in ~/jdk-25 by default
#
# Both servers get the same durability: Redis with AOF on (--appendonly yes --appendfsync $FSYNC),
# LSM-KV with --fsync $FSYNC, the mode of the same name (see ServerConfig.Fsync). Each runs in a fresh
# temporary directory. The output (one CSV per server, plus the machine and versions) goes to
# bench-results/redis-<fsync>-P<pipeline>-<timestamp>/.
#
# Settings, as environment variables (defaults = the benchmark in the project plan):
#   FSYNC=everysec   always | everysec | no
#   REQUESTS=1000000 CLIENTS=50 PIPELINE=16 KEYSPACE=1000000 VALUE_SIZE=3 (redis-benchmark's default)
#   REDIS_PORT=6379 LSM_PORT=6380; both must be free (Ubuntu's redis-server service takes 6379)
set -euo pipefail

cd "$(dirname "$0")/.."
JAVA_HOME="${JAVA_HOME:-$HOME/jdk-25}"
FSYNC="${FSYNC:-everysec}"
REQUESTS="${REQUESTS:-1000000}"
CLIENTS="${CLIENTS:-50}"
PIPELINE="${PIPELINE:-16}"
KEYSPACE="${KEYSPACE:-1000000}"
VALUE_SIZE="${VALUE_SIZE:-3}"
REDIS_PORT="${REDIS_PORT:-6379}"
LSM_PORT="${LSM_PORT:-6380}"

case "$FSYNC" in always|everysec|no) ;; *) echo "FSYNC must be always, everysec or no" >&2; exit 2 ;; esac
for tool in redis-server redis-cli redis-benchmark; do
  command -v "$tool" >/dev/null || { echo "missing $tool: sudo apt install -y redis-server redis-tools" >&2; exit 2; }
done
[ -x "$JAVA_HOME/bin/java" ] || { echo "no JDK at $JAVA_HOME (set JAVA_HOME)" >&2; exit 2; }

OUT="bench-results/redis-${FSYNC}-P${PIPELINE}-$(date -u +%Y%m%dT%H%M%SZ)"
WORK="$(mktemp -d)"
mkdir -p "$OUT" "$WORK/redis" "$WORK/lsm"
REDIS_PID=""
LSM_PID=""

cleanup() {
  [ -n "$REDIS_PID" ] && { redis-cli -p "$REDIS_PORT" shutdown nosave >/dev/null 2>&1 || kill "$REDIS_PID" 2>/dev/null || true; }
  # SIGTERM runs LSM-KV's shutdown hook, which closes the store cleanly.
  [ -n "$LSM_PID" ] && { kill "$LSM_PID" 2>/dev/null || true; wait "$LSM_PID" 2>/dev/null || true; }
  rm -rf "$WORK"
}
trap cleanup EXIT

wait_for_ping() {
  local port=$1
  for _ in $(seq 1 100); do
    [ "$(redis-cli -p "$port" ping 2>/dev/null)" = "PONG" ] && return 0
    sleep 0.1
  done
  echo "nothing answered PING on port $port" >&2
  return 1
}

# A server that was already running would answer in place of ours, with its own settings.
check_port_free() {
  local port=$1
  if redis-cli -p "$port" ping >/dev/null 2>&1; then
    echo "something already answers on port $port. Installing redis-server on Ubuntu starts a service" >&2
    echo "on 6379; stop it with: sudo systemctl disable --now redis-server (or set REDIS_PORT/LSM_PORT)" >&2
    exit 2
  fi
}

# Both servers report their process id in INFO; make sure the one answering is the one started here.
check_is_ours() {
  local port=$1 pid=$2 actual
  actual="$(redis-cli -p "$port" info server | tr -d '\r' | awk -F: '$1 == "process_id" {print $2}')"
  if [ "$actual" != "$pid" ]; then
    echo "port $port is answered by process ${actual:-?}, not the server started here ($pid)" >&2
    exit 1
  fi
}

echo "Building LSM-KV..."
JAVA_HOME="$JAVA_HOME" ./mvnw -B -q -pl core -am compile

{
  echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "kernel: $(uname -sr)"
  echo "cpus: $(nproc)"
  echo "memory: $(free -h | awk '/^Mem:/ {print $2}')"
  echo "redis: $(redis-server --version)"
  echo "java: $("$JAVA_HOME/bin/java" -version 2>&1 | head -1)"
  echo "commit: $(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "settings: FSYNC=$FSYNC REQUESTS=$REQUESTS CLIENTS=$CLIENTS PIPELINE=$PIPELINE KEYSPACE=$KEYSPACE VALUE_SIZE=$VALUE_SIZE"
} > "$OUT/env.txt"
cat "$OUT/env.txt"

check_port_free "$REDIS_PORT"
check_port_free "$LSM_PORT"
redis-server --port "$REDIS_PORT" --dir "$WORK/redis" --appendonly yes --appendfsync "$FSYNC" --save "" \
  --daemonize no > "$OUT/redis-server.log" 2>&1 &
REDIS_PID=$!
"$JAVA_HOME/bin/java" -Xmx2g -cp core/target/classes io.github.surya_8143.lsmkv.cli.Main server \
  --dir "$WORK/lsm" --port "$LSM_PORT" --fsync "$FSYNC" > "$OUT/lsmkv-server.log" 2>&1 &
LSM_PID=$!
wait_for_ping "$REDIS_PORT"
wait_for_ping "$LSM_PORT"
check_is_ours "$REDIS_PORT" "$REDIS_PID"
check_is_ours "$LSM_PORT" "$LSM_PID"

for target in redis:$REDIS_PORT lsmkv:$LSM_PORT; do
  name=${target%%:*}
  port=${target##*:}
  echo "redis-benchmark against $name (port $port)..."
  redis-benchmark -p "$port" -t set,get -n "$REQUESTS" -c "$CLIENTS" -P "$PIPELINE" -r "$KEYSPACE" \
    -d "$VALUE_SIZE" --csv | tee "$OUT/$name.csv"
  redis-cli -p "$port" info > "$OUT/$name-info.txt" 2>&1 || true
done

echo "Results in $OUT"

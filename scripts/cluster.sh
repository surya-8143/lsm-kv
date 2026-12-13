#!/usr/bin/env bash
# Runs a three-node LSM-KV cluster on this machine, to try replication and failover.
#
# Node N serves Redis clients on 127.0.0.1:638N and talks Raft on port 700N. It keeps its data in
# data/cluster/nN and logs to cluster-logs/nN.log. Build the jar first:
#
#     ./mvnw -B -DskipTests package
#
# Commands:
#
#     scripts/cluster.sh start        start every node that isn't running
#     scripts/cluster.sh start 2      start node 2 alone (after a kill: it catches up)
#     scripts/cluster.sh status       each node's role, term, leader and applied index
#     scripts/cluster.sh kill 2       kill node 2 at once (SIGKILL), as a crash would
#     scripts/cluster.sh stop         stop every node (SIGTERM, then SIGKILL after 5 s)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOGS="$ROOT/cluster-logs"
DATA="$ROOT/data/cluster"
IDS=(1 2 3)
PEERS="1=127.0.0.1:7001/6381,2=127.0.0.1:7002/6382,3=127.0.0.1:7003/6383"
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"

jar() {
  local j
  for j in "$ROOT"/core/target/lsm-kv-core-*.jar; do
    case "$j" in *sources*|*javadoc*|*tests*) continue ;; esac
    [ -f "$j" ] && { echo "$j"; return; }
  done
  echo "No jar in core/target. Build it first: ./mvnw -B -DskipTests package" >&2
  exit 1
}

node_pid() {
  local file="$LOGS/n$1.pid"
  [ -f "$file" ] || return 1
  local pid
  pid="$(cat "$file")"
  kill -0 "$pid" 2>/dev/null || return 1
  echo "$pid"
}

start_node() {
  local n="$1"
  if node_pid "$n" >/dev/null; then
    echo "node $n is already running"
    return
  fi
  mkdir -p "$LOGS" "$DATA/n$n"
  nohup "$JAVA" -jar "$(jar)" node --id "$n" --peers "$PEERS" --dir "$DATA/n$n" \
    >"$LOGS/n$n.log" 2>&1 &
  echo $! >"$LOGS/n$n.pid"
  echo "node $n started (pid $!): clients on 127.0.0.1:$((6380 + n)), log cluster-logs/n$n.log"
}

kill_node() {
  local n="$1" signal="$2" pid
  if ! pid="$(node_pid "$n")"; then
    echo "node $n is not running"
    return
  fi
  kill "-$signal" "$pid"
  if [ "$signal" = TERM ]; then
    for _ in $(seq 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    kill -0 "$pid" 2>/dev/null && kill -KILL "$pid"
  fi
  rm -f "$LOGS/n$n.pid"
  echo "node $n stopped (pid $pid, SIG$signal)"
}

# Sends INFO cluster over bash's /dev/tcp (no redis-cli needed) and prints the reply's lines.
cluster_info() {
  local port="$1" header length
  { exec 3<>"/dev/tcp/127.0.0.1/$port"; } 2>/dev/null || return 1
  printf '*2\r\n$4\r\nINFO\r\n$7\r\ncluster\r\n' >&3
  IFS= read -r -t 2 header <&3 || { exec 3>&-; return 1; }
  header="${header%$'\r'}"
  length="${header#\$}"
  head -c "$length" <&3 | tr -d '\r'
  exec 3>&-
}

field() {
  sed -n "s/^$1://p" <<<"$2"
}

status() {
  printf '%-5s %-8s %-15s %-14s %-6s %-16s %-8s %s\n' node pid client role term leader commit applied
  local n pid info
  for n in "${IDS[@]}"; do
    if pid="$(node_pid "$n")" && info="$(cluster_info $((6380 + n)))"; then
      printf '%-5s %-8s %-15s %-14s %-6s %-16s %-8s %s\n' "$n" "$pid" "127.0.0.1:$((6380 + n))" \
        "$(field role "$info")" "$(field term "$info")" "$(field leader "$info")" \
        "$(field commit_index "$info")" "$(field last_applied "$info")"
    elif pid="$(node_pid "$n")"; then
      printf '%-5s %-8s %-15s %s\n' "$n" "$pid" "127.0.0.1:$((6380 + n))" "not answering"
    else
      printf '%-5s %-8s %-15s %s\n' "$n" "" "127.0.0.1:$((6380 + n))" "down"
    fi
  done
}

case "${1:-}" in
  start)
    if [ -n "${2:-}" ]; then start_node "$2"; else for n in "${IDS[@]}"; do start_node "$n"; done; fi ;;
  kill)
    [ -n "${2:-}" ] || { echo "kill needs a node id: scripts/cluster.sh kill 2" >&2; exit 2; }
    kill_node "$2" KILL ;;
  stop)
    for n in "${IDS[@]}"; do kill_node "$n" TERM; done ;;
  status)
    status ;;
  *)
    sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
    exit 2 ;;
esac

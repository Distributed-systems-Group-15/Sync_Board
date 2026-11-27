#!/usr/bin/env bash
# A SynBoard cluster as separate processes on this machine, for development.
# The real deployment (one VM per node) is scripts/cluster.sh.
#
#   scripts/run_local.sh start        start n1..n3 (http 8001-8003, peer 9001-9003)
#   scripts/run_local.sh add <k>      start n<k> (k=4..9) and JOIN it to the running cluster
#   scripts/run_local.sh crash <k>    kill -9 node n<k>
#   scripts/run_local.sh revive <k>   start node n<k> again
#   scripts/run_local.sh restart <k>  stop and start node n<k> (a removed node rejoins this way)
#   scripts/run_local.sh status       role/term/leader of every local node
#   scripts/run_local.sh stop         stop all local nodes
#   scripts/run_local.sh reset        stop and delete the data of n1..n9 (fresh board)
#   scripts/run_local.sh test         run the test suite
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
DATA="${SYNBOARD_DATA:-$ROOT/data}"
mkdir -p "$DATA"

node_number() {  # the commands take the number of a node: 1 for n1, 2 for n2, ...
  case "${1:-}" in
    [1-9]) ;;
    *) echo "expected a node number from 1 to 9, e.g. '$0 $2 2' (got '${1:-}')" >&2; exit 1 ;;
  esac
}

start_node() {  # start_node <k>
  local k="$1" i args=""
  if [ -f "$DATA/n$k.pid" ] && kill -0 "$(cat "$DATA/n$k.pid")" 2>/dev/null; then
    echo "n$k already running"; return
  fi
  # n4 and up are not in the cluster file and have to say where they listen
  [ "$k" -le 3 ] || args="--host 127.0.0.1 --peer-port 900$k --http-port 800$k"
  # --join only matters for a node the cluster does not have (any more)
  args="$args --join"
  for i in 1 2 3; do [ "$i" = "$k" ] || args="$args 127.0.0.1:900$i"; done
  # shellcheck disable=SC2086
  nohup python3 -m synboard.node --id "n$k" --config config/cluster.local.json \
    --data-dir "$DATA/n$k" $args >> "$DATA/n$k.out" 2>&1 &
  echo $! > "$DATA/n$k.pid"
  echo "n$k started -> http://127.0.0.1:800$k/"
}

status() {
  for k in 1 2 3 4 5 6 7 8 9; do
    curl -s -m 1 "http://127.0.0.1:800$k/api/status" | python3 -c "
import json, sys
s = json.load(sys.stdin)
print(f\"  {s['node']:<4} {s['role']:<9} term={s['term']:<3} leader={str(s['leader']):<4} applied={s['last_applied']:<5} digest={s['digest']} members={','.join(s['members'])}\")
" 2>/dev/null || true
  done
}

case "${1:-help}" in
  start)  for k in 1 2 3; do start_node "$k"; done; sleep 4; status ;;
  add)    node_number "${2:-}" add; start_node "$2"; sleep 5; status ;;
  crash)  node_number "${2:-}" crash
          kill -9 "$(cat "$DATA/n$2.pid" 2>/dev/null)" 2>/dev/null && echo "n$2 killed" || echo "n$2 is not running" ;;
  revive) node_number "${2:-}" revive; start_node "$2" ;;
  restart) node_number "${2:-}" restart; k="$2"
          if [ -f "$DATA/n$k.pid" ]; then
            pid="$(cat "$DATA/n$k.pid")"
            kill "$pid" 2>/dev/null || true
            for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
          fi
          start_node "$k"; sleep 4; status ;;
  status) status ;;
  stop)   for f in "$DATA"/*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null || true; rm -f "$f"; done; echo stopped ;;
  reset)  "$0" stop
          # only what this script created: other nodes may keep their data in the same folder
          rm -rf "$DATA"/n[1-9] "$DATA"/n[1-9].out "$DATA"/n[1-9].pid; echo "data wiped" ;;
  test)   shift; exec python3 -m unittest discover -s tests -t . "$@" ;;
  *)      sed -n '2,13p' "$0" ;;
esac

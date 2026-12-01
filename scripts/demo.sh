#!/usr/bin/env bash
# demo.sh: a two-minute tour. Starts a master on 6379 and a replica on 6380,
# then runs real redis-cli commands against them.
#
#   ./scripts/demo.sh          run straight through
#   ./scripts/demo.sh --pause  wait for Enter between steps (for presenting)
set -euo pipefail

MASTER=6379
REPLICA=6380
PAUSE=${1:-}
BIN=$(mktemp -d)/redis-server

command -v redis-cli >/dev/null || { echo "needs redis-cli (brew install redis)"; exit 1; }
for p in $MASTER $REPLICA; do
  if nc -z localhost "$p" 2>/dev/null; then echo "port $p is busy; stop whatever is using it"; exit 1; fi
done

cd "$(dirname "$0")/.."
go build -o "$BIN" ./cmd/redis-server

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; }
trap cleanup EXIT

step() {
  echo
  echo "## $1"
  if [[ $PAUSE == --pause ]]; then read -r -p "(press Enter)"; fi
}
run() {
  echo "\$ redis-cli $*"
  redis-cli --no-raw "$@" | sed 's/^/  /'
}

step "Start a master on :$MASTER"
"$BIN" --port $MASTER 2>/dev/null & pids+=($!)
sleep 0.3
run -p $MASTER ping
run -p $MASTER echo "hello from Go"

step "SET and GET"
run -p $MASTER set user:1 rohan
run -p $MASTER get user:1
run -p $MASTER get nobody

step "Expiry: this key lives for 1.5 seconds"
run -p $MASTER set session abc px 1500
run -p $MASTER pttl session
sleep 1.6
run -p $MASTER get session

step "SET NX: only the first client gets the lock"
run -p $MASTER set lock client-a nx
run -p $MASTER set lock client-b nx

step "Start a replica on :$REPLICA. It handshakes and copies existing keys"
"$BIN" --port $REPLICA --replicaof "localhost $MASTER" 2>/dev/null & pids+=($!)
sleep 0.5
run -p $REPLICA get user:1

step "New writes on the master stream to the replica"
run -p $MASTER set city daytona
run -p $MASTER del lock
sleep 0.1
run -p $REPLICA get city
run -p $REPLICA get lock

step "The replica is read-only"
run -p $REPLICA set city miami

step "Both sides agree on the replication offset"
redis-cli -p $MASTER info replication | tr -d '\r' | grep -E 'role|offset' | sed 's/^/  master:  /'
redis-cli -p $REPLICA info replication | tr -d '\r' | grep -E 'role|offset|link' | sed 's/^/  replica: /'
echo

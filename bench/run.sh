#!/usr/bin/env bash
# Run from the repository root against dedicated, disposable Redis servers.
set -eu
: "${SINGLE:?specify a dedicated standalone Redis address}"
: "${CLUSTER:?specify three comma-separated cluster seeds}"
out=${OUT:-bench/run-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/timerxbench
failed=0
trial(){
  name=$1; addr=$2; shift 2
  echo "$(date -Is) $name-$round"
  if ! "$bin" -addr "$addr" -lead 3s -out "$out/$name-$round.json" "$@"; then
    echo "FAILED $name-$round" >&2
    failed=1
  fi
}
for ((round=1; round<=${ROUNDS:-2}; round++)); do
  trial single "$SINGLE" -n 10000
  trial dual "$SINGLE" -n 10000 -instances 2
  trial slot "$CLUSTER" -n 10000
  trial shards "$CLUSTER" -n 10000 -shards 3
  trial periodic "$SINGLE" -mode cluster -n 10000
  trial paced "$SINGLE" -n 10000 -rate 1000 -work 10ms
  trial fasttick "$SINGLE" -n 10000 -rate 1000 -work 10ms -tick 20ms
  trial limited "$SINGLE" -n 5000 -rate 1000 -work 20ms -workers 10
done
exit "$failed"

#!/usr/bin/env bash
# Two longer standalone scenarios; do not overlap the default suite.
set -eu
: "${SINGLE:?specify a dedicated standalone Redis address}"
out=${OUT:-bench/extended-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out"
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/timerxbench
"$bin" -addr "$SINGLE" -lead 10s -n 100000 -timeout 120s -out "$out/burst100k.json"
"$bin" -addr "$SINGLE" -lead 6s -n 60000 -rate 1000 -tick 20ms -work 10ms -out "$out/minute.json"

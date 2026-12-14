#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
out=results/revision-4
mkdir -p "$out"
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/replay
run() { "$bin" -hosts 10000 -jobs 1000000 -drop-every 101 "$@"; }
run -seed 42 -response-delay-ms 50 -policies adaptive-backoff,transition,pressure,authority,authority-wait > "$out/burst-42-delay50.jsonl"
for seed in 42 71 123 999; do run -seed "$seed" -policies adaptive-backoff,authority,authority-wait; done > "$out/holdout.jsonl"
for d in 25 250; do run -seed 71 -response-delay-ms "$d" -policies transition,authority,authority-wait; done > "$out/delayed.jsonl"
for scenario in quiet steady saturated microburst; do "$bin" -hosts 1000 -jobs 100000 -seed 71 -scenario "$scenario" -response-delay-ms 50 -drop-every 101 -policies adaptive-backoff,authority,authority-wait; done > "$out/scenarios.jsonl"
go test -race -count=1 ./... > "$out/race.txt"
go vet ./...
go run ./cmd/admission-stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000 > "$out/stress.json"

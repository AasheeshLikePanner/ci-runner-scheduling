#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
out=results/revision-3
mkdir -p "$out"
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/replay
run() { "$bin" -hosts 10000 -jobs 1000000 -drop-every 101 "$@"; }
for t in 250 500 1000 2000; do run -probe-ms "$t" -policies transition; done > "$out/tune-42.jsonl"
for t in 25 100 250 500 1000 2000; do run -probe-ms "$t" -policies adaptive-tuned; done > "$out/backoff-tune-42.jsonl"
for t in 500 1000 2000 4000 8000; do run -probe-ms "$t" -policies adaptive-budget; done > "$out/backoff-budget-42.jsonl"
run -policies transition,adaptive-backoff > "$out/verify-42.jsonl"
run -policies transition > "$out/delta-42.jsonl"
for seed in 71 123 999; do run -seed "$seed" -policies fixed-ttl,adaptive-backoff,transition; done > "$out/holdout.jsonl"
for scenario in quiet steady saturated microburst; do "$bin" -hosts 1000 -jobs 100000 -seed 71 -scenario "$scenario" -drop-every 101 -policies adaptive-backoff,transition; done > "$out/scenarios.jsonl"
run -seed 71 -event-delay-ms 2000 -drop-every 20 -policies adaptive-backoff,transition > "$out/delayed.jsonl"
for d in 25 50 100 250; do run -seed 71 -response-delay-ms "$d" -policies transition; done > "$out/response-delay.jsonl"
for d in 0 25 50 100 250; do run -seed 71 -response-delay-ms "$d" -policies pressure; done > "$out/pressure-delay.jsonl"
go test -race -count=1 ./... > "$out/race.txt"
go vet ./...
go run ./cmd/stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000 > "$out/stress.json"

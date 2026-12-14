#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mkdir -p results
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/replay
for seed in 42 71; do
 "$bin" -hosts 10000 -jobs 1000000 -scenario burst -seed "$seed" -drop-every 101 > "results/burst-10k-1m-seed$seed.jsonl"
done
for scenario in quiet steady saturated burst microburst; do
 "$bin" -hosts 1000 -jobs 100000 -scenario "$scenario" -seed 42 -drop-every 101 > "results/$scenario-1k-100k-seed42.jsonl"
done
"$bin" -hosts 1000 -jobs 100000 -scenario burst -seed 42 -event-delay-ms 2000 -drop-every 20 > results/burst-1k-100k-delay2s-drop5pct.jsonl
go run ./cmd/stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000 > results/stress-10k-1m.json
go test -race -count=1 ./... > results/race.txt
go test -run '^$' -bench 'Benchmark(Concurrent)?Placement$' -benchtime=200000x -count=3 ./placement > results/bench.txt
go vet ./...

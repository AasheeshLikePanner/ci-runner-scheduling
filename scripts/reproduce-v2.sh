#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
out=results/revision-2
mkdir -p "$out"
bin=$(mktemp)
trap 'rm -f "$bin"' EXIT
go build -o "$bin" ./cmd/replay
policies=fixed-ttl,adaptive-backoff,observed-gated,feedback,circuit,availability
for seed in 42 71; do
 "$bin" -hosts 10000 -jobs 1000000 -seed "$seed" -drop-every 101 -policies "$policies" > "$out/burst-10k-1m-$seed.jsonl"
done
"$bin" -hosts 1000 -jobs 100000 -event-delay-ms 2000 -drop-every 20 -policies "$policies" > "$out/delayed.jsonl"
go test -race -count=1 ./... > "$out/race.txt"
go vet ./...
go test -run '^$' -bench 'Benchmark(SparsePlacement|PlacementDensity)$' -benchtime=100000x -count=3 ./placement > "$out/index-bench.txt"
go run ./cmd/stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000 > "$out/stress.json"

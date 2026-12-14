# CI runner scheduling

A Go placement engine for heterogeneous CI fleets. Prefer warm hosts without overriding CPU/RAM limits, avoid unnecessary backup allocations, and recover admission state after a crash.

- **Cache locality:** 17.8% of all arrivals placed on warm primary hosts vs 3.2% with binpacking (1M synthetic jobs, 10K modeled hosts); 222 extra overflow jobs, a 0.23% relative increase.
- **Capacity recovery:** 29.2% fewer overflow jobs vs a modeled 30-second cooldown, with higher failed-probe pressure and a 500 ms modeled p99 regression.
- **Durable admission:** 1M logical jobs at 27,876/s, 2.43 ms p99 submission latency, zero observed ledger violations; group commit improved 64-client throughput 18.1x.
- **Crash safety:** forced-process-kill recovery, duplicate reservation protection, stale host update rejection and bounded journal compaction.

## Run it

Go 1.23+, standard library only.

```sh
go run ./cmd/cache-replay -dynamic -hosts 10000 -jobs 1000000 -seed 42 -load 8
```

```sh
go test -race ./...
go vet ./...
```

## What the engine does

- **Placement:** exact CPU/RAM and compatibility-class eligibility with a two-level bitmap. Bounded candidate scoring preserves larger feasible shapes where possible. Authorized warm-host hints cannot override eligibility or an existing reservation.
- **Admission:** atomic reservations, bounded waiting with deadlines, stable job identities and versioned host updates.
- **Recovery:** checksummed local journal, ordered group commit, checkpoint restoration and finalized-ID retirement. Durable acknowledgements follow disk synchronization.
- **Routing:** compare fixed cooldowns, adaptive backoff, event-driven recovery and admission at the capacity authority.
- **Integration:** optional read-only Nomad event reconciliation adapter. The core has no provider dependency.

## Results and reproducibility

| Experiment | Result | Evidence |
|---|---|---|
| Cache-aware placement | 177,833 vs 32,121 warm placements; 97,854 vs 97,632 overflow jobs | [Cache replay](docs/cache-placement.md) |
| Authority-side admission | 134,664 vs 140,773 overflow jobs with 50 ms modeled response delay | [Authority results](docs/authority-results.md) |
| Durable throughput | 18.1x improvement at 64 clients; 9% regression at one client | [Group commit](docs/group-commit-results.md) |
| In-memory retention | 236.9 to 0.82 MiB post-GC heap with explicit finalized-ID watermark | [Retention results](docs/retention-results.md) |
| Concurrency and crash tests | One-million-job host churn and forced process termination | [Audit](docs/audit-results.md) |
| Sparse placement | Up to 15.6x faster search in deliberately sparse one-million-host index | [Routing and index results](docs/routing-results.md) · [Raw index benchmark](results/revision-2/index-bench.txt) |

More reproduction commands:

```sh
go run ./cmd/replay -hosts 10000 -jobs 1000000 -seed 42 -response-delay-ms 50 -policies adaptive-backoff,transition,authority,authority-wait
GOMAXPROCS=4 go run ./cmd/journal-stress -jobs 1000000 -workers 64 -hosts 10000
GOMAXPROCS=4 go run ./cmd/journal-stress -jobs 1000000 -workers 64 -hosts 10000 -preferred
sh scripts/reproduce-cache.sh
```

See [implementation and benchmark detail](docs/benchmark-overview.md), [integration contract](docs/nomad-watch.md), [raw results](results/) and [reproduction scripts](scripts/).

## Limits

The routing and cache experiments use synthetic workloads; cache presence is not measured build-time or network-transfer savings. Stress tests execute real Go operations and disk synchronization against modeled hosts, not actual CI jobs or VM launches. No policy dominates every workload. The initial p99 improvement goal was not reached.

The journal is local, not replicated. External provisioning requires independent idempotency and reconciliation. Cache hints require caller-side authorization; full tenant isolation and network authentication are not implemented. Live cluster integration and production traces have not been validated.

## Prior art

[Research notes and source attribution](docs/research.md) cover published scheduling policies, multidimensional bin packing, candidate selection, capacity fragmentation and host-local caching. This is an independent implementation and does not claim production improvements for any existing provider.

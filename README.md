# CI runner scheduling

Experiments in capacity-aware routing for CI compute fleets. When primary placement fails, a router can temporarily send jobs to backup infrastructure to avoid repeated failed placement requests. A fixed cooldown may remain active after usable capacity returns. This project compares that policy with event-driven recovery, adaptive backoff and authoritative allocation feedback.

Motivated by [WarpBuild's published scheduling architecture](https://www.warpbuild.com/blog/scheduling-ci-jobs). [Jog](https://usejog.com/docs/runners/) and [Avrea](https://docs.avrea.com/changelog/) operate related runner infrastructure, but their private placement implementations and the applicability of this optimization are unverified. This is independent research, not a production integration or a claim that any company has an unsolved bug.

## Cache locality without overriding capacity constraints

A bounded warm-host preference now sits above the same authoritative CPU/RAM and placement-class index. The caller supplies at most 64 authorized candidate host IDs. Eligibility is rechecked under the reservation lock; cache hints cannot reopen drained hosts, override class restrictions or change an already-issued reservation. The heuristic limits the score penalty and avoids destroying more larger-CPU shape opportunities than its sampled binpack baseline. The same preference is now available through `Admission.SubmitPreferred` and `Journal.SubmitPreferred`, not just the allocator benchmark. The durable path records bounded host IDs and score slack (never cache contents or repository identifiers) and replays the original placement. Hints are advisory and do not alter existing decisions; waiting jobs use fresh eligible capacity instead of retaining stale hints. Older readers must not open journals containing the new command type.

In a one-million-arrival replay over 10,000 modeled hosts starting with empty caches (seed 42, moderate offered load), a strict warm preference selects **177,833 warm primary placements versus 32,121** for binpack, with **97,854 versus 97,632** overflow jobs. A looser preference gets 314,759 warm placements but increases overflow to 98,756 and increases large-job overflow. These are simulated cache-presence counts, not measured cache-hit latency, transfer savings or cloud costs. The held-out seeds and saturated cases include regressions; no policy dominates. [Full comparison, assumptions and target alignment](docs/cache-placement.md).

```sh
go run ./cmd/cache-replay -dynamic -hosts 10000 -jobs 1000000 -seed 42 -load 8
```

## Nomad event bridge

The read-only `nomadwatch` package treats event-stream notifications as invalidations and coalesces reconciliation on initial connection, reconnect, disconnect and periodic ticks. A local HTTP fixture delivered 100,000 event frames per run with duplicate indexes and a malformed frame; three runs at a 100 ms minimum refresh interval triggered 7–8 serialized reconciliation callbacks each. The CLI emits aggregate node eligibility and namespace allocation counts, not free capacity. It refuses insecure non-loopback transport and redirects, and does not log event payloads. No live Nomad cluster or allocation-writing integration has been tested. [Integration contract and reproduction](docs/nomad-watch.md).

## Durable admission at scale

Concurrent journal callers now share a disk sync in bounded batches. Every command retains its own checksummed frame and receives a result only after the batch sync and ordered state-machine application. Compaction atomically replaces the log with a durable, checksummed state image under an exclusive writer lock; late retries remain fenced after restart. A full queue returns a retryable error before accepting work.

Same durable submit/release pair benchmark, median of three runs on the local filesystem, four Go execution threads:

| Clients | One sync per command | Group commit | Throughput ratio |
|---:|---:|---:|---:|
| 1 | 450 us/pair | 497 us/pair | 0.91x |
| 8 | 587 us/pair | 155 us/pair | 3.79x |
| 24 | 514 us/pair | 56.4 us/pair | 9.12x |
| 64 | 534 us/pair | 29.6 us/pair | 18.1x |

These are inverse aggregate throughput, not individual request latency. A separate **one-million-job** durable stress run (64 clients, 10,000 modeled hosts, one submit + one identical retry + one release per job, retirement and compaction every 10,000 jobs) achieved **27,876 logical jobs/s**, p99 submit 2.43 ms, zero observed ledger violations and 101 sampled delayed retries rejected. Peak measured journal size before compaction 8.77 MB; last compacted size 1.00 MB; longest retire/compact barrier 16.6 ms. Restart and invariant checks succeeded. All jobs fit on primary in this throughput workload; it does not exercise routing saturation or start VMs. [Raw results and methodology](docs/group-commit-results.md).

```sh
GOMAXPROCS=4 go test ./placement -run '^$' -bench '^BenchmarkJournalParallel$' -benchtime=300ms -count=3
GOMAXPROCS=4 go run ./cmd/journal-stress -jobs 1000000 -workers 64 -hosts 10000
GOMAXPROCS=4 go run ./cmd/journal-stress -jobs 1000000 -workers 64 -hosts 10000 -preferred
GOMAXPROCS=4 go test -race ./...
```

## Durability and verification

The optional Linux/macOS `placement.Journal` serializes commands, writes checksummed frames, and fsyncs before applying the commands or returning decisions. Restart replays the log under an exclusive advisory writer lock. Incomplete final frames are truncated; complete corrupt frames fail closed. A command whose acknowledgement was lost can be replayed, so callers must retain the same job identity. A historical `Primary` decision is not permission to start a second VM: downstream provisioning must independently enforce idempotency and reconcile uncertain outcomes.

A real child-process kill test recovers acknowledged reservations, overflow decisions, pending deadlines and retired IDs without a graceful shutdown. Fresh race tests and vet pass. The earlier synchronous journal benchmark (one submit and release, two fsyncs per iteration) has a median of 689 us per pair, about 1,451 pairs/s on the local filesystem. This is deliberately reported separately from the in-memory fast path; no million-job/s durability claim is made. A fresh five-million-job in-memory run reached 982,459 logical jobs/s with zero ledger violations, while a more demanding concurrent host-update workload achieved 327,243 logical jobs/s. [Audit methodology and raw measurements](docs/audit-results.md).

## Bounded idempotency retention

Long-running admission services cannot retain every completed job forever. Rather than use a TTL (which can accidentally re-admit a delayed retry), the allocator and admission authority accept an explicit finalized-ID watermark. Waiting or active work below the proposed watermark rejects the entire update. The allocator and admission checkpoints preserve the fence. The optional local journal below persists admission commands before acknowledging them; external execution still requires reconciliation.

Measured locally with 10,000 modeled hosts, 24 clients, one million unique admissions, one retry and release per successful job; median of three runs, 50,000-job retirement batches:

| Metric | Unbounded retention | Watermark retirement |
|---|---:|---:|
| Post-GC live Go heap | 236.9 MiB | 0.82 MiB |
| Peak retained decisions | 1,000,000 | 50,000 |
| Logical jobs/s | 441,984 | 912,163 |
| Allocation invariant violations | 0 | 0 |

A separate five-million-job run retained at most 50,000 decisions, ended at 0.85 MiB of live Go heap and rejected all 100 sampled delayed retries. Retirement runs under the authority lock; the five-million-job run had a maximum retirement duration of 17.2 ms. These measurements use a batch barrier, not an online contended latency test. They exclude real VM provisioning, RPC, persistence and actual CI execution. [Methodology and raw data](docs/retention-results.md).

```sh
GOMAXPROCS=4 go run ./cmd/retention-stress -retire=false
GOMAXPROCS=4 go run ./cmd/retention-stress -retire=true
GOMAXPROCS=4 go run ./cmd/retention-stress -jobs 5000000 -retire=true
```

## Latest result: authoritative admission

The final experiment moves admission into the allocator rather than trying to predict its state from delayed remote hints. One atomic request reserves primary capacity or returns a terminal overflow decision. An optional bounded deadline queue waits for a release or accepted host update. The authority owns all reservations; a mirror of an independent scheduler is not sufficient.

One million synthetic jobs, 10,000 hosts, 50ms additional modeled authority response delay:

| Policy | Overflow jobs | Failed placement attempts | Modeled p99 |
|---|---:|---:|---:|
| Adaptive backoff | 140,773 | 9,189 | 8.00s |
| Transition router | 140,052 | 28,949 | 8.50s |
| Authority immediate | 134,664 | 0 | 8.05s |
| Authority with 250ms wait | 131,533 | 0 | 8.30s |

Immediate admission reduces overflow 4.3% versus backoff and avoids speculative allocation attempts, at the cost of an extra modeled 50ms on p99 and a request to the authority for every job. Four zero-delay seeds show 3.8–5.8% less overflow without a modeled p99 change. Bounded waiting reduces overflow further but increases latency; saturation can reverse the immediate policy's overflow advantage. Zero failed placement attempts does not mean zero rejected admission checks or zero request overhead. See [methodology, trade-offs and integration contract](docs/authority-results.md).

Actual local concurrency stress: one million logical submissions, 24 clients, 100,000 stale host updates rejected, zero invariant violations, approximately 397,661 logical submissions/s including retries and releases in the measured workload. p99 Submit latency 144.1 us. The race detector and vet passed. These are in-process Go measurements, not actual CI throughput.

```sh
go run ./cmd/replay -hosts 10000 -jobs 1000000 -seed 42 -response-delay-ms 50 -policies adaptive-backoff,transition,authority,authority-wait
go run ./cmd/admission-stress
sh scripts/reproduce-v4.sh
```

The local feasibility experiment is complete. It is not a verified production integration for WarpBuild, Jog or Avrea. The original 20% p99 reduction target was not achieved.

## Earlier routing results (revision 3)

A transition-aware router with response feedback and a one-second liveness interval now reduces failed probes and overflow simultaneously on the fast-feedback million-job burst replay. The compact delta protocol returns only changed shape records instead of a full snapshot.

| Policy | Overflow jobs | Failed primary probes | Modeled p99 |
|---|---:|---:|---:|
| Standard adaptive backoff | 140,773 | 9,189 | 8.0s |
| Similar-probe backoff (4s initial) | 153,915 | 971 | 8.0s |
| Transition router | 139,361 | 807 | 8.0s |

The transition router has 91.2% fewer failed probes and 1.0% fewer overflow jobs than standard backoff. Against the similar-probe backoff it has 9.5% fewer overflow jobs. Its delta responses contain 98.4% fewer shape records than the full snapshot variant, not 98.4% fewer network bytes. Three held-out million-job seeds confirm the fast-feedback trend.

Delayed response experiments expose a remaining problem: even 25ms of feedback delay can cause repeated attempts against stale positive hints. An experimental headroom-based in-flight throttle avoids the p99 regression but increases overflow. The standard and aggressive backoff sweeps, saturation cases, response delay tests and negative results are retained in [routing results](docs/routing-results.md) and [raw revision 3 results](results/revision-3/). No universal improvement or production integration is claimed.

## Earlier results (revision 2)

One million synthetic CI arrivals across 10,000 heterogeneous hosts, seed 42. All policies receive identical arrivals, runtime distributions and initial capacity. Event delivery has up to 250 ms delay, duplicate observations (host feed) and approximately 1% event loss. Startup times are modeled, not measured VM boot times.

| Routing policy | Overflow jobs | Failed primary probes | p99 startup |
|---|---:|---:|---:|
| Fixed 30s cooldown | 185,554 | 68 | 8.0s |
| Adaptive exponential backoff | 140,773 | 9,189 | 8.0s |
| Event-driven recovery | 131,402 | 34,639 | 8.5s |
| Allocation-response feedback | 148,820 | 341 | 8.0s |
| Single-probe recovery gate | 142,011 | 10,356 | 8.5s |
| Compact shape-availability feed | 142,959 | 10,530 | 8.5s |

Allocation-response feedback removes 96.3% of failed probes versus adaptive backoff, but increases overflow job count by 5.7%. It uses 1.3% fewer modeled backup CPU-seconds, because runner shapes differ. Event-driven recovery reduces overflow 29.2% versus the fixed cooldown, but increases failed probes substantially and worsens p99. No policy wins on every metric. The compact feed emits 58,909 shape-transition events on this trace; it does not include the bytes or cost of response snapshots.

The experiment has not met the original 20% p99 improvement goal. The raw results include a second million-job seed, delayed/dropped observations and previous experiments. See [results/revision-2](results/revision-2/) and [initial results](docs/initial-results.md).

### Faster sparse placement

A two-level bitmap skips empty eligibility words in sparse fleets without changing the placement order or candidate scoring. Dense fleets use the original scan. The reference iterator is retained for controlled comparison; both paths maintain the summary index, so this comparison isolates search, not total maintenance overhead.

Median of three runs, 100,000 reserve-and-release operations per run, with one eligible host per 16,381 modeled hosts:

| Fleet size | Linear bitmap | Two-level bitmap | Speedup |
|---|---:|---:|---:|
| 10,000 | 629 ns | 256 ns | 2.45x |
| 100,000 | 4.24 us | 375 ns | 11.3x |
| 1,000,000 | 8.29 us | 531 ns | 15.6x |

At 100% eligibility the median is 389 ns versus 342 ns for the reference; at 10% it is 465 ns versus 449 ns. The sparse result is not a general fleet-wide speedup. These are local allocator operations, not job executions. The density matrix is in [index-bench.txt](results/revision-2/index-bench.txt).

### Concurrent stress

24 clients, one million logical jobs, 10,000 modeled hosts, 100,000 host updates and 100,000 deliberately stale updates. Latest run: 798,595 logical jobs/s, p99 Reserve latency 39.6 us, all jobs completed, all stale updates rejected, zero ledger violations. Actual Go execution in a shared Linux sandbox; no VMs were launched. Results vary by run.

## Implementation

- `placement.Engine`: authoritative in-process CPU/RAM eligibility index, bounded placement scoring, atomic reservations, idempotent retries and release, host revision fencing, invariant checks.
- `placement.Observer`: versioned absolute host views; stale events are ignored. Positive observations are hints, not allocation guarantees.
- `placement.Gate`: per-shape negative cache, single half-open recovery probe, generation-aware reopening, bounded probe lease and stale completion fencing. Unknown transport outcomes are distinct from confirmed no capacity. The caller must reconcile uncertain job identities before trying a different provider.
- `placement.Availability`: compact, versioned shape boundary snapshots; only transitions between zero and nonzero eligible capacity change the revision. A production stream must provide authority epoch fencing and resynchronization after a restart.
- `placement.TransitionRouter`: epoch-fenced response feedback, complete delta watermarks, periodic recovery of missing events and optional capacity-sensitive in-flight leases.
- `placement.Admission`: atomic eligibility and reservation, stable per-job decisions, bounded per-shape waiting queues and deadline heap, lookup for uncertain responses.
- Checkpoints: checksum, atomic replacement, ledger restoration. Not a durable WAL or a replicated state machine.
- `cmd/replay`: deterministic routing comparisons. `cmd/stress`: concurrent allocator and host-update stress.

The two-level index uses one summary bit per 64 eligibility bits; the original candidate order is preserved. The full ledger and both index levels are independently recomputed during correctness checks. Reservation retries and release use the same job identity and token. Completed decisions remain replayable until an explicit, externally finalized ID watermark retires them. Without advancing that watermark, memory still grows with distinct jobs.

## Run

Go 1.23+, standard library only.

```sh
go test -race ./...
go vet ./...
go run ./cmd/replay -hosts 10000 -jobs 1000000 -seed 42 -drop-every 101 -policies fixed-ttl,adaptive-backoff,observed-gated,feedback,circuit,availability
go run ./cmd/stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000
go test -run '^$' -bench 'Benchmark(SparsePlacement|PlacementDensity)$' -benchtime=100000x -count=3 ./placement
sh scripts/reproduce-v2.sh
sh scripts/reproduce-v3.sh
```

## Limitations

The replay assumes unlimited backup capacity and fixed boot times. It does not model actual CI execution, cache transfers, provider quotas, queue fairness, tenant isolation, NUMA, or real cloud bills. The separate cache replay models bounded synthetic cache presence, not actual cache contents or transfer timings. The routing variants and compact feed are experimental; a read-only Nomad event bridge exists, but no live cluster placement integration, RPC deployment, or distributed durability is implemented. The single-node journal supports group commit and synchronous compaction; it is not replicated. Compaction blocks admission, needs temporary disk space and rejects images above the frame size limit. No network authentication, tenant isolation, encryption at rest or external VM fencing is implemented. Journals require an operator-controlled directory and private files; do not mix old and new writer versions. The in-memory admission authority retains decisions until explicitly retired. Its checkpoints and optional journal recover pending and overflow decisions; neither implements distributed failover. The retirement watermark is only safe when a trusted external coordinator has durably finalized the entire ID prefix, including overflow and gaps. The gate fences routing decisions, not the underlying external allocation side effects. Host observations are not an independent authority. Real traces and integration contracts are necessary to establish company-specific benefits. See [research notes](docs/research.md).

### Placement-class indexing

Capacity updates now visit only shapes in the host's immutable compatibility class. Queue draining intersects the pending-shape mask with the exact eligible-shape mask. This avoids scanning unrelated or currently blocked shapes while preserving eligibility and reservation semantics.

Local reserve/release microbenchmarks (4,096 modeled hosts, 64 shapes, 16 candidate samples, 30,000 operations, median of three runs):

| Classes | Previous ns/op | Indexed ns/op |
| ---: | ---: | ---: |
| 1 | 2303 | 2453 |
| 4 | 1498 | 987.7 |
| 16 | 1468 | 609.6 |
| 64 | 1558 | 531.4 |

The improvement is strongest when the fleet has many compatibility classes; the single-class case regressed by 6.5%. Raw results are in `results/class-index/`. This is allocator performance, not a measured CI build speedup. The million-submission authority stress run achieved 394,508 logical jobs/s, with zero invariant violations and 100,000 stale updates rejected; throughput was essentially unchanged from the preceding run. No production scheduler integration is claimed.

### Admission recovery and lock overhead

The admission authority owns its allocator exclusively; it now uses the allocator's internal operations under the authority mutex rather than taking a redundant second mutex. Full-prefix retirement discards empty maps without a second traversal. A checksummed admission checkpoint restores live reservations, queued jobs in insertion order, overflow decisions, logical time and the finalized-ID fence. It is a point-in-time image, not a WAL: the caller must reconcile later external operations before accepting traffic.

See [paired performance results](docs/owner-lock-results.md) and the [raw runs](results/owner-lock/).

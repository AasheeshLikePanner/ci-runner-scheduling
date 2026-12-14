# Initial results (historical revision)

A capacity-aware routing experiment for CI compute fleets. It asks whether a runner should try the primary fleet again when capacity returns, rather than blindly waiting for a negative-cache TTL to expire.

The motivation is WarpBuild's [published scheduling design](https://www.warpbuild.com/blog/scheduling-ci-jobs): when primary placement fails, the router directs jobs of that size or larger to backup infrastructure for 30 seconds. That is a sensible way to avoid repeated failed placement requests. But a fixed TTL can outlive the capacity shortage that caused it. This prototype evaluates the trade-off using a versioned capacity feed and short, shape-specific negative caching.

This is an independent feasibility prototype, not an integration with WarpBuild, Jog or Avrea. The results below come from synthetic workload replay and actual local Go engine calls. No customer traces, company credentials, live CI infrastructure, or production cost data were used.

## Results

10,000 heterogeneous modeled hosts, 1 million CI arrivals, seed 42. The event feed has 0–250 ms deterministic jitter, delayed duplicates, and approximately 1% dropped observations. The same host fleet, runner sizes, execution durations and arrival trace are used for all policies.

| Policy | Overflow jobs | Failed primary attempts | Mean modeled start | p99 modeled start |
|---|---:|---:|---:|---:|
| Fixed 30s TTL | 185,554 | 68 | 2,299 ms | 8,000 ms |
| Adaptive exponential backoff | 140,773 | 9,189 | 1,990 ms | 8,000 ms |
| Adaptive backoff, capped at 1s | 142,632 | 10,440 | 2,004 ms | 8,500 ms |
| Always probe | 134,508 | 134,508 | 2,009 ms | 8,500 ms |
| Exact indexed oracle | 134,508 | 0 | 1,942 ms | 8,000 ms |
| Exact index + shape preservation | 136,527 | 0 | 1,956 ms | 8,000 ms |
| Delayed observer alone | 134,515 | 134,324 | 2,009 ms | 8,500 ms |
| **Delayed observer + gated recovery** | **131,402** | **34,639** | **1,937 ms** | **8,500 ms** |

Gated recovery reduces overflow by 29.2% versus fixed TTL and failed probes by 74.2% versus always probing. Modeled backup CPU-seconds decrease 13.7% against fixed TTL; that is not a measured dollar saving. Against adaptive backoff, overflow falls by 6.7%, at the cost of substantially more failed attempts. The p99 startup target is not met. The simpler adaptive baseline is a serious competitor.

A second million-job seed gives 27.9% lower overflow and 74.6% fewer failed attempts against the respective baselines. All raw JSONL files, including unfavorable results and quiet/steady/saturated/microburst workloads, are in [`results/`](../results/).

### Actual local stress test

24 concurrent client goroutines, one million logical job IDs, 10,000 modeled hosts, 100,000 host updates and 100,000 intentionally stale updates. Each successful client operation includes reserve, retry, release and duplicate release. See `results/stress-10k-1m.json`.

- 646,131 logical jobs/s on the local Linux environment (4 CPU cgroup quota, AMD EPYC 9V74).
- 999,927 successful logical jobs; 73 correctly returned no capacity during fleet churn.
- Reserve p50 491 ns, p95 1,512 ns, p99 85,075 ns (including lock contention).
- Zero ledger invariant violations; all stale host updates rejected.

This is in-process allocator throughput, not a distributed scheduler, RPC, VM provisioning or customer build throughput measurement. The Go microbenchmarks also retain completion tombstones, so memory grows with distinct job IDs.

## Design

```
 authoritative allocator / host snapshots
             |
      versioned free capacity
             v
     asynchronous observer  <--- delayed / duplicate / missing events
             |
       shape-specific hint
             v
     gated negative cache  ----> backup pool when blocked
             |
       authoritative check ----> primary pool if feasible
```

`placement.Engine` indexes feasible hosts using a bitmap per configured runner shape and placement class. It updates resource accounting, eligibility bits and reservation records under a mutex. Feasible-host selection scans set bits, scores a bounded number of candidates, and uses normalized CPU/RAM residuals. `Observer` consumes absolute host views and ignores older revisions. It is never authoritative: a positive hint still requires allocation validation.

After a failed probe, the experimental routing policy uses short, exponential backoff (250 ms to 1 s by default). A newly eligible host can reopen the shape after a 25 ms quiet period. Periodic probes cover missed events. All routing policies except the explicitly labeled shape-preservation variant use the same placement scoring and candidate limit. The exact index is an ideal local oracle, not an asynchronous deployment baseline.

The checkpoint records live and completed reservations, tokens, host and capacity revisions, and selection cursors. It writes a checksum-protected snapshot via temp-file sync, atomic rename and directory sync. Restoration rebuilds and validates the index. This does **not** provide a durable WAL or exactly-once guarantees across crashes after the checkpoint; restoring a stale snapshot requires reconciliation with the authoritative allocation ledger.

## Run

Requires Go 1.23 or newer. Standard library only.

```sh
go test -race ./...
go vet ./...
go run ./cmd/replay -hosts 10000 -jobs 1000000 -scenario burst -seed 42 -drop-every 101
go run ./cmd/stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000
go test -run '^$' -bench 'Benchmark(Concurrent)?Placement$' -benchtime=200000x -count=3 ./placement
```

`sh scripts/reproduce.sh` reruns the result matrix locally. See [research notes and limitations](research.md) for the model, company-specific fit and proposed integration contract.

## What is not solved yet

The runner shape index only models CPU, RAM, exact compatibility groups and health. Production integration must include scheduler-specific constraints, whole-core topology, disk/network limits, max allocations, per-tenant quotas and authoritative Nomad placement outcomes. The simulator assumes an unlimited backup fleet and fixed primary/backup boot times; it does not model actual cache restore, real VM execution, queue fairness, network partitions or provider billing. The gated policy is in the replay harness, not a production routing service. No live Nomad adapter or distributed replication is implemented. Observer stream epoch fencing and full resynchronization are still required for deployment. Completed-job IDs are retained for the prototype lifetime; production requires bounded durable idempotency retention.

The next experiment is to replay real, anonymized capacity/placement traces (or a local Nomad fleet with allocation event streaming) and compare the gated observer against tuned backoff at equal failed-request budgets. Do not claim a shared production improvement until the companies' integration contracts and workloads are known.

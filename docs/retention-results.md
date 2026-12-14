# Bounded idempotency retention

## Problem and scope

Every unique admission previously retained a stable decision and, for primary allocations, an allocator record. That is necessary for idempotent retries but causes memory growth with lifetime traffic. A time-based eviction alone is unsafe: a sufficiently delayed retry can allocate a second runner after the original record disappears.

The new API, `RetireThrough(through)`, accepts a monotonically increasing finalized-ID prefix. The caller owns the ID namespace and must know that the entire prefix is durably finalized, including unused IDs and external overflow execution. This is an explicit integration contract, not an assumption about any CI provider's internal IDs. The engine rejects retired submissions with `ErrRetired`; `Lookup` returns not found after retirement, and `Retention().Through` exposes the fence. Primary allocations still require the original reservation token. Active or waiting work blocks retirement atomically; stale watermark proposals are rejected. Cumulative counters remain valid after compaction. Maps rebuild when at least half of their records are removed to release historical capacity. The standalone allocator checkpoint format 2 stores the watermark and retired count and accepts old format 1 images. The admission authority itself does not have durable checkpointing or a WAL. Its external caller must recover the retirement fence and decision state before accepting live traffic.

## Method

Go 1.23.2, Linux amd64, AMD EPYC 9V74, 4-CPU cgroup quota, `GOMAXPROCS=4`. Each run starts a new process, constructs 10,000 hosts and three CPU/RAM shapes, then executes 1,000,000 unique logical admissions in batches of 50,000, with 24 clients. Each submission is retried once; each successful primary allocation is released. Identical workload and batch barriers in both arms, no host churn or overflow in these runs. Retirement is invoked only after the entire batch is finalized. Timings include batch barriers and compaction; the final heap is read after forced GC with the authority held live. Initial heap is about 0.77 MiB. Final heap is not peak RSS or peak live heap. The peak retained-decision count is sampled at the batch barrier. Tests and invariants are separate from the throughput timer. These are in-process logical submissions, not actual CI executions or a distributed storage benchmark.

| Metric (median of 3 runs) | Retain everything | Retire 50k batches |
|---|---:|---:|
| Logical jobs/sec | 441,984 | 912,163 |
| Post-GC live heap bytes | 248,420,928 | 858,232 |
| Peak retained decisions | 1,000,000 | 50,000 |
| Final retained decisions | 1,000,000 | 0 |
| Total retirement time | n/a | 78.18 ms |
| Max retirement time | n/a | 6.709 ms |

The median throughput ratio is 2.06x, final live heap is 99.65% lower. The faster run benefits from lower memory and GC pressure; this does not establish the same gain in a workload with permanently unresolved jobs. See [raw three-run results](../results/retention/heap.jsonl).

One additional five-million-job run: 975,118 jobs/s; 50,000 peak retained decisions, 891,992 bytes final live heap, 100 sampled late retries rejected, zero ledger violations, maximum retirement 17.227 ms. A batch-size sweep (10k, 200k) shows the trade-off between compaction duration, record high-water mark and throughput. See [long run](../results/retention/long.jsonl) and [batch-size sweep](../results/retention/batch-size.jsonl).

## Correctness checks and limits

Race tests exercise competing submissions and retirement, late retries, stale retirement, gaps in the ID space, active and waiting blockers, checkpoint restore and legacy checkpoint compatibility. The stress command reconciles the full ledger and checks a delayed retry after every retirement. In these batch-barrier tests no foreground request overlaps retirement. Retirement scans the retained maps under locks, so its pause can grow with retained state. It is not a wait-free reclamation algorithm; online contention, checkpoint I/O, per-tenant watermarks and durable external finalization are not covered. A caller that cannot establish a safe finalized prefix must retain the original decisions. Never retire based on age alone.

## Reproduce

```sh
GOMAXPROCS=4 go build -o /tmp/retention-stress ./cmd/retention-stress
for i in 1 2 3; do
  GOMAXPROCS=4 /tmp/retention-stress -retire=false
  GOMAXPROCS=4 /tmp/retention-stress -retire=true
done
GOMAXPROCS=4 /tmp/retention-stress -jobs 5000000 -retire=true
for n in 10000 200000; do
  GOMAXPROCS=4 /tmp/retention-stress -batch "$n" -retire=true
done
go test -race ./...
go vet ./...
```

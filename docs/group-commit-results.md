# Durable group commit and compaction

## Why this matters

A CI control plane that acknowledges a reservation before persistence can lose it after a crash, causing an ambiguous retry or a duplicate external allocation. The previous implementation persisted every command individually. This revision amortizes sync latency without weakening the local acknowledgement contract. It does not make external VM starts exactly once; an execution controller still needs a durable idempotency key and provider-side reconciliation.

## Implementation

A single draining worker takes at most 128 commands per batch from a queue of at most 4,096 pending commands. Commands are framed individually, written in FIFO order and synced before application/acknowledgement. There is no artificial batching timer. On uncertain writes or syncs the journal is poisoned; queued and future commands cannot be acknowledged until recovery. A crash may recover complete unacknowledged frames. Command errors with state effects must also replay. Graceful close drains accepted work, rejecting new commands.

Compaction stores the full admission image as a format-2 first frame, preserving logical time, placement cursor, tokens, ledger, queued ordering, deadlines, host versions and retired-ID fences. It locks the replacement inode before rename, syncs it, renames, then syncs the directory before releasing the old inode. A racing opener verifies the named inode after locking. Symlinks, hard-link aliases and group/other-readable logs are rejected. A trusted directory and cooperating writers are required. The snapshot is bounded by the existing 256 MiB frame limit. Retire finalized IDs to bound retained state; a snapshot alone cannot shrink an unbounded live ledger. A crash before directory sync may recover either equivalent generation; do not mix writer versions. Compaction is synchronous and may pause requests. A stale temporary file can remain after an abrupt process death; it contains private state and must be cleaned by the operator when no writer is using it. No encryption, MAC, authorization, cross-tenant security boundary or remote replication is claimed.

## Measurements

Linux/amd64, Go 1.23.2, GOMAXPROCS=4, local overlay filesystem, AMD EPYC 9V74 host. Baseline is local commit `530e144`, with the same benchmark copied into its source tree. Sequential benchmark suites, three runs each; medians (not confidence intervals). Each pair is one successful primary submit and release. The single modeled host has enough capacity for all workers. The `ns/op` is aggregate time per completed pair, not request p99.

| Workers | Before ns/pair | After ns/pair | Ratio |
|---:|---:|---:|---:|
| 1 | 450062 | 496864 | 0.91x |
| 8 | 587290 | 155013 | 3.79x |
| 24 | 514417 | 56426 | 9.12x |
| 64 | 534462 | 29596 | 18.06x |

Raw: [before](../results/group-commit/before.txt), [after](../results/group-commit/after.txt). The baseline and current measurements share a filesystem but are not interleaved; disk-sync costs vary on shared machines. No single-client improvement is claimed. The earlier baseline audit used a different workload/host timing and is not a valid speedup denominator.

The separate stress executable exercises unique admission IDs, duplicate retry equality, releases, trusted finalized-prefix retirement, compaction, reopening and full ledger checks. It uses a batch barrier every 10,000 jobs; p99 submit does not include the compaction barrier, but wall throughput does. No VMs, Nomad, external RPC, tenant quotas, bursty placement saturation or physical host failures are involved.

| Jobs | Throughput | p99 submit | Peak pre-compaction bytes | Last compacted bytes | Max retire/compact barrier | Reopen |
|---:|---:|---:|---:|---:|---:|---:|
| 100,000 | 23,262/s | 3.05 ms | 8,719,863 | 989,616 | 20.10 ms | 19.21 ms |
| 1,000,000 | 27,876/s | 2.43 ms | 8,769,872 | 999,624 | 16.62 ms | 16.04 ms |

All admissions primary, zero observed accounting violations, 11/101 sampled retired-ID retries rejected. Peak size is measured at batch boundaries (not peak filesystem usage including temporary replacement); throughput includes retry, release, retirement and compaction. Full logs: [100k](../results/group-commit/stress-100k.jsonl), [1m](../results/group-commit/stress-1m.jsonl).

## Failure tests

- A writer killed after compaction and a synced suffix recovers the pending queue, active token, overflow record and retired fence.
- A writer killed with 64 concurrent clients in flight recovers all 128 observed acknowledgements and tokens; run five times.
- Concurrent compaction and submit/release preserve all 512 records through reopen/retirement. Detached inode, second writer, alias, insecure permissions and corrupt/torn frames are rejected or handled as specified.
- Race detector and vet cover the repository. These tests are not proof of absence of all bugs, storage-controller power-loss behavior or distributed failover.

## Company fit and outstanding gaps

WarpBuild's documented blocked-evaluation path sets a size-dependent 30s exclusion window. The routing experiment is a proposal to reduce unnecessary overflow, not an observed production problem. Nomad remains authoritative: a node or allocation event is only an invalidation hint, never proof that an eligible CPU set exists. Its [event stream](https://developer.hashicorp.com/nomad/api-docs/events) can resume at the next available index if history was evicted; integration must reconcile an authoritative snapshot after gaps/restarts and avoid exposing payloads or credentials. Jog's [runner/cache documentation](https://usejog.com/docs/runners/) describes sized runners and host/peer/object-storage caches; cache-aware placement is not yet implemented. Avrea's [September 21 changelog](https://docs.avrea.com/changelog/) reports placement and contiguous-capacity blockers, with diagnostics already shipped. Shared unresolved private scheduler behavior is unverified. These durability changes are generic control-plane engineering, not evidence that any target uses or needs this journal.

A live Nomad binary is not installed in the local test sandbox, and the official release host could not be resolved. No live Nomad integration is claimed. Highest-value next experiment is an authoritative event adapter/real runner trace with privacy-preserving telemetry, followed by cache-locality placement against strong baselines. The original 20% modeled p99 improvement target remains unmet.

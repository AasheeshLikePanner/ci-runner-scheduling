# Correctness and durability audit

## Scope and design

The prior in-memory path does not provide durable acknowledgements. `placement.Journal` is an optional single-writer command log for Linux/macOS, not a replicated allocator. It stores initial configuration and ordered submit, release, host, advance and retirement commands. Each frame has a length and its complement plus a SHA-256 payload checksum. Each mutation is logged and fsynced before application; a write or sync error poisons the writer until recovery. A complete but unacknowledged command can survive and replay; clients must retry with the same identity. Recovery replays even semantic errors because some commands advance time before returning errors. It checks invariants before accepting traffic. The exclusive advisory lock assumes callers do not unlink or replace the active inode.

The checkpoint invariant checker now rejects a decision whose job shape disagrees with its reservation and verifies queued records belong to the identity map. Existing checkpoint snapshots are supported.

## Tests

- Fresh `go test -race -count=1 -timeout 30s ./...` and `go vet ./...` passed.
- A subprocess creates the journal, acknowledges commands, then is killed by the parent without calling Close. The parent recovers live and overflow decisions, queued deadlines, versioned host updates and the retirement fence, and continues admission.
- A second writer is rejected; incomplete header and payload tails are truncated; a complete checksum-corrupt frame is rejected. An already-persisted but unacknowledged command is replayed. Simulated write failure poisons the writer. A semantic error that also expires a queued job is replayed with its state effect intact.
- The corruption test rewrites a checkpoint with a valid checksum but mismatched decision shape; recovery rejects it.

These are process-crash and file-fault tests, not actual power-cut, storage-controller, multi-node or provider-side fault tests. Historical primary decisions remain stable across retries and are not fresh provisioning instructions.

## Measurements

Go 1.23.2, Linux amd64, AMD EPYC 9V74, GOMAXPROCS=4, shared local environment. Raw output in `results/audit/`.

| Workload | Measured result |
| --- | ---: |
| Journal: 1,000 submit/release pairs per run, one client, 2 fsyncs per pair, median of 3 | 689,325 ns/pair (~1,451 pairs/s) |
| In-memory retention: 5M jobs, 24 clients, retry and release, finalized batch barrier every 50k | 982,459 logical jobs/s |
| In-memory admission: 1M jobs, 24 clients, 100k host updates, 100k deliberately stale updates | 327,243 logical jobs/s |
| In-memory admission p99 Submit latency (host-update workload) | 463,112 ns |

The two in-memory stress runs reported zero invariant violations; all 100 sampled retired retries and all 100,000 stale host updates were rejected in their respective workloads. The 5M run retained 874,880 live heap bytes after GC. This is a batch-barrier workload with all primary admissions; it is not a production capacity or queue-latency trace. Earlier >1M/s results are valid individual runs, not a guaranteed throughput floor. The synchronous journal benchmark is not comparable to the in-memory concurrent jobs/s measurement. No real VMs, network hops or provider integration were measured.

Reproduce:

```sh
go test -race -count=1 -timeout 30s ./...
go vet ./...
GOMAXPROCS=4 go test -run '^$' -bench '^BenchmarkJournalAdmission$' -benchtime=1000x -count=3 ./placement
GOMAXPROCS=4 go run ./cmd/retention-stress -jobs 5000000 -retire=true
GOMAXPROCS=4 go run ./cmd/admission-stress -hosts 10000 -jobs 1000000 -workers 24 -updates 100000
```

## Remaining limits

No group commit, log compaction, cross-version journal migration, multi-node fencing, RPC or live Nomad integration. The journal grows with every command, including retries and invalid inputs, and is intended for bounded log lifetimes. The caller owns the durable finalized-ID watermark, monotonic logical clock, and downstream VM launch/release idempotency. Do not claim exactly-once external execution or production availability from the allocator's local invariants. Company-specific scheduling benefits remain hypotheses pending real traces and an integration contract.

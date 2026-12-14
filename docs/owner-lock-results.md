# Owner lock and admission checkpoints

The admission authority exclusively owns its allocator. Reuse the authority lock for reserve, release and host updates; standalone Engine calls still acquire their own lock. When retiring every retained entry, replace the maps directly after validating the prefix instead of traversing twice. No placement or admission policy changes.

Three alternating baseline/new process pairs, Go 1.23.2, Linux amd64, GOMAXPROCS=4, 24 workers, 10,000 hosts, one million unique logical jobs, one retry and release per job, retirement every 50k. Same workload as retention-stress. Raw rows alternate baseline then modified.

| Metric | Baseline median | Modified median |
|---|---:|---:|
| Logical jobs/s | 959574 | 1001866 |
| Total retirement ms | 78.626 | 61.154 |
| Max retirement ms per run (median) | 6.417 | 5.077 |

One five-million-job modified run: 1,074,076 logical jobs/s, 5.542 ms maximum retirement, 879,624 bytes final live heap, zero invariant violations and 100 late retries rejected. The paired runs overlap; the gain is modest and machine noise matters. This does not measure real CI starts or network/disk overhead. Global admission locking and partial-prefix scanning remain.

Admission.Checkpoint and RestoreAdmission persist decisions, queue insertion order, deadlines, logical time, reservation tokens and retirement fences, using the same fsync/rename/checksum mechanism as Engine snapshots. Recovery test compares subsequent release/expiration decisions to an uninterrupted authority, rejects a valid-checksum inconsistent queue, and checks retired IDs. Race tests and vet pass. Snapshot I/O is outside the admission mutex; capture still copies retained records under lock. This is not durable per-operation acknowledgement, a WAL, or distributed recovery. External provisioning must be reconciled before resume; the caller must use the same logical clock domain.

Reproduce by building the parent and new revision separately with `GOMAXPROCS=4 go build -o /tmp/retention ./cmd/retention-stress`, then running `GOMAXPROCS=4 /tmp/retention -retire=true` three times per revision in alternating order. Long run adds `-jobs 5000000`. Run `go test -race ./...` and `go vet ./...`.

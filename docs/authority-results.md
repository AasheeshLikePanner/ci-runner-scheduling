# Authority-side admission results

The earlier remote router relies on availability hints that can be stale when a burst reaches the allocator. Instead of tuning the negative cache again, the authority now makes one atomic eligibility-and-reservation decision for each job. The caller either receives a primary reservation, an explicit overflow decision, or a bounded waiting decision. No external placement attempt is made for a locally ineligible shape. This is an in-process prototype: it requires control over the actual allocation authority to be applicable in production.

## Replay

All policies share a deterministic synthetic workload, fleet, runner shape distribution and baseline startup assumptions (primary 1s, backup 8s, failed placement penalty 500ms). Authority response delay is charged conservatively to both routes and extends primary occupancy; it is an additional assumed delay, not a measured RPC. Backup capacity is unlimited. Queue deadlines expire before capacity changes at the same timestamp. No cache transfers, real CI builds or provider billing are simulated.

10,000 hosts, one million jobs, seed 42, 50ms additional authority response delay:

| Policy | Overflow | Failed placement attempts | Modeled p99 |
|---|---:|---:|---:|
| Adaptive backoff | 140,773 | 9,189 | 8.000s |
| Transition router | 140,052 | 28,949 | 8.500s |
| Pressure-limited router | 156,375 | 6,382 | 8.000s |
| Authority immediate | 134,664 | 0 | 8.050s |
| Authority 250ms wait | 131,533 | 0 | 8.300s |

Immediate admission reduces overflow 4.34% versus standard backoff, and modeled backup CPU-seconds 1.29%. The 250ms wait policy reduces overflow 6.56% and backup CPU-seconds 1.73%, but raises p99 by 300ms. Neither is a universal improvement. Immediate admission is the recommended latency-sensitive experimental configuration; enable waiting only with a measured deadline budget.

Zero failed placement attempts is **not** zero negative work. Every one of the million jobs makes a request to the authority; immediate admission rejects 134,664 as ineligible locally. The wait policy initially rejects or defers 351,105 jobs and performs 6,522,372 shape checks including queue scans; peak queue depth is 229. Standard backoff issues 868,416 primary placement attempts. Different operations have different costs; no equivalent RPC or CPU-budget advantage is claimed. The authority requires authoritative and complete capacity state; it cannot be implemented safely as an uncoordinated mirror of Nomad.

## Held-out seeds (zero additional response delay)

| Seed | Backoff overflow | Immediate overflow | Wait overflow |
|---|---:|---:|---:|
| 42 | 140,773 | 134,508 | 131,899 |
| 71 | 137,418 | 132,211 | 129,561 |
| 123 | 140,270 | 132,124 | 129,107 |
| 999 | 139,044 | 133,279 | 129,618 |

All immediate runs have 8s modeled p99, all wait runs 8.25s. Immediate results match the existing exact-index policy when delay is zero (tested), rather than constituting a new placement algorithm. The contribution is the atomic admission API, explicit overflow decisions, idempotent lookup and bounded event-driven waiting. On a 100k-job sustained-saturation trace at 50ms delay, immediate overflow increases from 10,078 to 10,338; the wait policy reduces it to 10,006. On quiet and steady traces, the extra authority hop raises modeled startup by 50ms without any overflow benefit. See all [raw results](../results/revision-4/).

## Reliability contract

- Authority exclusively owns allocation state. It serializes submission, capacity updates, expiry and release.
- Duplicate job IDs return the original decision; conflicting shapes are rejected. A lost response can be reconciled by Lookup. An original primary decision is retained after release; this is not permission to provision a second time.
- The queue is globally bounded, per-shape FIFO, with a deadline heap. The oldest eligible shape head wins on release or accepted host update. Ineligible shapes cannot block eligible shapes. This is not tenant fairness.
- The event loop must deliver expiry via Advance/NextDeadline even when idle, use a common monotonic clock, and consume all returned decisions even on errors. External provisioning, reconciliation, durable decision logging, and fencing across restarts remain integration work. Completed identities are unbounded in this prototype.
- The race suite includes a 12,000-submission concurrent queue-bound test, stale host events, lost-response lookup, duplicate release and deadline recovery. `cmd/admission-stress` exercises one million logical submissions with 24 goroutines, retry and release calls, 100,000 host updates and 100,000 stale updates. See `stress.json` for measured local throughput and latency; this is not a distributed or VM throughput result.

## Commercial applicability

WarpBuild's published 30s fallback policy motivated this investigation. Jog and Avrea have related capacity and placement constraints, but the exact shared unresolved gap, authority integration contract, and benefits against private implementations are not verified. A live scheduler adapter, production traces and a deployment-level evaluation are prerequisites for a company-specific performance claim. The original p99 improvement target was not met. This completes the bounded local feasibility study, not a production scheduler rollout.

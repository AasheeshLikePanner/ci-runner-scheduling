# Research and experiment design

## Prior art and why this is not a new general-purpose scheduler

- [Tetris, Grandl et al., SIGCOMM 2014](https://people.csail.mit.edu/alizadeh/papers/tetris.pdf): multidimensional packing, fragmentation and online workloads. CPU-only feasibility can mislead. This prototype models CPU and memory jointly, but its optional shape-loss heuristic is not Tetris and is not presented as novel. The heuristic did not consistently improve total overflow; retain its results separately.
- [Sparrow, Ousterhout et al., SOSP 2013](https://people.csail.mit.edu/matei/papers/2013/sosp_sparrow.pdf): candidate sampling, late binding and concurrent decisions. This prototype uses bounded scoring of eligible hosts; its rotating candidate selection is not Sparrow's randomized batch scheduling.
- [Omega, Schwarzkopf et al., EuroSys 2013](https://research.google/pubs/omega-flexible-scalable-schedulers-for-large-compute-clusters/): shared state and optimistic concurrency as a path to scalable scheduling. This prototype does not claim to implement Omega's distributed OCC. The local authority uses a mutex and the observer is a hint.
- [Nomad scheduling](https://developer.hashicorp.com/nomad/docs/concepts/scheduling/how-scheduling-works), [Nomad schedulers](https://developer.hashicorp.com/nomad/docs/concepts/scheduling/schedulers): evaluations and best-fit placement already exist. The intended experiment is a routing layer above the allocator, not an alternative Nomad implementation.
- [Kubernetes resource bin packing](https://kubernetes.io/docs/concepts/scheduling-eviction/resource-bin-packing/): existing resource utilization scoring baselines. Normalized residual capacity is a conventional heuristic, not the core innovation claim.

## Synthetic replay model

The trace uses seeded exponential interarrival times, heterogeneous hosts (32/48/64 CPUs and 64–192 GiB RAM), two exact compatibility classes and eight runner shapes per class. Runtime is a truncated log-normal distribution with 120 s median before truncation. Offered load changes by scenario: quiet, steady, saturated, 120-second bursts in a 600-second cycle, and short 10-second bursts in a 45-second cycle. The model starts with an empty fleet and includes drain at the end; utilization is computed over the entire modeled horizon, not just the saturated phase. Every policy sees the same arrivals and durations. No real company workload trace is used.

The model uses CPU/RAM reservation at arrival for primary jobs, releases at completion, and instantaneous overflow decisions. Backup capacity is assumed unlimited. Default assumed boot times are 1s primary, 8s backup and a 500ms failed-probe penalty. These timings are parameters, not observations from any company. The engine does not wait in a primary queue; it does not model cache data transfer, provider quotas or different execution speeds. Quantiles are modeled outcomes, not real latency measurements. The backup CPU-seconds metric is a resource proxy, not a cloud bill.

The fixed TTL policy is a simplified interpretation of the public CPU-size fallback rule, scoped to compatibility class; it is not any provider's implementation. All policies share the same primary allocator with identical candidate count (16 by default). The delayed observer sees stamped free-capacity snapshots after deterministic 0–250ms jitter; duplicate events arrive later, and the experiments drop every 101st event (one sensitivity run drops every 20th with up to 2s delay). The exact index policy is an idealized comparator. The adaptive-backoff and adaptive-fast policies provide stronger non-event baselines. A real deployment must include finite control-plane rate limits and a cost model for event ingestion; this experiment does not price those costs.

## Correctness and performance

Reservations are linearizable locally. Retries on the same live job ID and shape return the same token. A completed job ID cannot reserve again. Release verifies the full token and is idempotent; a stale or forged reservation is rejected. Host health updates are absolute and monotonic, and draining retains live allocations. Checkpoint restoration validates the checksum and ledger. The test suite includes simultaneous duplicate submissions, concurrent reservations, randomized host churn, stale views, checkpoint recovery and an independent recomputation of all index bits and ledger totals. The Go race detector was run; it is evidence from that run, not a proof of absence of races.

The 24-worker stress program makes real concurrent Go calls. It uses modeled host objects and deliberately races host updates with reserve/release operations. It does not start containers or virtual machines. Its throughput counts attempted logical jobs, including correctly rejected jobs. Latency percentiles include successful and no-capacity Reserve calls. The wall-clock benchmark environment is a shared Linux sandbox with a four-core quota, so timings vary.

## Stop/go criteria

The initial targets were 30% lower overflow, 20% lower p99 start time and zero placement violations. The million-job runs show promising overflow and failed-probe reductions against separate baselines, but do not meet the p99 goal. Gated recovery sometimes uses more failed probes than tuned adaptive backoff. No universal win is established. Further work should be constrained to validating the routing trade-off with real allocator events at a fixed probe budget; not building a speculative full scheduler or claiming provider-specific applicability without evidence.

## Industry prior art and source attribution

- [Published primary/backup routing architecture](https://www.warpbuild.com/blog/scheduling-ci-jobs): a size-dependent 30-second exclusion window after a failed placement. The fixed-cooldown model is a simplified comparator, not the published system's code.
- [Published runner cache architecture](https://usejog.com/docs/runners/): host-local disk, same-datacenter peers and durable object storage. The [December 12, 2026 terms](https://usejog.com/legal/) mention future cache priority for certain prepaid plans; that does not establish a host placement roadmap.
- [Published capacity diagnostics](https://docs.avrea.com/changelog/): fragmented capacity and placement restrictions can prevent admission despite aggregate resources being available.

These public sources establish relevant problem families, not unresolved defects or verified production integrations. No private scheduler implementation or customer trace was used.

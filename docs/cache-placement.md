# Cache-aware placement: capacity is authoritative

The shared research question is whether a CI fleet can use otherwise advisory cache locality without sacrificing its ability to place heterogeneous jobs. This is not a claim that any of the target companies currently uses cache-blind binpacking.

## Design

`Engine.ReservePreferred` checks a bounded list of up to 64 host hints against the same exact eligibility bitmap used for ordinary placement. The baseline is the normal eight-candidate binpack heuristic. A warm candidate must have a score within the configured slack of the baseline; with larger-shape preservation enabled it cannot eliminate more currently feasible larger CPU shapes than the baseline. This is a local heuristic, not a global optimality or fragmentation guarantee (in particular, RAM-only shape preservation is not guaranteed). Reservation happens under the same mutex. Old, offline, incompatible and insufficient-capacity hosts cannot receive a reservation through this path. Cache hints are advisory, not job identity; a valid retry receives the original reservation. The API consumes host IDs only and assumes the caller has already enforced tenant/cache namespace authorization. It does not implement cache access, cross-tenant isolation, or a network service. The durable admission journal and waiting queue still use the ordinary policy; this experiment is at the allocator layer.

## Reproduction

The replay uses 10,000 hosts, two placement classes, mixed CPU/RAM shapes and a common deterministic arrival and duration trace for every policy. Time is modeled in 100 ms ticks. Dynamic caches start empty; completion installs an artifact representing that repository. Each host retains the last 16 distinct completed repositories; the reverse hint list remembers up to 16 recent hosts per repository and class, filtering evicted entries before use. A hit is counted against the actual simulated host cache, even when that host was omitted from the hint list. The simulation treats all artifacts as equal-sized and jobs as successful; cache presence does not change runtime. Backup capacity is not simulated. No private traces, cache contents or credentials are used.

```sh
sh scripts/reproduce-cache.sh
```

Completed dynamic runs (one million arrivals each): warm primary count / total overflow count. The policies use the same placement heuristic with no hint, zero slack (strict), 256 slack (bounded), 1024 slack (loose), or pressure-dependent slack (adaptive). Slack is in normalized score units, not milliseconds.

| Seed / load | Binpack | Strict | Bounded | Loose | Adaptive |
|---|---:|---:|---:|---:|---:|
| 42 / 1 | 37,839 / 0 | 378,415 / 0 | 484,486 / 0 | 699,528 / 0 | 699,528 / 0 |
| 42 / 8 | 32,121 / 97,632 | 177,833 / 97,854 | 229,040 / 99,342 | 314,759 / 98,756 | 147,843 / 98,011 |
| 42 / 12 | 27,086 / 220,550 | 150,059 / 222,658 | 195,827 / 222,320 | 257,971 / 220,430 | 96,869 / 222,276 |
| 71 / 8 | 32,281 / 98,684 | 182,697 / 100,246 | 236,881 / 99,612 | 294,112 / 99,331 | 152,354 / 100,368 |
| 71 / 8, uniform | 1,287 / 98,180 | 99,697 / 99,041 | 142,662 / 99,110 | 235,754 / 98,268 | 79,972 / 97,928 |

The strict policy is conservative only at a single placement decision, not over an entire trace. No policy guarantees unchanged overflow; the adaptive heuristic is not consistently better than fixed slack. At seed 42 / load 8, loose placement increases warm selections by 282,638 while adding 1,124 overflow jobs and 1,671 large-job overflows. The strict policy adds 145,712 warm selections and 222 overflow jobs. Actual cost/latency value depends on cache size, network topology and provider billing. Raw results are in `results/cache-placement/`. Earlier fixed pre-populated cache runs are retained for comparison and can be reproduced without `-dynamic`.

## Why the same core matters to the three targets

| Company | Public evidence | What can be evaluated | What is unknown |
|---|---|---|---|
| [WarpBuild](https://www.warpbuild.com/blog/scheduling-ci-jobs) | Heterogeneous placement, fallback routing, Nomad | Event-driven admission, fragmentation and overflow tradeoffs | Whether independent admission is compatible with its control plane; current cache placement policy |
| [Jog](https://usejog.com/docs/runners/) | Runner cache locality; [cache priority and region plans](https://usejog.com/legal/) | Warm-host preference under capacity and deadline pressure | Internal routing logic, existing cache-aware algorithm, real transfer savings |
| [Avrea](https://docs.avrea.com/changelog/) | Capacity fragmentation as a placement diagnostic | Resource shape preservation and overflow sensitivity | Current mitigation and integration contract |

The common implementation is the engine and its routing/placement experiments. The read-only Nomad watcher is an optional adapter, not a dependency of the core. The durable journal demonstrates safe local state handling independently of any provider. None of these three companies has supplied internal traces, and no deployed optimization or hiring commitment is claimed.

# Routing policy experiments

The initial policy overflows immediately when primary capacity is suppressed by the router. The experimental transition router consumes versioned zero/nonzero eligibility events plus allocation-response feedback, applies a one-second liveness probe interval for known-negative shapes, and serializes recovery probes through a short backoff gate. Positive hints are advisory: the allocator remains authoritative. No external allocation can be safely retried after a transport timeout until its job identity is reconciled.

## Fast feedback (seed 42)

One million synthetic arrivals, 10,000 hosts, 250 ms maximum event jitter, every 101st notification dropped. Response feedback is immediate in this comparison, independent of the fixed modeled boot times. All policies use the same primary placement heuristic.

| Policy | Overflow | Failed probes | Modeled p99 |
|---|---:|---:|---:|
| Fixed 30s cooldown (revision 2) | 185,554 | 68 | 8.0s |
| Adaptive backoff (250ms initial, 30s max) | 140,773 | 9,189 | 8.0s |
| Adaptive backoff (4s initial, 30s max) | 153,915 | 971 | 8.0s |
| Adaptive backoff (8s initial, 30s max) | 158,245 | 520 | 8.0s |
| Aggressive adaptive (25ms initial, 2s max) | 129,064 | 32,530 | 8.5s |
| Transition router (1s liveness interval) | 139,361 | 807 | 8.0s |

Against standard backoff the transition router reduces failed probes by 91.2%, overflow jobs by 1.0%, and backup CPU-seconds by 1.3%. Against the similar-probe 4s baseline it reduces overflow by 9.5% and failed probes by 16.9%. The aggressive backoff variant gets more jobs onto primary at substantially higher probe pressure. None of these values is actual provider latency or cost. The fixed TTL has far fewer failed probes than the transition router; it trades that for much higher overflow.

Held-out seeds 71, 123, 999 retain the one-second configuration. They produce 0.7–2.5% fewer overflow jobs and 91–92% fewer failed probes versus standard backoff, with the same modeled p99. On 100k-job sustained saturation the transition router has more overflow jobs (10,373 vs 10,078), although backup CPU-seconds decrease. With 2s notification delay and every 20th dropped, overflow rises to 139,920 versus 137,418 for standard backoff, while probes and backup CPU-seconds decrease. These counterexamples matter.

## Response deltas

Each authority maintains a monotonic sequence and the last change sequence per shape. The router sends its complete watermark and receives the latest absolute values for changed shapes plus an atomic head. This requires no retained event history or per-client server state. Individual lossy notifications do not advance the complete watermark. Duplicate and out-of-order replies cannot roll revisions or the watermark backward. A restarted authority requires a new epoch and full snapshot. The protocol assumes a trusted authority supplies complete deltas for the requested base; no transport encoding or RPC service is implemented.

On seed 42 the delta replay produces exactly the same decisions as the full snapshot variant while returning 214,678 shape records instead of 861,446 x 16 = 13,783,136 records (98.4% fewer). This measures record count only, not bytes, network latency, total traffic, or processing cost. There are also 217,182 emitted notification records and per-response headers. The delta protocol does not eliminate the response itself. `holdout` was collected before the delta change; `verify-42` and `delta-42` verify the compact implementation. The reproduction script runs all cases against the final implementation.

## Delayed response sensitivity

A reply delay here postpones only the router's receipt of the outcome and snapshot. Authoritative reservation still occurs at arrival; the delay is contained within the assumed boot/failed-probe times. Baselines retain immediate feedback, deliberately making the candidate sensitivity comparison conservative. This is not a full RPC or scheduler queue model.

Seed 71, million-job burst:

| Policy | Feedback delay | Overflow | Failed probes | Modeled p99 |
|---|---:|---:|---:|---:|
| Standard backoff | 0ms | 137,418 | 9,274 | 8.0s |
| Transition | 0ms | 136,248 | 807 | 8.0s |
| Transition | 25ms | 134,617 | 27,863 | 8.5s |
| Transition | 50ms | 137,919 | 28,358 | 8.5s |
| Pressure limited | 25ms | 146,211 | 9,166 | 8.0s |
| Pressure limited | 50ms | 152,295 | 6,216 | 8.0s |
| Pressure limited | 250ms | 169,169 | 660 | 8.0s |

The optional pressure mode publishes separate revisions for power-of-two eligible-host count buckets (capped at 64) and uses them to bound in-flight calls per shape. A lease eventually frees a slot if its response is lost; epochs and ticket consumption reject obsolete completions. This does not reserve capacity, and overlapping shapes may compete for the same hosts. A throttled request immediately overflows in this model. Pressure mode reduces probe storms and preserves modeled p99 at the cost of extra overflow; it does not solve the trade-off. Pressure tracking is enabled lazily so the other modes avoid maintaining bucket state.

## Decision

Fast-feedback routing is a useful experimental result, not a universal improvement. The modeled p99 goal remains unmet: with an 8s fixed backup boot time and more than 1% of jobs on backup, p99 cannot be lower than 8s in the existing immediate-overflow model. To improve it, investigate actual allocation response latency, authority-side admission/routing and finite queues with explicit deadlines and a measured cost of waiting. An actual Nomad integration and representative traces are required before claiming a production benefit or an identical gap across providers. No real company scheduler was changed.

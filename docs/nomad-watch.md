# Nomad event bridge

Nomad's [event API](https://developer.hashicorp.com/nomad/api-docs/events) can resume at the next available buffered index if older history is gone. A filtered stream is not a complete Raft log. Treat every event as an invalidation, not an absolute free-capacity update. On connect, disconnect and periodic ticks, call a serialized reconciliation function. A single pending notification and minimum refresh interval bound request amplification. Reconnection deliberately starts at index 0 rather than assuming continuity.

`cmd/nomad-watch` demonstrates the bridge using read-only GETs to `/v1/nodes` and `/v1/allocations`. The inventory is **diagnostic**, not an atomic snapshot, not available CPU/RAM, and not authorization to route or reserve a job. Allocation counts are namespace scoped. No Nomad write API is called. Unexpected pagination, null responses, duplicate identities and invalid JSON are errors. The observer publishes only aggregate counts; payloads and tokens are not logged. Use a narrowly scoped read-only ACL token (node:read and namespace:read-job), provided via NOMAD_TOKEN. Non-loopback addresses require HTTPS, redirects are disabled, and the transport does not use environment proxies. Keep stdout restricted to operators with cluster visibility.

```sh
go run ./cmd/nomad-watch -address https://nomad.example.com -namespace runner
GOMAXPROCS=4 go test -race -v ./nomadwatch -count=3
GOMAXPROCS=4 go vet ./...
GOMAXPROCS=4 go test -race ./...
```

Local HTTP fixture results: three 100,000-frame runs (duplicate indexes, sensitive synthetic payload fields, malformed final frame, reconnect). Each triggered 7, 7 and 8 reconciliation callbacks respectively at a 100 ms minimum interval. The first callback is held until the server has emitted the burst, intentionally testing a slow consumer. Two stream connections per run. Callback overlap was checked. At a 5 ms minimum interval early experiments triggered 123–131 callbacks; the refresh limit is a deliberate load/latency trade-off, not an intrinsic 14,000x faster scheduler. These are real HTTP fixture tests, not a production Nomad cluster. Periodic no-event refresh, error retries, redirect refusal and invalid inventory rejection also pass. No live Nomad installation was available; no placement or savings claims follow from this bridge.

Next integration step: map a fresh authoritative capacity response to the routing gate only where the deployment has a reliable accounting contract. For independent Nomad schedulers, do not treat node eligibility or a cross-endpoint inventory as a capacity guarantee. External allocation creation requires separate durable idempotency and reconciliation.

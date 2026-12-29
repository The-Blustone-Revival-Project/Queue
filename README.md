# Blustone Queue

[Execution modes](docs/execution-modes.md)

A private Go service for durable work delivery and recurring schedules. A producer submits JSON. A worker claims one item, performs its own business transaction and acknowledges the lease. The broker never runs commands, evaluates payloads or contacts a destination supplied by a producer.

**Delivery is at least once.** Use a stable operation ID in the consumer's transaction. A worker can crash after paying a reward and before acknowledging it.

## Service queues

Use the [workflow profile](docs/workflows.md) for backups, direct notifications with per-message expiry, account exports and recipient-isolated deletions. The example below instead exercises the generic broker.

## Run a local example

From a fresh checkout with Go 1.26+ and Docker Compose, run

    go run ./tools/devcert
    docker compose up -d --build --wait
    python tools/smoke.py

On Windows, use `py` for Python 3. The smoke test creates synthetic work in the empty example queue and deliberately exercises failure paths. Never run it against a live queue. The broker listens on https://127.0.0.1:19443 and requires a client certificate. The example creates separate producer, worker, operator and monitor identities in the ignored `.local` directory. The generator refuses to overwrite this directory. Certificates last three months. The test CA private key is discarded.

Stop with `docker compose down`. The named volume survives. Keep the corresponding 32-byte data.key or the database will be unreadable. To restart the same setup, skip certificate generation.

- [HTTP contract and examples](docs/api.md)
- [Operations, security and monitoring](docs/operations.md)
- [Integration plan and recovery examples](docs/integration.md)
- [Access configuration](config/access.example.json)

## Design

One process owns a SQLite database on local persistent storage. Each claim, settlement and submission is transactional. The scheduler commits job creation and advancing the recurring cursor in the same transaction. A single connection serializes writes. Waiting HTTP requests release the database between polls. The HTTP layer consumes a broker interface, allowing a different implementation later.

For this small deployment a single database keeps scheduling, leases and deduplication consistent without operating a second broker or a separate scheduler. A managed broker or clustered system is worth reconsidering if we need failover between machines, parallel writers or sustained high throughput. This implementation has no replica or automatic failover. A VM outage also stops its timers until recovery.

The core code lives in `internal/queue`, the private API in `cmd/queue`. Run `go test ./...` and `go vet ./...`. On systems with a supported C toolchain, also run `go test -race ./...`.

No existing service switches to this queue automatically. The examples describe future integrations. The software is licensed under [GPL version 3](LICENSE).

### Optional log metrics

Set QUEUE_LOG_METRICS=1 on one API instance for a log-based dashboard.
At startup and once per minute it emits a queue summary and per-queue counts
for queues with jobs, schedules or counters. Waiting includes delayed jobs.
Done, retries, expired and failed are cumulative events since database
creation. Failed counts entries into dead letter. Missing samples are unknown.
The default is off. The authenticated /metrics endpoint works either way.

## PV support

The `pv-support-email` workflow accepts private support correspondence from PV. Its `require_expiry` contract requires an absolute `expires_at` deadline on every submission. Only Mail consumes this queue. Use the dedicated `mail` identity from `tools/devcert -workflows` for local testing. Do not grant Chat access.

## Supply distributions

The sample supply-world-4 contract allows PV to publish one world.supply.v1
job per confirmed request. Only world 4 consumes it. Copy the contract
and scope both ACLs and server_id per world. The producer sets a 300-second
TTL. The payload contains an owner binding, audience (all, player or login),
pvid (0 for group offers), fuel, free_manda, starts_at, ends_at and
claim_seconds as decimal strings, plus a short message (empty for default).
Only the world evaluates the event times. Submit the job immediately. Acknowledgement
means the world stored an offer. Players claim independently.

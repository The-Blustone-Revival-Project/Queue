# Operations

## Deployment boundary

Use one process per database and a local persistent filesystem. The Compose example publishes only loopback port 19443. Internal Compose clients use https://queue:9443. The image runs as UID/GID 65532 with a read-only root. Mount a directory containing only the broker's files using QUEUE_CONFIG_DIR. Ensure the service user can read those files and write /data. The process defaults are QUEUE_ADDR=:9443, QUEUE_DB=/data/queue.db and QUEUE_CONFIG=/config.

| File | Purpose |
|---|---|
| access.json | Explicit URI grants and completed receipt retention in hours, 1–8760. Example 720 hours. |
| ca.crt | Dedicated client issuer trust bundle. |
| server.crt and server.key | TLS server certificate chain and unencrypted PEM private key. Include DNS names workers actually use. |
| data.key | 32 random binary bytes for payload encryption. Back up separately. |

Never deploy the example credentials. Use separate client authentication certificates per service with exactly one URI SAN such as spiffe://private.example/world-7. The URI is an exact identifier. The CA must control issuance. No public ingress, wildcard scope, bearer tokens or forwarded identity headers are required. Permissions do not imply one another. Queue names start with a lowercase ASCII letter followed by up to 62 lowercase letters, numbers, underscores or hyphens. A publisher may create timers. Grant publish only to trusted producers. There are no per-tenant quotas. Limit traffic and monitor disk capacity.

Configuration is read at process start. To revoke a partner, remove the identity and restart the broker. Issue a new URI for a replacement if the old key was compromised. Reusing the same URI would authorize the old certificate too. This service has no online revocation list. Use short-lived certificates and rotate before expiry.

## Storage and recovery

SQLite runs with WAL, synchronous FULL and secure deletion. Payloads use AES-256-GCM with random nonces bound to queue and job or schedule ID. Submission fingerprints are keyed. Routing metadata, identifiers, submission keys, deadlines, lease tokens and counters are visible to database readers. Protect volumes and snapshots accordingly. Never use personal data in idempotency keys.

Completed, expired or discarded jobs release their payloads at settlement or cleanup. Terminal receipts and their deduplication records expire after retention. Counters persist. Active timers and dead letters without TTL persist until explicitly managed. Expired dead letters are removed by the scheduler. Review failures regularly, particularly erasure deliveries. Track disk usage and investigate backlogs before exhaustion.

For an offline backup, stop the broker and snapshot the entire data volume including any SQLite sidecars. Protect the matching data key separately. Restore into an isolated volume with the same key, configuration and clock discipline. Check SQLite integrity, start without live consumers, reconcile outstanding jobs and timers against authoritative ledgers, then enable workers. Old snapshots can replay completed work and restore deleted content. Test restoration before relying on it. The runtime rejects a mismatched key. There is no in-place key rotation tool.

## Monitoring

The container health command probes loopback HTTP /readyz on port 9081. Readiness requires database access and a successful scheduler pass in the last ten seconds. The private mTLS /metrics endpoint requires the metrics grant. It exposes queue_ready, queue_jobs by queue and state, and queue_events_total by queue and event. Scheduled counts represent recurring definitions. Series for empty states may be absent. Alert on scrape failure, queue_ready below one, dead letters and sustained growth of pending work.

Structured JSON logs go to stdout. Docker rotates three 5 MiB files. Application logs omit message bodies, lease tokens, raw paths and credentials. Empty polls are suppressed. QUEUE_LOKI_URL optionally mirrors operational events to a trusted private Loki push endpoint. This bounded, best-effort copy can lose lines if Loki is unavailable. Never use it as an audit ledger.

For the optional local stack set QUEUE_GRAFANA_PASSWORD to a strong secret in your environment before first start and run

    docker compose -f compose.yaml -f compose.analytics.yaml up -d --build --wait

Open http://127.0.0.1:19300 and sign in as admin. Select **Queue operations**. Prometheus uses the client identity in QUEUE_MONITOR_DIR (default .local/monitor) and retains 14 days. The monitoring user inside its container must be able to read the mounted files. Loki retains seven days. Both are private to the Compose network with no published ports. Do not attach untrusted clients to this network. For existing dashboards, scrape /metrics over mTLS and import analytics/dashboard.json using matching datasource UIDs.

Stop the optional stack with the same environment and Compose files

    docker compose -f compose.yaml -f compose.analytics.yaml down

Docker volumes persist. Secrets, development keys and databases are excluded from the image build context.

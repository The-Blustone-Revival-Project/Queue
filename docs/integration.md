# Adopting the broker

Start with a synthetic queue and a single worker. Run the smoke test, then interrupt a worker between its business transaction and acknowledgement. Verify that redelivery does not repeat the effect. Introduce one workflow at a time.

## Transaction boundaries

1. In the application's own database transaction, record the business change and one outbox row per intended destination. Include a random operation ID, destination and minimal versioned payload.
2. A relay submits each row with that stable key. On an ambiguous failure retry the same request. Persist the receipt before retiring the row. Keep relay recovery within the broker's deduplication window.
3. The consumer claims work. Validate the action against an allowlist. Record the operation ID in a unique inbox table in the same transaction as the effect. A repeated delivery of a committed operation can be acknowledged immediately. For external effects, use a downstream idempotency key or reconcile the outcome.
4. Acknowledge only after durable completion. Monitor dead letters, reconcile receipts and redrive only after resolving the cause. Keep deduplication history long enough to cover manual recovery and backup restores.

A queue has competing consumers. For fan-out publish one message per independently authorized queue. There is no implicit broadcast. Use a different queue for each trust boundary and workload. Never include account identifiers in queue names, headers or metrics labels.

## Suggested migration order

| Workflow | Suggested treatment |
|---|---|
| Backups | Start with a harmless check. Later use a daily coalescing timer. Give the agent only consume access, keep backup credentials outside the queue and retain an independent missed-backup alarm. |
| Notifications | Use per-recipient delivery through a trusted worker, short TTL, permission check at send time. Do not send stale reminders. |
| Exports | Queue an opaque request reference. Fetch authoritative details via the existing authenticated service. Keep signed artifacts outside the queue. |
| Deletion | Separate Chat and world queues. Chat gets only the required Discord identity and each authorized world only the PVID. No expiry. Keep the independent off-VM erasure journal requirement. A receipt alone is insufficient evidence of deletion. |
| Guild phases | Store expected phase, cycle and transition time in the world service. Enforce transitions there, including out-of-order recovery. |
| Weekly rewards | Use catch_up and derive the intended period from scheduled_ms. A unique world, season and player ledger prevents duplicate awards even after timer replacement. |

PV and Chat now use the independent broker for all asynchronous delivery.
Before upgrading, checkpoint the databases and stop all old writers and
consumers. Pending PV outboxes retain their stable IDs and wait out old
leases. Reconcile ambiguous sends and review blocked work. Verify the
workflow grants, consume a synthetic job and check receipts before reopening. Avoid running two active schedulers for the same business operation. Keep a rollback checkpoint. No migration, production configuration, credentials or business workers are bundled here.

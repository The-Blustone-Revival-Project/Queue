# Queue HTTP contract

All paths use TLS 1.3 with mutual authentication. Each URI identity has exact queue permissions. Use JSON and Content-Type application/json on every POST, even for an empty object. Send no POST query parameters. Limits are 96 KiB per request and 64 KiB for the payload. Use unique JSON field names. Times returned as integers are UTC Unix milliseconds.

The optional [workflow contracts](workflows.md) further restrict payload shapes, expiry and recurrence.

## Publish

POST /v1/example/submit with an Idempotency-Key header. Use an opaque stable key (1–128 letters, digits or characters in _ . : -). Keep personal information out of keys. Example from a POSIX shell with the development credentials

    curl --cacert .local/producer/ca.crt --cert .local/producer/client.crt \
      --key .local/producer/client.key -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: weekly-v1' https://localhost:19443/v1/example/submit \
      -d '{"payload":{"type":"close_week","version":1},"at":"2030-01-07T00:00:00Z","every_seconds":604800,"misfire":"catch_up"}'

Response HTTP 200

    {"id":"opaque-id","replayed":false}

The same principal, queue and key with the same request return the same ID and replayed=true. A different request returns 409. Send identical JSON when retrying, including payload field order. An HTTP timeout can follow a committed write. The ID identifies a schedule for recurring work and a job otherwise.

| Field | Meaning |
|---|---|
| payload | Required JSON value. The worker must understand and validate its schema. |
| at | RFC 3339 instant from 1970 onward. Defaults to now for one-time jobs. Required for recurring work. |
| priority | Integer 0–9, default 0. Higher wins among due jobs, then earlier due time, then insertion order. |
| max_attempts | 1–30 including initial delivery. Omitted or zero means 5. |
| ttl_seconds | 1–31622400 from the original due time of each occurrence. Omitted or zero means no expiry. |
| every_seconds | Omitted or zero for one-time work, otherwise 5–31622400. |
| misfire | Required only with recurrence. Choose a policy below. |

Intervals are fixed elapsed seconds anchored to the first instant. Daily means 86400 seconds. For regional civil time or calendar monthly schedules, calculate the next instant externally. A past start can create a large backlog.

| Policy | Recovery after downtime |
|---|---|
| catch_up | Create every still-valid occurrence, oldest first. |
| coalesce | Create only the latest due occurrence, if valid. |
| skip | Drop missed occurrences. Allow two seconds of scheduler jitter for the latest slot. |
| expire | Require TTL and create all occurrences still inside their windows. |

TTL also bounds retries and active leases in all modes. The scheduler ticks twice per second and processes up to 100 due occurrences and 100 expirations or lost leases per tick. Already materialized jobs remain independent of later schedule changes.

GET /v1/example/receipts/{id} returns only the submitting identity's receipt. Example

    {"id":"opaque-id","state":"waiting","time_ms":1893974400000,"attempts":0}

States are waiting, leased, dead, done, expired, discarded, scheduled or stopped. Time is next due, lease deadline, dead-letter transition or terminal timestamp as appropriate. Scheduled receipts refer to the timer. They do not confirm completion of individual occurrences.

## Consume

POST /v1/example/claim with `{"wait_seconds":15,"lease_seconds":120}`. Both optional. Wait 0–30 seconds (default 0), lease 5–900 seconds (zero or omitted means 120). Set the consumer timeout longer than the wait. HTTP 204 means no work. HTTP 200 returns one delivery

    {
      "id":"job-id","payload":{"type":"close_week","version":1},
      "lease":"opaque-token","until_ms":1893974520000,"attempt":1,
      "schedule_id":"timer-id","scheduled_ms":1893974400000
    }

Expiring jobs include expires_ms, the fixed absolute deadline. Jobs with no expiry omit it. Nonrecurring work omits schedule_id. scheduled_ms remains stable across retries. Keep the lease confidential. POST one of these paths with `{"lease":"opaque-token"}`. Success returns 204.

| Path | Result |
|---|---|
| /v1/example/jobs/{id}/ack | Mark complete and remove payload. |
| /v1/example/jobs/{id}/renew | Move deadline to 900 seconds from now, capped at expiry. |
| /v1/example/jobs/{id}/retry | Release lease. Retry after 1, 2, 4, 8… seconds capped at one hour, or dead-letter at the maximum. |

A lost lease follows the same retry path. A different identity, expired lease or old token gets 409. Stop using that lease. A worker that loses an acknowledgement response must tolerate another delivery. Strict ordering across retries, workers or priorities is not guaranteed.

## Manage

GET /v1/example/admin/dead or /v1/example/admin/schedules returns up to 100 metadata entries in ID order. Continue using ?after=LAST_ID. Fields match receipts. Schedule lists use the policy as state and next occurrence as time_ms. These lists never disclose payloads.

POST /v1/example/admin/{id}/{action} with `{}`. Successful actions return 204.

- redrive resets attempts and makes a nonexpired dead job immediately eligible with its original ID.
- discard clears a waiting or dead job. It cannot revoke an active worker's delivery.
- stop prevents future occurrences of a schedule. It leaves jobs already created alone. To change a timer, stop it and submit a replacement with a new key and an explicit first instant.

## Errors

Missing or untrusted certificates fail the TLS handshake. HTTP 403 means no grant. HTTP 400 means invalid input, 404 means missing, expired retention or inapplicable management action, 409 means submission conflict or stale lease, 503 means unavailable. Check status before parsing a body. Back off on service failures. Never turn a timeout into a fresh submission key.

## One-time deadlines and completion events

A one-time submission can specify `expires_at` as an absolute RFC 3339 UTC
instant instead of ttl_seconds. It must follow both submission and scheduled
start, within 366 days. Precision is milliseconds. Retry with the same key
and identical body even after expiry to retrieve the original receipt.

To request one terminal event, provide both `completion_queue` and
`correlation_id`. Use a different queue whose contract has
`completion_only: true`, with a consume grant for the original publisher.
Direct submissions to this destination are rejected. Use a random opaque
correlation value of 1–128 idempotency-key characters, never a player ID.
Configure the complete workflow contracts on every broker process.

    {"payload":{"type":"world.export.v1","part_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","pvid":"42"},"ttl_seconds":300,"completion_queue":"export-results","correlation_id":"sample-1"}

The broker inserts an encrypted job in the same transaction as the first
terminal transition. It contains only the following fields.

    {"type":"job.terminal.v1","correlation_id":"sample-1","job_id":"example","outcome":"expired"}

Outcomes are completed (ack), failed (attempts exhausted), expired (deadline)
and cancelled (administrative discard). Redriving or discarding an already
failed job does not create a second event. The event itself uses normal
claim and acknowledgement, 30 attempts, no expiry and no recursive callbacks.
Consumers must tolerate duplicate deliveries. Repeating schedules do not
accept these options. Run the scheduler for deadline processing.

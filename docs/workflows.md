# Backup, notification, export and deletion queues

[Workflow configuration](../config/workflows.json) is an opt-in broker profile. Each queue is addressable immediately by its authorized clients. SQLite creates work on submission. There is no background producer, live backup timer or business worker in this profile. Existing PV delivery and system backup services continue independently.

Use the [HTTP contract](api.md) with POST /v1/{queue}/submit and an opaque Idempotency-Key. All payload fields below are strings. Each example is a complete request body.

| Queue | Publisher | Consumer |
|---|---|---|
| backup | scheduler | backup agent |
| notification | PV | Chat |
| account-export | PV | export worker |
| account-delete | PV | erasure coordinator |
| account-delete-chat | erasure coordinator | Chat |
| account-delete-world-4 | erasure coordinator | example world 4 |

These are logical identities. Replace local URI SANs before use outside the development environment. The operator manages jobs without receiving their payloads. Do not share a queue between unrelated recipients. Clone the world contract and grant a separate URI for each approved server. World 4 is an illustration only.

## Backup

    {"payload":{"type":"backup.run.v1"},"at":"2030-01-01T18:00:00Z","every_seconds":86400,"misfire":"coalesce"}

Choose a future first instant and a stable schedule key. Omit the three schedule fields for an immediate one-off. The worker owns backup configuration and credentials. The broker permits no command or path in this message.

## Notification

    {"payload":{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"maintenance_reminder","server_id":"4","maintenance_starts_at":"2030-01-01T19:00:00Z"},"at":"2030-01-01T18:00:00Z","ttl_seconds":300}

Here the message becomes eligible at 18:00 UTC and expires at 18:05. Set ttl_seconds individually when publishing. Omit it or use zero for no expiry. There is no Chat-wide default. For an immediate message, the broker uses the original submission time. An outbox relay should provide the original intended delivery instant in at so that relay downtime consumes the window. A duplicate key with a changed TTL returns 409.

    {"payload":{"type":"notification.dm.v1","recipient_discord_id":"123","kind":"account_suspended"}}

Claim responses expose the absolute expires_ms when applicable. The separate until_ms is the lease deadline. Neither retries nor renewals extend expiry. An expired job cannot be claimed or redriven. The worker must recheck time and recipient preferences before sending. The broker cannot retract an external send already in progress.

The worker should allowlist supported kinds, check identifiers and calendar values, and select trusted templates. Current PV kinds include account_suspended, maintenance_entry_denied and maintenance_reminder. Optional fields are server_id, maintenance_starts_at and resume_at. Resolve display names separately. No arbitrary message text, guild broadcast or mention markup is accepted.

## Account requests

    {"payload":{"type":"account.export.v1","request_id":"req_abc"}}

    {"payload":{"type":"account.delete.v1","request_id":"req_xyz"}}

Use an opaque reference to a durable, authorized PV request. The worker verifies its status and resolves the account inside PV. Do not enqueue credentials, full exports or signed artifacts. Deletion must persist recipient-specific outbox entries before removing the mappings needed to reach those recipients. Use independent opaque keys for each downstream submission.

    {"payload":{"type":"discord_user.erasure_requested.v1","discord_user_id":"123"}}

    {"payload":{"type":"player.erasure_requested.v1","pvid":"42"}}

Only notifications allow nonzero TTL. Only backup allows recurrence. Nonexpiring work can reach the dead-letter queue after exhausting attempts. Operators must reconcile it. Acknowledging the parent confirms the coordinator's transaction, not completion by every recipient.

## Local test

Run from the repository root with port 19443 free. The workflow stack must have a separate data volume and matching key. In PowerShell

    New-Item -ItemType Directory -Force .local | Out-Null
    go run ./tools/devcert -workflows -dir .local/workflows
    $env:QUEUE_CONFIG_DIR="./.local/workflows/server"
    docker compose -p queue-workflows up -d --build --wait
    py tools/workflow_smoke.py
    docker compose -p queue-workflows down
    Remove-Item Env:QUEUE_CONFIG_DIR

Skip key generation on repeat runs. Use an empty isolated stack. The smoke test simulates consumers without performing business actions. The default generic example uses different certificates and its own Compose project. If starting both examples from a clean checkout, generate the generic certificates first.

## Customization

With contracts configured, every granted queue must have a contract. Required and optional maps contain whole-string Go regular expressions. Duplicate fields, missing required fields, non-string values and unrecognized fields fail submission. Patterns check shape only. Consumers must validate business rules. Configuration loads at startup. Changes apply to new submissions, so drain or explicitly migrate previously accepted jobs and schedules before changing a contract. Omitting the entire contracts map preserves generic JSON behavior.

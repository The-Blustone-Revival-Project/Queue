# Backup, notification, export and deletion queues

[Workflow configuration](../config/workflows.json) is an opt-in broker profile. Each queue is addressable immediately by its authorized clients. SQLite creates work on submission. There is no background producer, live backup timer or business worker in this profile. Existing PV delivery and system backup services continue independently.

Use the [HTTP contract](api.md) with POST /v1/{queue}/submit and an opaque Idempotency-Key. All payload fields below are strings. Each example is a complete request body.

| Queue | Publisher | Consumer |
|---|---|---|
| backup | scheduler | backup agent |
| notification | PV | Chat |
| account-export | PV | export worker |
| export-chat | export worker | Chat |
| export-world-4 | export worker | example world 4 |
| export-event-world-4 | export worker | Event |
| export-fulfillment-world-4 | export worker | Fulfillment |
| export-results | broker only | export worker |
| account-delete | PV | erasure coordinator |
| account-delete-chat | erasure coordinator | Chat |
| account-delete-world-4 | erasure coordinator | example world 4 |
| account-delete-event-world-4 | erasure coordinator | Event |
| account-delete-fulfillment-world-4 | erasure coordinator | Fulfillment |
| fixture-reset-world-4 | PV | World 4, if enabled |
| gameplay-world-4 | World 4 | Broker routes below |
| mypage-world-4 | gameplay subscription | PV |
| battles-world-4 | attack subscription | Fulfillment |
| claims-world-4 | Fight Club event | Fulfillment |

These are logical identities. Replace local URI SANs before use outside the development environment. The operator manages jobs without receiving their payloads. Do not share a queue between unrelated recipients. Clone the world contract and grant a separate URI for each approved server. World 4 is an illustration only.

### Account participation

PV's world-service registry selects recipients from world visits. Each
participant gets a separate queue and independent receipt. For role R,
R.export.v1 carries part_id and pvid and requires an absolute expiry.
R.erase.v1 carries only pvid and has no scheduled expiry. Only export
workers publish export jobs. Only erasure coordinators publish deletions.
Grant each consumer access to its own queues. Keep these jobs separate
from gameplay subscriptions. Verify with the Event integration test.

## Optional save reset

    {"payload":{"type":"fixture.reset.v1","server_id":"4","pvid":"42"},"ttl_seconds":300}

Use a separate contract and worker identity per participating world.
Chat opens a private confirmation. PV rechecks eligibility and submits the
job. Only PV may publish to reset queues. The world checks the ID, a maximum
five-minute lifetime and the lease, and commits the job receipt with the
save removal to protect a new game from redelivery. Do not schedule resets.

## Player statistics

Each world publishes committed player.progress.v1 and fight_club.attack.v1 events.
The first subscriber receives every revision and owns the publisher receipt.
The second receives settled attacks only, with the private projection and revision removed.
Destinations come exclusively from operator configuration. Both jobs are encrypted
and inserted atomically, leased and acknowledged independently. A receipt for the
first job says nothing about the second. Monitor dead letters on both queues.
There is no retroactive replay when adding a subscription. Keep consumer deduplication
beyond broker retention. Only Fulfillment and PV publish supplies. The event may
only submit milestone claims. Grant Fulfillment notification access for pause alerts.

## Backup

    {"payload":{"type":"backup.run.v1"},"at":"2030-01-01T18:00:00Z","every_seconds":86400,"misfire":"coalesce"}

Choose a future first instant and a stable schedule key. Omit the three schedule fields for an immediate one-off. The worker owns backup configuration and credentials. The broker permits no command or path in this message.

## Guild broadcasts

The independent `broadcast` contract carries public events. Chat publishes
developer messages and fixed world events. PV publishes maintenance
transitions. Only Chat consumes. Apply the updated workflows configuration
and grants before enabling either producer. Keep the DM queue separate.

    {"payload":{"type":"notification.broadcast.v1","kind":"announcement","text":"Welcome to Blustone!"},"ttl_seconds":3600}
    {"payload":{"type":"notification.broadcast.v1","kind":"maintenance_started","server_id":"4"},"ttl_seconds":300}

World announcements use kind `world_announcement` with text and a server ID.
Developer platform maintenance notices use `platform_maintenance` with text only.
Chat consumes Health observations and emits `platform_unavailable`,
`platform_maintenance_started` and `platform_maintenance_completed`
without text or server ID. Roll out PV and Health, then broker rules before Chat.

Always set a positive TTL for broadcasts. Chat validates exact fields per
kind and rejects private categories. Maintenance reminders also require
maintenance_starts_at in UTC. Discord channel selection and receipts belong
to Chat. The broker neither receives guild membership lists nor resolves
player identities.

## Notification

PV supplies its original 43-character notice_id and reuses it as the submit
idempotency key. Chat requires this field for authorization against PV before
delivery. It remains optional in the broker schema for older publishers.
Only PV should publish. The examples below use synthetic IDs.

    {"payload":{"type":"notification.dm.v1","notice_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","recipient_discord_id":"123","kind":"maintenance_reminder","server_id":"4","maintenance_starts_at":"2030-01-01T19:00:00Z"},"at":"2030-01-01T18:00:00Z","ttl_seconds":300}

Here the message becomes eligible at 18:00 UTC and expires at 18:05. Set ttl_seconds individually when publishing. Omit it or use zero for no expiry. There is no Chat-wide default. For an immediate message, the broker uses the original submission time. An outbox relay should provide the original intended delivery instant in at so that relay downtime consumes the window. A duplicate key with a changed TTL returns 409.

    {"payload":{"type":"notification.dm.v1","notice_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","recipient_discord_id":"123","kind":"account_suspended"}}

Claim responses expose the absolute expires_ms when applicable. The separate until_ms is the lease deadline. Neither retries nor renewals extend expiry. An expired job cannot be claimed or redriven. The worker must recheck time and recipient preferences before sending. The broker cannot retract an external send already in progress.

The worker should allowlist supported kinds, check identifiers and calendar values, and select trusted templates. Current PV kinds include account_suspended, maintenance_entry_denied and maintenance_reminder. Optional fields are server_id, maintenance_starts_at and resume_at. Resolve display names separately. No arbitrary message text, guild broadcast or mention markup is accepted.

## Account requests

    {"payload":{"type":"account.export.v1","request_id":"req_abc"}}

    {"payload":{"type":"account.delete.v1","request_id":"req_xyz"}}

Use an opaque reference to a durable, authorized PV request. The worker verifies its status and resolves the account inside PV. Do not enqueue credentials, full exports or signed artifacts. Deletion must persist recipient-specific outbox entries before removing the mappings needed to reach those recipients. Use independent opaque keys for each downstream submission.

    {"payload":{"type":"discord_user.erasure_requested.v1","discord_user_id":"123","event_id":"abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG","created_at":"2026-12-01T01:02:03.123456789Z"}}

    {"payload":{"type":"player.erasure_requested.v1","pvid":"42"}}

Chat requires PV's stable event ID and original UTC cutoff to protect activity after deletion. Drain older Chat jobs before changing the contract. A world receives only the permanent player ID and event type. Never share its consumer certificate. PV tracks downstream receipts independently. Redrive failed work after correcting the cause, and reconcile unresolved receipts before the broker retention window expires.

Notifications and export contribution jobs allow expiry. Deletion never expires. Only backup allows recurrence. Nonexpiring work can reach the dead-letter queue after exhausting attempts. Operators must reconcile it. Acknowledging the parent confirms the coordinator's transaction, not completion by every recipient.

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

## Game Chat

Keep game-chat-revoke, account-delete-game-chat and export-game-chat separate
from Discord. Revocations contain opaque IDs. Privacy jobs identify players
by PVID. Export data returns directly to PV over mTLS. Use guild-chat-N for
world-to-chat events and guild-fuel-N for requests to world N. Duplicate
the example permissions per world with its actual service identity and
payload world constraint. See Game-Chat/docs/operations.md for field names.

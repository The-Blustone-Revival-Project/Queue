## Execution modes

Use one container with no command override for normal SQLite operation. The same image supports these Docker Compose command values.

| Command | API | Scheduled work |
|---|---|---|
| omitted or `["serve", "--with-workers"]` | yes | yes |
| `["serve"]` | yes | no |
| `["worker"]` | no | yes |

Use exactly one scheduler per database. If separating roles, pin the same image digest and settings. Keep SQLite on a single host with local storage. Do not mount SQLite across a network. Stop the old scheduler before starting another and avoid overlapping migrations. Split processes have separate connections and can encounter writer contention. Prefer combined mode for live service.

The broker's worker advances timers, retries lost leases and expires old records. It does not execute application payloads. Combined mode shares the database connection and keeps a local readiness timestamp. Split mode uses a database heartbeat every two seconds. API-only readiness fails when no successful scheduler heartbeat is visible for ten seconds. The API can still accept requests, so respect readiness when routing traffic.

Both roles retain the private loopback health listener at 127.0.0.1:9081. Use distinct container network namespaces for split tests. Worker-only never opens the mTLS API port and needs only access.json and data.key in the configuration directory. Use the same database volume and key in both roles. No application consumer, backup schedule or production rollout is enabled by these switches.

# Deploying WarpSync Server

`warpsync-server` is a stateless Rust binary that tails the Postgres outbox (`sync_outbox`), serves consistent slice snapshots, and fans out committed transactions over WebSockets (`/sync/ws`).

## Quick Start with Docker

Pull the published image ([`eddiew/warpsync`](https://hub.docker.com/r/eddiew/warpsync), `linux/amd64` and `linux/arm64`):

```bash
docker pull eddiew/warpsync:0.5.0
```

Or build it from the repository root with `docker build -t eddiew/warpsync:0.5.0 .`.

Run it with a mounted JSON config file and secrets passed via environment variables:

```bash
docker run --rm -p 4040:4040 \
  -v "$(pwd)/warpsync.json:/etc/warpsync/config.json:ro" \
  -e WARPSYNC_CONFIG=/etc/warpsync/config.json \
  -e DATABASE_URL="postgres://app:secret@host.docker.internal:5432/app" \
  -e WARPSYNC_JWT_SECRET="replace-with-strong-secret" \
  -e WARPSYNC_INTERNAL_SECRET="replace-with-internal-secret" \
  eddiew/warpsync:0.5.0
```

The container listens on `0.0.0.0:4040` by default, runs as the non-root `warpsync` user, and checks `GET /healthz` every 15 seconds.

## Configuration (`warpsync.json`)

Pass the config path with `--config /path/to/warpsync.json` or `WARPSYNC_CONFIG`.

```json
{
  "bind_addr": "0.0.0.0:4040",
  "auto_migrate": true,
  "auto_manage_triggers": true,
  "verify_triggers": true,
  "listen_notify": true,
  "notify_on_write": true,
  "auth_cache_ttl_secs": 30,
  "auth_cache_max_entries": 10000,
  "ring_capacity": 1024,
  "ring_max_bytes": 33554432,
  "snapshot_chunk_size": 500,
  "snapshot_part_bytes": 4194304,
  "client_queue_capacity": 256,
  "fallback_poll_ms": 2000,
  "tail_batch_limit": 1000,
  "outbox_retention_secs": 86400,
  "settled_request_retention_secs": 604800,
  "prune_interval_secs": 60,
  "prefix_slices": {
    "workspace": [
      {
        "table": "tasks",
        "id_column": "id",
        "columns": ["id", "workspace_id", "title", "done", "priority"],
        "slice_column": "workspace_id",
        "filter_sql": "deleted_at IS NULL"
      },
      {
        "table": "items",
        "target_table": "itemContents",
        "id_column": "id",
        "columns": ["id", "workspace_id", "body"],
        "slice_column": "workspace_id",
        "column_expressions": {
          "body": "substring(\"body\", 1, 500)"
        }
      }
    ],
    "catalog": [
      {
        "table": "catalog_items",
        "id_column": "id",
        "columns": ["id", "name"],
        "slice_columns": [],
        "static_slice_value": "global"
      }
    ]
  },
  "exact_slices": {
    "global": [
      {
        "table": "feature_flags",
        "id_column": "id",
        "columns": ["id", "slice_key", "enabled"],
        "slice_column": "slice_key"
      }
    ]
  },
  "slice_auth_sql": {
    "workspace": "SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2",
    "catalog:global": "SELECT 1"
  }
}
```

- `prefix_slices`: maps `<prefix>:<entity_id>` slices (for example `workspace:ws1`) to tables filtered by `slice_column = entity_id` (or composite `slice_columns`). Set `slice_columns: []` with optional `static_slice_value` (default `"global"`) for shared tables.
- `exact_slices`: maps literal slice names (for example `global`) to tables filtered by `slice_column = slice` (or full-table sync when `slice_columns` is empty).
- `target_table` (optional per `TableConfig`): logical table name emitted in snapshots and outbox ops (defaults to physical `table`). Use it to rename a Postgres table on the wire or vertically split one physical table into multiple client tables; client `TableDef.name` matches `target_table` 1:1.
- `column_expressions` (optional per `TableConfig`): maps a column in `columns` to a Postgres SQL projection expression evaluated before bytes hit the wire (for example `substring("body", 1, 500)`).
- `slice_auth_sql`: per-prefix, exact-slice, or fallback (`"*"`) SQL queries wrapped in `SELECT EXISTS (...)`. `$1` is the JWT `sub`; `$2`, `$3`, ... are the colon-delimited segments after the slice prefix. Missing rules fail closed.
- `ring_capacity` / `ring_max_bytes`: how many recent transactions to keep in memory per slice, and how many bytes across all slices. Reconnecting clients catch up from these without a query. Over the byte limit, the slices written longest ago are dropped first and their clients catch up from Postgres.
- `snapshot_part_bytes`: a slice larger than this is read and sent in parts of about this size, so neither the server's memory nor a database connection is held for the whole slice. A client that loses its connection continues after the last part it stored.
- `auth_cache_ttl_secs` / `auth_cache_max_entries`: bounded TTL cache for `slice_auth_sql` decisions. Entries are invalidated immediately when `/internal/revoke` is called.
- `auto_manage_triggers` / `verify_triggers`: installs or updates statement-level Postgres capture triggers on startup (`sync_trigger_meta`) and verifies they match the configured schema.
- `listen_notify` / `notify_on_write`: controls `LISTEN warpsync_wakeup` on the server and `pg_notify('warpsync_wakeup', '')` inside capture triggers. Set `notify_on_write: false` on high-write clusters to avoid Postgres's global `NotifyQueueLock` and use `POST /internal/wakeup` or `fallback_poll_ms` instead.

## Environment Variables

Environment variables override values from the JSON config file.

| Variable | Description | Default |
| --- | --- | --- |
| `WARPSYNC_CONFIG` | Path to JSON config file (overridden by `--config`) | unset |
| `DATABASE_URL` | Postgres connection URL (required via config or env) | — |
| `WARPSYNC_BIND` | TCP bind address (`host:port`) | `127.0.0.1:4040` (`0.0.0.0:4040` in Docker) |
| `WARPSYNC_JWT_SECRET` | HS256 shared secret for verifying client JWTs | unset |
| `WARPSYNC_JWT_PUBLIC_KEY_PEM` | RS256 RSA public key PEM (`\n` escapes supported) | unset |
| `WARPSYNC_INTERNAL_SECRET` | Bearer secret required on `/internal/*` endpoints | unset (open if omitted) |
| `WARPSYNC_AUTO_MIGRATE` | Apply outbox DDL on startup (`true`/`false`/`1`/`0`) | `true` |
| `WARPSYNC_AUTO_MANAGE_TRIGGERS` | Install/update Postgres capture triggers on startup | `false` |
| `WARPSYNC_VERIFY_TRIGGERS` | Fail startup if capture triggers do not match config | `false` |
| `WARPSYNC_LISTEN_NOTIFY` | Listen on Postgres `warpsync_wakeup` channel | `true` |
| `WARPSYNC_NOTIFY_ON_WRITE` | Emit `pg_notify('warpsync_wakeup', '')` from capture triggers | `true` |
| `WARPSYNC_HA_MODE` | Enable multi-node HA coordination (leader election, read-only followers, cluster revocations) | `false` |
| `WARPSYNC_SHUTDOWN_DRAIN_MS` | Staggered graceful client drain window on SIGTERM/SIGINT (ms); `/readyz` returns `503` immediately | `0` |
| `WARPSYNC_LEADER_RETRY_MS` | Interval between HA follower leader-election checks (ms, `ha_mode: true` only) | `1000` |
| `RUST_LOG` | Tracing filter (e.g. `info`, `warpsync_server=debug`) | `info` |

Always set `WARPSYNC_INTERNAL_SECRET` in production and keep `/internal/*` off the public internet (or behind private networking).

## Endpoints & Health Checks

| Endpoint | Method | Auth | Purpose |
| --- | --- | --- | --- |
| `/sync/ws` | `GET` (WS) | JWT in `hello` frame | Client WebSocket sync stream |
| `/healthz` | `GET` | None | Liveness probe (`200 {"status":"ok"}`) |
| `/readyz` | `GET` | None | Readiness probe; pings Postgres (`200 {"status":"ready"}` or `503 {"status":"not_ready","error":"..."}`) |
| `/metrics` | `GET` | None | Numeric hub gauges and counters (contains no user data) |
| `/internal/wakeup` | `POST` | `Authorization: Bearer <WARPSYNC_INTERNAL_SECRET>` | Nudges the outbox tailer immediately after a Postgres commit |
| `/internal/revoke` | `POST` | `Authorization: Bearer <WARPSYNC_INTERNAL_SECRET>` | Revokes slices or sessions and invalidates auth cache (`{"slice":"workspace:ws1"}`, `{"slice":"workspace:ws1","subject":"u1"}`, `{"slice":"workspace:ws1","client_id":"c1"}`, `{"subject":"u1"}`, or `{"client_id":"c1"}`) |

`/metrics` returns a JSON snapshot:

```json
{
  "connected_clients": 42,
  "active_subscriptions": 84,
  "watermark": 182941,
  "ring_entries": 256,
  "ring_bytes": 91136,
  "txs_pumped_total": 12040,
  "frames_sent_total": 49112,
  "slow_consumers_evicted_total": 0,
  "snapshots_served_total": 51,
  "resyncs_triggered_total": 2,
  "revocations_total": 3
}
```

## Authentication

Every client authenticates on the first WebSocket frame (`hello`) with a JWT.

### Identity-only JWT + `slice_auth_sql` (recommended)

Mint short-lived tokens carrying only user identity (`signIdentityJwt` in `@warpsync/server-sdk`):

```json
{
  "sub": "user-123",
  "exp": 1735689600
}
```

When the client sends `subscribe`, `warpsync-server` authorizes each requested slice with `slice_auth_sql`, caches the result up to `auth_cache_ttl_secs`, and clears the cache immediately on `POST /internal/revoke`.

### Capability JWT (stateless alternative)

If you do not use `slice_auth_sql`, include the allowed slice list directly in the token (`signSliceJwt` in `@warpsync/server-sdk`):

```json
{
  "sub": "user-123",
  "slices": ["workspace:ws1", "user:user-123"],
  "exp": 1735689600
}
```

### HS256 vs RS256

- **HS256 (`WARPSYNC_JWT_SECRET`)**: simplest choice when your API server and `warpsync-server` share a secret.
- **RS256 (`WARPSYNC_JWT_PUBLIC_KEY_PEM`)**: recommended for multi-service deployments so `warpsync-server` only holds the RSA public key while your auth service signs tokens with the private key.
- If both are configured, **RS256 takes precedence**.
- Expiry validation uses zero leeway: when `exp` passes, active sockets receive `token_expired` and close cleanly so clients refresh and reconnect.

## Retention & Outbox Pruning

Configure background pruning in `warpsync.json`:

- `outbox_retention_secs`: deletes `sync_outbox` rows older than this window and advances `sync_outbox_meta.retention_floor`. Any client reconnecting with a cursor behind `retention_floor` receives `ResyncRequired` and downloads a fresh snapshot.
- `settled_request_retention_secs`: prunes old entries from `sync_settled_requests` (keep this at least as long as `outbox_retention_secs` so offline clients reconciling after a resync cleanly clear optimistic mutations).
- `prune_interval_secs`: how often the background pruner runs (default `60`).

If neither retention setting is configured, pruning is disabled.

## Docker Compose

```yaml
services:
  postgres:
    image: postgres:18
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: devpassword
      POSTGRES_DB: app
    ports:
      - "5432:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 10

  warpsync:
    build: .
    depends_on:
      postgres:
        condition: service_healthy
    ports:
      - "4040:4040"
    volumes:
      - ./warpsync.json:/etc/warpsync/config.json:ro
    environment:
      WARPSYNC_CONFIG: /etc/warpsync/config.json
      DATABASE_URL: postgres://postgres:devpassword@postgres:5432/app
      WARPSYNC_BIND: 0.0.0.0:4040
      WARPSYNC_JWT_SECRET: dev-jwt-secret
      WARPSYNC_INTERNAL_SECRET: dev-internal-secret
      RUST_LOG: info
```

## Cloud Run

- Set `WARPSYNC_BIND=0.0.0.0:8080` (matching Cloud Run's `$PORT`, or configure Cloud Run container port to `4040`).
- Increase the request timeout (up to `3600s`) so WebSocket connections stay open without premature proxy disconnects.
- Set `--min-instances=1` to avoid cold starts on reconnects, and configure startup/liveness probes against `/readyz` and `/healthz`.
- Store `DATABASE_URL`, `WARPSYNC_JWT_SECRET` (or `WARPSYNC_JWT_PUBLIC_KEY_PEM`), and `WARPSYNC_INTERNAL_SECRET` in Secret Manager.

## Fly.io

```toml
app = "warpsync-server"

[build]
  dockerfile = "Dockerfile"

[env]
  WARPSYNC_BIND = "0.0.0.0:4040"
  WARPSYNC_CONFIG = "/etc/warpsync/config.json"
  RUST_LOG = "info"

[http_service]
  internal_port = 4040
  force_https = true
  auto_stop_machines = "off"
  auto_start_machines = true
  min_machines_running = 1

  [[http_service.checks]]
    interval = "15s"
    timeout = "3s"
    method = "GET"
    path = "/readyz"
```

Set secrets with `fly secrets set DATABASE_URL=... WARPSYNC_JWT_PUBLIC_KEY_PEM=... WARPSYNC_INTERNAL_SECRET=...`.

## High Availability (Multi-Node SQL Sync)

Set `ha_mode: true` (or `WARPSYNC_HA_MODE=true`) when running multiple `warpsync-server` replicas against a shared Postgres database. Leaving `ha_mode: false` (the default) keeps single-node deployments free of any extra coordination overhead.

When `ha_mode: true`:

- **Single-leader outbox publishing:** One replica holds a Postgres session advisory lock (`pg_try_advisory_lock`) and publishes new transactions via `warpsync_tail_committed_leader`, emitting one `NOTIFY warpsync_published` per published batch. Follower replicas tail read-only via `warpsync_tail_committed_readonly` and serve read-only snapshots with zero `FOR UPDATE` row-lock contention. If the leader crashes or shuts down, a follower promotes automatically within `leader_retry_ms` (default `1000` ms).
- **Cluster-wide revocations & wakeups:** `POST /internal/revoke` applies locally immediately and records the revocation in `sync_revocations` with `NOTIFY warpsync_control` so every replica invalidates its `CachedSliceAuthorizer` and revokes active sockets. When `notify_on_write: false`, `POST /internal/wakeup` sent to any follower forwards `NOTIFY warpsync_wakeup` to the leader.
- **Fast rolling deploys:** Newly booted replicas seed their starting watermark from `sync_outbox_meta.last_published_seq` instead of replaying historical outbox rows. Set `shutdown_drain_ms` (for example `15000`) so `SIGTERM` immediately flips `/readyz` to `503`, releases publisher leadership, and drains connected clients in staggered waves.
- **Startup DDL & pruning:** `auto_migrate` and `auto_manage_triggers` serialize behind a Postgres advisory lock in `ha_mode`, and retention pruning runs on at most one node at a time. For zero-downtime schema upgrades across rolling versions, run migrations and trigger updates as a one-shot deploy step and set `auto_manage_triggers: false` on serving replicas.
- **Session-capable `DATABASE_URL`:** `ha_mode` uses Postgres session advisory locks and `LISTEN`/`NOTIFY` on one dedicated session connection per node, so point `DATABASE_URL` at a session-capable endpoint (not a transaction-mode pooler).
- **Note on Yjs & ephemeral channels:** `ha_mode` makes relational SQL sync HA. Yjs rooms and ephemeral channels remain single-node in-memory until cross-node room ownership and forwarding are added.

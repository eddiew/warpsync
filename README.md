<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/warpsync-on-dark.svg">
    <img src="docs/assets/warpsync-on-light.svg" alt="WarpSync" width="286">
  </picture>
</h1>

Local-first Postgres-to-SQLite sync in Rust.

WarpSync replicates Postgres rows into local typed SQLite tables over WebSockets. Clients query SQLite directly, watch reactive queries, apply optimistic writes offline, and reconcile atomically when the server commits.

## Why WarpSync

Local-first apps feel fast because they read and write locally. Getting sync to work reliably is the hard part. We built WarpSync for [Matter](https://matter.work) so desktop and mobile apps can run off local SQLite without fragile sync infrastructure.

- **Uses your existing Postgres.** Statement-level triggers record changes into a `sync_outbox` table inside your normal transactions and wake the server via `LISTEN/NOTIFY`. No logical replication slots, no extra sync database.
- **Real SQLite tables.** Synced rows live in typed tables with secondary indexes, alongside your own local tables and FTS5 indexes in the same file.
- **Built for offline and optimistic edits.** Open SQLite immediately on launch, overlay local writes with a `request_id`, and clear them atomically when the server commits (or roll back cleanly on rejection).
- **Verified protocol.** The core sync protocol is proved in [Lean 4](lean/WarpSync/Theorems.lean) (17 theorems, 0 `sorry`)—covering `pg_snapshot_xmin` commit ordering, snapshots + deltas, optimistic reconciliation, and slice revocation—and fuzzed in `crates/warpsync-sim`.
- **One WebSocket for everything.** Relational slices, collaborative Yjs documents (`@warpsync/yjs`), and ephemeral binary channels share one connection, one auth check, and one revocation endpoint.
- **One Rust core everywhere.** MIT-licensed and self-hosted, shipping for Node/Electron (`@warpsync/node`), iOS (`WarpSyncFFI.xcframework`), and Android JNI.

## How It Works

1. **Slices.** Data is partitioned into slices (such as `workspace:<id>` or `catalog:global`), each with its own cursor. Moving a row emits `delete` on the old slice and `upsert` on the new one.
2. **Auth.** Clients connect with a short-lived identity JWT (`{ sub, exp }`). On `Subscribe`, `warpsync-server` runs your `slice_auth_sql` query against Postgres with a bounded TTL cache cleared immediately by `POST /internal/revoke`. Capability JWTs (`{ sub, slices, exp }`) are also supported.
3. **Reads and writes.** Clients read straight from SQLite and submit writes to your API server. Your server wraps the Postgres transaction in `withRequestId` (`SET LOCAL warpsync.request_id`), and WarpSync streams the committed change back to clear the optimistic overlay.
4. **Optional Yjs & channels.** Enable `warpsync-yjs` and `warpsync-channels` in config to run TipTap/Yjs rooms (with append-only Postgres deltas and local `SqliteYjsCache`) and presence channels over the same socket.

## Benchmarks

PostgreSQL 18.6, Apple M1 Pro, 5,000 rows in an 11-column `tasks` table with two composite indexes (PowerSync in its default view mode; [full results and write-overhead trade-offs](docs/BENCHMARKS.md)):

| Metric | WarpSync | PowerSync 1.29.1 | Raw Postgres 18 |
| --- | ---: | ---: | ---: |
| Live replication (`PG COMMIT → JS callback`, p50) | **1.06 ms** | 13.86 ms | — |
| Cold initial sync (5,000 rows, p50) | **51.43 ms** | 233.53 ms | 11.07 ms |
| Local disk footprint (5,000 rows) | **1,980 KiB** | 5,388 KiB | 1,808 KiB |
| Indexed top-50 board query (p50) | **65.2 µs** | 156.4 µs | 454.8 µs |
| 5,000-row `GROUP BY` aggregation (p50) | **904.8 µs** | 3,709.6 µs | 1,226.3 µs |
| Local optimistic write → JS callback (p50) | **0.182 ms** | — | — |

## Quick Start

### 1. Run `warpsync-server`

```bash
cargo build --release -p warpsync-server --bin warpsync-server
./target/release/warpsync-server --config warpsync.json
```

Or with Docker:

```bash
docker build -t warpsync-server:latest .
docker run --rm -p 4040:4040 \
  -v "$(pwd)/warpsync.json:/etc/warpsync/config.json:ro" \
  -e WARPSYNC_CONFIG=/etc/warpsync/config.json \
  -e DATABASE_URL="postgres://app:secret@host.docker.internal:5432/app" \
  -e WARPSYNC_JWT_SECRET="replace-with-strong-secret" \
  -e WARPSYNC_INTERNAL_SECRET="replace-with-internal-secret" \
  warpsync-server:latest
```

### 2. Connect from Node.js / Electron (`@warpsync/node`)

Install the release tarball (`warpsync-node-<tag>.tgz`, which bundles prebuilt binaries for macOS, Linux, and Windows) or build locally with `cargo build --release -p warpsync-napi`.

```js
import { WarpSyncClient, upsert } from '@warpsync/node';

const client = await WarpSyncClient.connect({
  wsUrl: 'ws://127.0.0.1:4040/sync/ws',
  clientId: 'desktop-1',
  dbPath: './local.sqlite',
  token,
  slices: ['workspace:ws1'],
  schema: {
    tables: [
      {
        name: 'tasks',
        columns: [
          { name: 'workspace_id', col_type: 'Text', nullable: false },
          { name: 'title', col_type: 'Text', nullable: false },
          { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
        ],
        indexes: [{ name: 'idx_tasks_ws', columns: ['workspace_id', 'done'], unique: false }],
      },
    ],
  },
});

await client.waitSynced();
const rows = client.querySync('SELECT id, title, done FROM tasks ORDER BY id');

const unsubscribe = await client.subscribeQuery(
  'SELECT id, title FROM tasks WHERE done = 0',
  [],
  (openTasks) => console.log(openTasks),
);

await client.mutateOptimistic('req-1', 'workspace:ws1', [
  upsert('tasks', 't-new', { workspace_id: 'ws1', title: 'Ship v0.3', done: false }),
]);
```

### 3. Mobile and Server SDK

- **iOS & Android:** Releases ship `WarpSyncFFI.xcframework.zip` + `warpsync_uniffi.swift` and `WarpSyncAndroidJniLibs.zip` + `warpsync_uniffi.kt`. See [docs/MOBILE.md](docs/MOBILE.md).
- **API server (`@warpsync/server-sdk`):** Mint HS256 JWTs, tag transactions with `withRequestId`, and call `/internal/wakeup` or `/internal/revoke`. See [packages/warpsync-server-sdk](packages/warpsync-server-sdk).

## Documentation

- [Getting Started](docs/GETTING_STARTED.md) — Server setup, Postgres triggers, `@warpsync/node`, optimistic writes, and offline mode.
- [Slices and Auth](docs/SLICES_AND_AUTH.md) — Slice config, `slice_auth_sql`, JWTs, warm unsubscribe vs eviction, and `/internal/revoke`.
- [Yjs and TipTap](docs/YJS_AND_TIPTAP.md) — Collaborative docs over WarpSync with `SqliteYjsCache` and offline edits.
- [Mobile](docs/MOBILE.md) — iOS (`WarpSyncFFI.xcframework`), Android JNI, and Expo native modules.
- [Contract](docs/CONTRACT.md) — Wire protocol, storage model, and formal guarantees.
- [Deploy](docs/DEPLOY.md) — Config options, env vars, retention, Docker, Cloud Run, and Fly.io.
- [Benchmarks](docs/BENCHMARKS.md) — Benchmark methodology, results, and write trade-offs.

## Development

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
(cd lean && lake build)
(cd packages/warpsync-server-sdk && npm test)
(cd packages/warpsync-yjs && npm test)
```

## License

[MIT](LICENSE)

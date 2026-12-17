<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/warpsync-on-dark.svg">
    <img src="docs/assets/warpsync-on-light.svg" alt="WarpSync" width="286">
  </picture>
</h1>

A local-first Postgres-to-SQLite sync engine written in Rust, with machine-checked Lean 4 protocol proofs and deterministic simulation tests.

WarpSync replicates committed Postgres rows into local typed SQLite tables over WebSockets. Clients query SQLite directly, subscribe to reactive queries or dirty-table events, and apply optimistic mutations that reconcile atomically when the server commits.

## Why WarpSync?

PowerSync, ElectricSQL, Zero, Replicache, and Convex all solve pieces of local-first sync, each with a trade-off that hurt in production. We built WarpSync for [Matter](https://matter.work), where desktop and mobile apps need fast local SQLite queries, offline edits, and live collaborative documents against one existing Postgres database.

- **No logical replication slots or extra sync database.** PowerSync, ElectricSQL, and Zero tail Postgres logical replication slots (and PowerSync adds a second bucket-storage database). Slots break on failover, pin WAL when a consumer lags, and fight managed Postgres setups like PlanetScale. WarpSync captures changes inside your normal Postgres transactions via hash-tracked statement-level triggers, a `sync_outbox` table, and `LISTEN/NOTIFY`. You deploy one stateless Rust binary on the Postgres you already run.
- **Real typed SQLite tables, not JSON blobs.** Synced rows live in standard SQLite tables with typed columns, secondary indexes, and co-located local tables or FTS5 indexes in the same database file. On 5,000 rows, WarpSync uses **2.7× less disk** (`1,980 KiB` vs `5,388 KiB`), runs indexed board queries **2.4× faster** (`65.2 µs` vs `156.4 µs`), and runs `GROUP BY` aggregations **4.1× faster** (`904.8 µs` vs `3,709.6 µs`) than PowerSync.
- **Formally verified protocol and deterministic simulation.** Rather than leaving sync correctness to ad-hoc glue (as in bring-your-own-backend tools like Replicache), WarpSync's core protocol is proved in [Lean 4](lean/WarpSync/Theorems.lean) (17 core theorems, 0 `sorry`)—covering `pg_snapshot_xmin` commit gating, snapshot + delta convergence, atomic `request_id` reconciliation, and slice revocation—and fuzzed in a seeded deterministic simulator (`warpsync-sim`).
- **One WebSocket for SQL rows, Yjs rich text, and ephemeral channels.** Instead of running a separate Hocuspocus server with its own auth and revocation plumbing, `warpsync-server` multiplexes `@warpsync/yjs` collaborative rich text (TipTap/Yjs with `SqliteYjsCache` for instant offline opens) and zero-copy ephemeral binary channels over the same authenticated WebSocket, `slice_auth_sql` rules, and `/internal/revoke` endpoint.
- **One MIT-licensed Rust core across desktop and mobile.** Unlike hosted proprietary backends like Convex, WarpSync is MIT-licensed and self-hosted on standard Postgres. The same Rust client ships as Node/Electron N-API (`@warpsync/node`), iOS (`WarpSyncFFI.xcframework`), and Android JNI (`WarpSyncAndroidJniLibs.zip`).

## Core Guarantees

The protocol is formally specified and verified in [Lean 4](lean/WarpSync/Theorems.lean) with 17 core protocol theorems (28 declarations total) and zero `sorry` placeholders:

- **No skipped commits:** Postgres `pg_snapshot_xmin` gating guarantees out-of-order concurrent commits are never missed by tailers or slice readers.
- **Exact convergence:** Applying a point-in-time snapshot followed by subsequent deltas equals replaying the authoritative log. Duplicate or stale frames are idempotent no-ops.
- **Atomic optimistic reconciliation:** Pending local writes (`request_id`) clear atomically when their committed transaction or post-settlement snapshot arrives, and roll back cleanly on rejection without disturbing other in-flight writes.
- **Safe cache & revocation lifecycle:** Warm unsubscribe plus incremental catch-up matches live sync. Evicting or revoking a slice removes its rows and pending mutations while preserving rows still owned by another active slice, and immediately invalidates server auth cache entries.

A seeded deterministic simulator (`crates/warpsync-sim`) fuzzes out-of-order commits, WebSocket drops, duplicate frames, outbox truncation, slice revocations, and optimistic collisions against those invariants.

## Architecture

- **Uniform `Slice` model:** Every authorization and sync boundary is a `SliceId` (for example `workspace:<id>`, `project:<id>`, or `catalog:global`) with its own monotonic cursor. Moving a row emits `delete` on the old slice and `upsert` on the new slice.
- **Identity JWT + `slice_auth_sql`:** Clients authenticate with an identity-only JWT (`{ sub, exp }`). On `Subscribe`, `warpsync-server` runs your configured SQL authorization check against Postgres with a bounded TTL cache invalidated immediately by `POST /internal/revoke`. Stateless capability JWTs (`{ sub, slices, exp }`) are also supported.
- **Managed Postgres capture triggers + `LISTEN/NOTIFY`:** `warpsync-server` installs and verifies hash-tracked statement-level triggers that record row changes into `sync_outbox` and `sync_settled_requests` inside your normal Postgres transactions, waking the server via `LISTEN warpsync_wakeup` (or `POST /internal/wakeup`). No logical replication slots or secondary bucket-storage database are required.
- **Typed SQLite + optimistic overlay:** Synced rows live in real typed SQLite tables (`TEXT`, `INTEGER`, `REAL`, `BOOLEAN`, `JSON_TEXT`, `BLOB`) with secondary indexes and optional `source_name` column aliasing. Co-located local tables and FTS5 indexes share the same database behind a SQLite authorizer (`execute_local`). Optimistic writes overlay the tables directly and reconcile atomically by `request_id`.
- **Modular binary channels & Yjs rooms (`warpsync-channels`, `warpsync-yjs`):** Optional config-enabled modules compiled into `warpsync-server` (or composed via `ServerBuilder` as a Rust library) multiplex zero-copy binary pub/sub channels (`EphemeralModule`) and `yrs`-backed Yjs rooms (`YjsModule`) over the same authenticated WebSocket, `slice_auth_sql`, and `/internal/revoke` lifecycle—with append-only Postgres deltas, background snapshot compaction, and a lightweight client provider in [packages/warpsync-yjs](packages/warpsync-yjs).

## Benchmarks

Head-to-head on PostgreSQL 18.6, Apple M1 Pro, 5,000 rows in a realistic 11-column `tasks` table with two composite indexes (full methodology and write-overhead trade-offs in [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):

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

Build from source or run the Docker image:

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

Prebuilt `.node` binaries for macOS (`arm64`, `x64`), Linux (`x64`, `arm64`), and Windows (`x64`) are bundled in the release tarball (`warpsync-node-<tag>.tgz`). To build locally from source:

```bash
cargo build --release -p warpsync-napi
```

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
  upsert('tasks', 't-new', { workspace_id: 'ws1', title: 'Ship v0.1.0', done: false }),
]);
```

### 3. Connect from iOS and Android (`WarpSyncFFI.xcframework` / Android JNI)

Release builds publish `WarpSyncFFI.xcframework.zip` (`aarch64-apple-ios`, `aarch64-apple-ios-sim`) with `warpsync_uniffi.swift`, and `WarpSyncAndroidJniLibs.zip` (`arm64-v8a`, `armeabi-v7a`, `x86_64`) with `warpsync_uniffi.kt`. See [docs/MOBILE.md](docs/MOBILE.md) and [bindings/swift/smoke_test.swift](bindings/swift/smoke_test.swift).

### 4. Attribute Writes from Your API Server (`@warpsync/server-sdk`)

Use the zero-dependency Node/TypeScript SDK in [packages/warpsync-server-sdk](packages/warpsync-server-sdk) to mint HS256 identity or capability tokens, tag Postgres transactions with `SET LOCAL warpsync.request_id` (`withRequestId`), and call `/internal/wakeup` or `/internal/revoke`.

## Development & Verification

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
(cd lean && lake build)
(cd packages/warpsync-server-sdk && npm test)
(cd packages/warpsync-yjs && npm test)
```

## Documentation

- [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md) — End-to-end walkthrough: server setup, Postgres triggers, `@warpsync/node`, reactive queries, optimistic writes, and offline mode.
- [docs/SLICES_AND_AUTH.md](docs/SLICES_AND_AUTH.md) — Slice modeling, `slice_auth_sql`, identity vs capability JWTs, warm unsubscribe vs `evictSlice`, and `/internal/revoke`.
- [docs/YJS_AND_TIPTAP.md](docs/YJS_AND_TIPTAP.md) — Server `warpsync-yjs`, `@warpsync/yjs`, TipTap collaboration, `SqliteYjsCache`, and offline editing.
- [docs/MOBILE.md](docs/MOBILE.md) — iOS (`WarpSyncFFI.xcframework` + UniFFI Swift) and Android (JNI + UniFFI Kotlin / Expo native module) integration.
- [docs/CONTRACT.md](docs/CONTRACT.md) — Protocol specification, slice lifecycle, projection, authorization, and guarantees.
- [docs/DEPLOY.md](docs/DEPLOY.md) — Production configuration, Postgres triggers, `slice_auth_sql`, environment variables, and operations.
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md) — Full benchmark results, hardware setup, and optimization notes.

## License

[MIT](LICENSE)

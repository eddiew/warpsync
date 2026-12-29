<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/warpsync-on-dark.svg">
    <img src="docs/assets/warpsync-on-light.svg" alt="WarpSync" width="286">
  </picture>
</h1>

<p align="center">
  <strong>Local-first Postgres-to-SQLite sync in Rust.</strong><br>
  Built for <a href="https://matter.work">Matter</a>. MIT-licensed.
</p>

<p align="center">
  <a href="https://github.com/eddiew/warpsync/releases/latest"><img src="https://img.shields.io/github/v/release/eddiew/warpsync?label=release&color=257de0" alt="Latest release"></a>
  <a href="https://www.npmjs.com/package/@warpsync/node"><img src="https://img.shields.io/npm/v/%40warpsync%2Fnode?label=npm&color=257de0" alt="@warpsync/node on npm"></a>
  <a href="https://crates.io/crates/warpsync-server"><img src="https://img.shields.io/crates/v/warpsync-server?label=crates.io&color=257de0" alt="warpsync-server on crates.io"></a>
  <a href="https://hub.docker.com/r/eddiew/warpsync"><img src="https://img.shields.io/docker/v/eddiew/warpsync?label=docker&sort=semver&color=257de0" alt="eddiew/warpsync on Docker Hub"></a>
  <a href="https://github.com/eddiew/warpsync/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/eddiew/warpsync/ci.yml?branch=main&label=ci" alt="CI status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/eddiew/warpsync?color=59636e" alt="MIT license"></a>
</p>

<p align="center">
  <img src="docs/assets/warpsync-demo.webp" alt="Matter desktop and iOS syncing boards and Yjs docs over WarpSync" width="100%">
</p>

## Why

Local-first apps feel fast because they read and write locally. WarpSync handles the sync layer cleanly:

- **Your existing Postgres.** Statement-level triggers + `sync_outbox`. No replication slots, no extra DB.
- **Real local SQLite.** Typed tables, secondary indexes, local FTS5, and offline optimistic writes.
- **One WebSocket.** Relational slices, Yjs/TipTap docs, and presence share one auth and `/internal/revoke` path.
- **Chaos-tested core.** Deterministic simulator (`warpsync-sim`) against real SQLite, concurrent Postgres 18 MVCC tests, and one Rust engine for Node, iOS, and Android.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <img src="docs/assets/architecture-light.svg" alt="WarpSync Architecture" width="100%">
  </picture>
</p>

## How It Works

- **Slices are pub/sub channels and the permission boundary.** Every slice has an ID like `workspace:ws1` or `item:doc-42`. Clients subscribe to the slices they need, `warpsync-server` checks access via `slice_auth_sql` (or JWT claims), and `/internal/revoke` immediately drops the subscription and wipes that slice's local rows.
- **Postgres → SQLite mapping from one schema.** Define tables, SQLite types, indexes, and slice rules once with [`@warpsync/schema`](packages/warpsync-schema) (or adapt existing Drizzle tables with `fromDrizzleTable`). It generates `warpsync.json` for `warpsync-server`, the client `SchemaDef` + `sliceTables` contract (for offline startup and safe rolling deploys), and inferred TypeScript row/mutation types.
- **Reads are local; writes go through your API.** Apps query local SQLite directly. For instant UI updates, clients apply an optimistic overlay with a `requestId` and send a normal request to your API server, which commits to Postgres inside `withRequestId`. When that committed diff arrives over the WebSocket, SQLite clears the overlay atomically.

## Benchmarks

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/benchmarks-dark.svg">
    <img src="docs/assets/benchmarks-light.svg" alt="WarpSync Benchmarks" width="100%">
  </picture>
</p>

Full methodology, `GROUP BY` numbers, Yjs flush I/O, and write-overhead trade-offs in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Quick Start

Run the server (see [docs/DEPLOY.md](docs/DEPLOY.md) for Docker, Cloud Run, and Fly.io):

```bash
docker run --rm -p 4040:4040 -v "$PWD/warpsync.json:/warpsync.json:ro" \
  eddiew/warpsync --config /warpsync.json
```

Or install the binary with `cargo install warpsync-server`.

Connect from Node.js / Electron (`npm install @warpsync/node`):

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

// Edits show up locally at once and wait in a queue that survives restarts.
await client.mutate({
  slice: 'workspace:ws1',
  ops: [upsert('tasks', 't-new', { workspace_id: 'ws1', title: 'Ship v0.3', done: false })],
  payload: { type: 'createTask', id: 't-new', title: 'Ship v0.3' },
});

// Your handler sends them to your API, once the slice has caught up with the server.
client.onSend(async ({ request_id, payload }) => {
  const res = await fetch('/api/commands', { method: 'POST', body: JSON.stringify({ request_id, ...payload }) });
  if (res.status >= 400 && res.status < 500) return 'rejected'; // rolled back locally
  if (!res.ok) return 'retry';
});
```

- **Schema & slices:** [`@warpsync/schema`](packages/warpsync-schema) — `defineTable`, `fromDrizzleTable`, `defineWarpSync`, `toServerConfig`, and typed `InferRow` / `upsert` / `patch`.
- **API server:** [`@warpsync/server-sdk`](packages/warpsync-server-sdk) — `signIdentityJwt`, `withRequestId`, `revokeSlice`, `revokeSubject`.
- **Rust:** [`warpsync-client`](https://crates.io/crates/warpsync-client) — the same engine as a crate.
- **iOS & Android:** [`WarpSyncFFI.xcframework` & Android JNI](docs/MOBILE.md).

## Docs

- [Getting Started](docs/GETTING_STARTED.md) — End-to-end setup, optimistic writes, and offline mode.
- [Slices and Auth](docs/SLICES_AND_AUTH.md) — Slice config, `slice_auth_sql`, eviction, and revocation.
- [Yjs and TipTap](docs/YJS_AND_TIPTAP.md) — Collaborative docs with `SqliteYjsCache`.
- [Mobile](docs/MOBILE.md) — iOS, Android, and Expo integration.
- [Contract](docs/CONTRACT.md) — Wire protocol and sync guarantees.
- [Deploy](docs/DEPLOY.md) — Production config, env vars, and hosting.
- [Benchmarks](docs/BENCHMARKS.md) — Full benchmark results.

## Development

```bash
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
(cd packages/warpsync-schema && npm test)
(cd packages/warpsync-server-sdk && npm test)
(cd packages/warpsync-yjs && npm test)
```

## Credits

WarpSync's Postgres-to-SQLite sync model was inspired by [PowerSync](https://www.powersync.com).

## License

[MIT](LICENSE)

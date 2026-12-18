# Getting Started

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/architecture-dark.svg">
    <img src="assets/architecture-light.svg" alt="WarpSync Architecture" width="100%">
  </picture>
</p>

## How WarpSync Works

1. **Slices = pub/sub channels + permissions.** Think of a slice (`workspace:ws1`, `item:doc-42`, `catalog:global`) as a durable pub/sub channel for a subset of Postgres rows. Clients subscribe and unsubscribe dynamically; `warpsync-server` authorizes each subscribe against `slice_auth_sql` (or JWT claims). Moving a row across slices emits a `delete` on the old slice and an `upsert` on the new one; revoking access sends `SliceRevoked` and wipes that slice's rows locally (preserving any row still owned by another active slice).
2. **Postgres → SQLite table mapping.** Server and client each own their half of the mapping:
   - **Server (`warpsync.json`):** Declares which Postgres tables, columns, SQL expressions, and `filter_sql` rows belong to each slice. Managed statement-level triggers capture committed changes into `sync_outbox` and emit rows under `target_table` (defaults to the Postgres table name; use it to rename or vertically split one Postgres table into multiple logical tables).
   - **Client (`SchemaDef`):** Declares the local typed SQLite tables (matching `target_table` 1:1), column types, secondary indexes, optional `source_name` column aliases (e.g. `snake_case` → `camelCase`), and `sliceTables`. Keeping this schema explicit on the client enables offline cold start (`openLocal`) and safe expand/contract rollouts where older clients ignore newly added server columns.
3. **Reads are local; writes stay in your API.** Clients read directly from local SQLite. To write, the client records an optimistic overlay tagged with a `requestId` and calls your normal API endpoint. Your API validates and commits to Postgres with `withRequestId`, triggers append the committed transaction to `sync_outbox`, `warpsync-server` streams it over WebSocket, and the client atomically settles the overlay.

## Install

```bash
npm install @warpsync/node @warpsync/server-sdk
```

Get `warpsync-server` from Docker Hub (`docker pull eddiew/warpsync`), crates.io (`cargo install warpsync-server`) or [Releases](https://github.com/eddiew/warpsync/releases). Or build locally:

```bash
cargo build --release -p warpsync-server --bin warpsync-server
cargo build --release -p warpsync-napi
```

## 1. Postgres Tables

```sql
CREATE TABLE workspace_members (
  workspace_id TEXT NOT NULL,
  user_id      TEXT NOT NULL,
  PRIMARY KEY (workspace_id, user_id)
);

CREATE TABLE tasks (
  id           TEXT PRIMARY KEY,
  workspace_id TEXT NOT NULL,
  title        TEXT NOT NULL,
  done         BOOLEAN NOT NULL DEFAULT false,
  priority     INTEGER NOT NULL DEFAULT 0,
  deleted_at   TIMESTAMPTZ
);
```

## 2. Run `warpsync-server`

`warpsync.json`:

```json
{
  "bind_addr": "127.0.0.1:4040",
  "auto_migrate": true,
  "auto_manage_triggers": true,
  "verify_triggers": true,
  "listen_notify": true,
  "notify_on_write": true,
  "outbox_retention_secs": 86400,
  "settled_request_retention_secs": 604800,
  "prefix_slices": {
    "workspace": [
      {
        "table": "tasks",
        "id_column": "id",
        "columns": ["id", "workspace_id", "title", "done", "priority"],
        "slice_column": "workspace_id",
        "filter_sql": "deleted_at IS NULL"
      }
    ]
  },
  "slice_auth_sql": {
    "workspace": "SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2"
  }
}
```

```bash
DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/app" \
WARPSYNC_JWT_SECRET="replace-with-strong-secret" \
WARPSYNC_INTERNAL_SECRET="replace-with-internal-secret" \
./target/release/warpsync-server --config warpsync.json
```

Startup creates `sync_outbox`, `sync_outbox_meta`, `sync_settled_requests`, `sync_trigger_meta`, and statement-level capture triggers. Check readiness with `curl http://127.0.0.1:4040/readyz`.

## 3. API Server (`@warpsync/server-sdk`)

Mint identity JWTs and tag Postgres write transactions with `withRequestId` (uses `SET LOCAL`, safe with PgBouncer/PlanetScale):

```ts
import { signIdentityJwt, withRequestId } from '@warpsync/server-sdk';

export function createSyncToken(userId: string): string {
  return signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
}

// Works with pg, postgres.js (sql.begin), and Drizzle (db.transaction).
export async function createTask(
  pool: import('pg').Pool,
  cmd: { requestId: string; id: string; workspaceId: string; title: string },
) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await withRequestId(client, cmd.requestId, async (tx) => {
      await tx.query(
        'INSERT INTO tasks (id, workspace_id, title, done, priority) VALUES ($1, $2, $3, false, 0)',
        [cmd.id, cmd.workspaceId, cmd.title],
      );
    });
    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}
```

Helpers: `suppressOutbox(tx)` mutes triggers during bulk backfills; `notifyWakeup(url, secret)` wakes the tailer when `notify_on_write: false`.

## 4. Client Queries (`@warpsync/node`)

Every synced table gets `id TEXT PRIMARY KEY NOT NULL` automatically.

```ts
import { WarpSyncClient, type SchemaDef } from '@warpsync/node';

const schema: SchemaDef = {
  tables: [
    {
      name: 'tasks',
      columns: [
        { name: 'workspace_id', col_type: 'Text', nullable: false },
        { name: 'title', col_type: 'Text', nullable: false },
        { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
        { name: 'priority', col_type: 'Integer', nullable: false, default_sql: '0' },
      ],
      indexes: [
        { name: 'idx_tasks_ws_done', columns: ['workspace_id', 'done'], unique: false },
      ],
    },
  ],
};

const client = await WarpSyncClient.connect({
  wsUrl: 'ws://127.0.0.1:4040/sync/ws',
  clientId: 'desktop-1',
  dbPath: './local.sqlite',
  token: createSyncToken('user-1'),
  slices: ['workspace:ws1'],
  schema,
  sliceTables: { workspace: ['tasks'] },
});

await client.waitSynced();

const openTasks = client.querySync<{ id: string; title: string }>(
  'SELECT id, title FROM tasks WHERE workspace_id = ? AND done = 0 ORDER BY priority DESC',
  ['ws1'],
);
```

- `col_type`: `'Text' | 'Integer' | 'Real' | 'Boolean' | 'Json' | 'Blob'` (optional `source_name` aliases Postgres columns).
- Queries: `querySync`, `query`, `queryAsync` (read pool), `queryRaw` (`{ columnNames, rows }`).

## 5. Reactive Subscriptions

```ts
const stopQuery = await client.subscribeQuery<{ id: string; title: string; done: number }>(
  'SELECT id, title, done FROM tasks WHERE workspace_id = ? ORDER BY id',
  ['ws1'],
  (rows) => renderBoard(rows),
  ['tasks'],
);

const stopTables = await client.subscribeTables(['tasks'], (tables) => {
  console.log('Changed:', tables);
});

const stopStatus = client.subscribeStatus((status) => {
  console.log(status.state, status.synced_slices, status.pending_mutations);
});
```

## 6. Optimistic Writes

```ts
import { randomUUID } from 'node:crypto';
import { upsert, patch, del } from '@warpsync/node';

const requestId = randomUUID();
const taskId = randomUUID();

await client.mutateOptimistic(requestId, 'workspace:ws1', [
  upsert('tasks', taskId, {
    workspace_id: 'ws1',
    title: 'Ship WarpSync docs',
    done: false,
    priority: 1,
  }),
]);

const res = await fetch('https://api.example.com/tasks', {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ requestId, id: taskId, workspaceId: 'ws1', title: 'Ship WarpSync docs' }),
});

// Roll back on 4xx. Keep pending on network errors so a retry can settle it.
if (res.status >= 400 && res.status < 500) {
  await client.rejectMutation(requestId);
}
```

When the committed transaction carrying `request_id` arrives (or a snapshot lists it in `settled_request_ids`), SQLite clears the overlay and rebases remaining in-flight writes atomically.

## 7. Offline Startup, Local Tables, and Transactions

```ts
const client = await WarpSyncClient.openLocal({
  dbPath: './local.sqlite',
  schema,
  sliceTables: { workspace: ['tasks'] },
  readPoolSize: 4,
});

const cached = client.querySync('SELECT id, title FROM tasks');

await client.connectSync({
  wsUrl: 'ws://127.0.0.1:4040/sync/ws',
  clientId: 'desktop-1',
  token: await fetchSyncToken(),
  slices: ['workspace:ws1'],
});

// Local-only tables & FTS5 (authorizer blocks writes to synced tables):
await client.executeLocalBatch(`
  CREATE TABLE IF NOT EXISTS local_drafts (id TEXT PRIMARY KEY, body TEXT NOT NULL);
  CREATE VIRTUAL TABLE IF NOT EXISTS task_search USING fts5(id, title);
`);

const wtx = await client.beginWriteTx();
try {
  await wtx.executeLocal('INSERT INTO local_drafts (id, body) VALUES (?, ?)', ['d1', 'Draft']);
  await wtx.commit();
} catch (err) {
  await wtx.rollback();
  throw err;
}

await client.disconnectSync();
await client.shutdown();
```

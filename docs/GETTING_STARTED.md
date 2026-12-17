# Getting Started

This guide walks through a full WarpSync setup: Postgres tables, `warpsync-server`, server-side write attribution with `@warpsync/server-sdk`, and a Node.js or Electron client with `@warpsync/node`.

## Install Packages

Download the server binary (or build with Docker/Cargo) and install the JS tarballs from the [GitHub Releases](https://github.com/eddiew/warpsync/releases) page:

```bash
# Client (Node.js / Electron, bundles prebuilt .node binaries for macOS, Linux, Windows)
npm install https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-node-v0.3.2.tgz

# API server helper (zero dependencies; works with pg, postgres.js, and Drizzle)
npm install https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-server-sdk-v0.3.2.tgz
```

Or build from a local checkout:

```bash
cargo build --release -p warpsync-server --bin warpsync-server
cargo build --release -p warpsync-napi
```

## 1. Create Your Postgres Tables

WarpSync syncs your existing Postgres tables. No logical replication slot or special column types are required.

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

## 2. Configure and Run `warpsync-server`

Create `warpsync.json`:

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

Start the server:

```bash
DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/app" \
WARPSYNC_JWT_SECRET="replace-with-strong-secret" \
WARPSYNC_INTERNAL_SECRET="replace-with-internal-secret" \
./target/release/warpsync-server --config warpsync.json
```

On startup:

- `auto_migrate: true` creates `sync_outbox`, `sync_outbox_meta`, `sync_settled_requests`, and `sync_trigger_meta`.
- `auto_manage_triggers: true` installs hash-tracked statement-level triggers on `tasks`. Any `INSERT`, `UPDATE`, or `DELETE` records ops in `sync_outbox` inside the same Postgres transaction and wakes `warpsync-server` via `NOTIFY warpsync_wakeup`.
- `verify_triggers: true` checks the installed trigger hash against your config and fails closed on mismatch.

Verify health:

```bash
curl http://127.0.0.1:4040/readyz
# {"status":"ready"}
```

## 3. Mint Tokens and Attribute Writes on Your API Server

Clients do not write directly through WarpSync. Your application API validates commands, commits them to Postgres, and tags the transaction with `requestId` using `@warpsync/server-sdk`.

```ts
import { signIdentityJwt, withRequestId } from '@warpsync/server-sdk';

// 1. Issue a short-lived identity-only JWT ({ sub, exp }; default TTL is 900s).
// warpsync-server runs slice_auth_sql on Subscribe to check workspace access.
export function createSyncToken(userId: string): string {
  return signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
}

// 2. Wrap your Postgres mutation in withRequestId so the capture trigger tags
//    the outbox row and sync_settled_requests with the client's requestId.
//    Works with pg, postgres.js (sql.begin), and Drizzle (db.transaction).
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

`withRequestId` calls `SELECT set_config('warpsync.request_id', $1, true)` (`SET LOCAL`), so Postgres resets it automatically on `COMMIT` or `ROLLBACK`. It is safe with PgBouncer and PlanetScale transaction pooling.

For bulk migrations or backfills that should not fill `sync_outbox`, call `suppressOutbox(tx)` inside the transaction. If you disable `notify_on_write` on a high-write cluster, call `notifyWakeup(serverUrl, internalSecret)` after commit.

## 4. Connect and Query from `@warpsync/node`

Declare your local SQLite schema. Every synced table automatically gets `id TEXT PRIMARY KEY NOT NULL`; list the remaining columns and secondary indexes.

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

// Synchronous, zero-thread-hop read against the local WAL file:
const openTasks = client.querySync<{ id: string; title: string }>(
  'SELECT id, title FROM tasks WHERE workspace_id = ? AND done = 0 ORDER BY priority DESC',
  ['ws1'],
);
```

Supported `col_type` values are `'Text'`, `'Integer'`, `'Real'`, `'Boolean'`, `'Json'`, and `'Blob'`. Add `source_name` (or `sourceName`) on a `ColumnDef` if your local SQLite column name differs from the Postgres column name (for example `snake_case` → `camelCase`).

Query methods on `WarpSyncClient`:

- `querySync(sql, params?)` — synchronous read on the direct WAL reader (requires a file-backed `dbPath`).
- `query(sql, params?)` — uses the direct WAL reader when available; falls back to the async SQLite actor for `:memory:` databases.
- `queryAsync(sql, params?)` — runs on the background WAL read pool so large queries do not block the JS event loop.
- `queryRaw(sql, params?)` — returns `{ columnNames, rows }` with raw SQLite scalars.

## 5. Reactive Queries and Status

Subscribe to a SQL query to receive the initial result immediately and new results whenever a watched table changes:

```ts
const stopQuery = await client.subscribeQuery<{ id: string; title: string; done: number }>(
  'SELECT id, title, done FROM tasks WHERE workspace_id = ? ORDER BY id',
  ['ws1'],
  (rows) => {
    renderBoard(rows);
  },
  ['tasks'],
);

// Or listen for batched dirty-table notifications across snapshots, deltas, and local writes:
const stopTables = await client.subscribeTables(['tasks'], (changedTables) => {
  console.log('Dirty tables:', changedTables);
});

// Observe connection and sync state transitions without polling:
const stopStatus = client.subscribeStatus((status) => {
  console.log(status.state, status.synced_slices, status.pending_mutations);
});
```

## 6. Optimistic Mutations and Reconciliation

Apply the local write first with a unique `requestId`, then send the same `requestId` to your API server:

```ts
import { randomUUID } from 'node:crypto';
import { upsert, patch, del } from '@warpsync/node';

const requestId = randomUUID();
const taskId = randomUUID();

// 1. Overlay immediately in SQLite (<0.2 ms p50); reactive queries fire right away.
await client.mutateOptimistic(requestId, 'workspace:ws1', [
  upsert('tasks', taskId, {
    workspace_id: 'ws1',
    title: 'Ship WarpSync docs',
    done: false,
    priority: 1,
  }),
]);

// 2. Submit to your API server with the same requestId.
const res = await fetch('https://api.example.com/tasks', {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ requestId, id: taskId, workspaceId: 'ws1', title: 'Ship WarpSync docs' }),
});

// 3. On permanent server rejection (e.g. 4xx validation or permission error),
//    roll back only this mutation cleanly. Keep it pending if offline so a
//    queued retry can settle it later.
if (res.status >= 400 && res.status < 500) {
  await client.rejectMutation(requestId);
}
```

When the server commits inside `withRequestId(tx, requestId, ...)`, WarpSync streams the transaction carrying `request_id` back over the WebSocket. The client applies the authoritative rows, clears `_sync_pending[requestId]`, and rebases any other still-in-flight mutations in a single atomic SQLite transaction.

If the client was offline and later resyncs via a fresh snapshot, `SnapshotEnd` includes `settled_request_ids` from `sync_settled_requests`, clearing settled optimistic writes without losing unsent ones.

Use `patch('tasks', taskId, { done: true })` for partial field updates and `del('tasks', taskId)` for optimistic deletes.

## 7. Offline-First Startup, Local Tables, and Transactions

To open local SQLite immediately on app launch before auth or network completes, use `openLocal` and attach sync later:

```ts
const client = await WarpSyncClient.openLocal({
  dbPath: './local.sqlite',
  schema,
  sliceTables: { workspace: ['tasks'] },
  readPoolSize: 4,
});

// Reads, reactive queries, and local writes work immediately while offline.
const cached = client.querySync('SELECT id, title FROM tasks');

// Attach live WebSocket sync once the user is authenticated or online:
await client.connectSync({
  wsUrl: 'ws://127.0.0.1:4040/sync/ws',
  clientId: 'desktop-1',
  token: await fetchSyncToken(),
  slices: ['workspace:ws1'],
});

// Pause only the WebSocket while keeping local SQLite open:
await client.disconnectSync();
```

### Co-Located Local Tables and FTS5

Store device-local caches, preferences, or FTS5 search indexes in the same SQLite database via `executeLocal`, `executeLocalBatch`, and `executeLocalMany`. A SQLite authorizer blocks direct SQL writes to synced tables and `_sync_*` metadata while allowing local tables and FTS5:

```ts
await client.executeLocalBatch(`
  CREATE TABLE IF NOT EXISTS local_drafts (id TEXT PRIMARY KEY, body TEXT NOT NULL);
  CREATE VIRTUAL TABLE IF NOT EXISTS task_search USING fts5(id, title);
`);

await client.executeLocal(
  'INSERT OR REPLACE INTO local_drafts (id, body) VALUES (?, ?)',
  ['draft-1', 'Offline draft'],
);
```

For multi-statement atomic writes or snapshot-isolated multi-query reads, use interactive transactions:

```ts
const wtx = await client.beginWriteTx();
try {
  await wtx.executeLocal('INSERT INTO local_drafts (id, body) VALUES (?, ?)', ['d2', 'Hello']);
  await wtx.commit();
} catch (err) {
  await wtx.rollback();
  throw err;
}

const rtx = await client.beginReadTx();
try {
  const counts = await rtx.query('SELECT COUNT(*) AS n FROM tasks');
  const drafts = await rtx.query('SELECT COUNT(*) AS n FROM local_drafts');
} finally {
  await rtx.finish();
}
```

When shutting down, call `await client.shutdown()` to abort subscriptions and close SQLite cleanly.

## Next Steps

- [Slices and Authorization](SLICES_AND_AUTH.md) — slice design, `slice_auth_sql`, warm unsubscribe vs eviction, and `/internal/revoke`.
- [Yjs and TipTap](YJS_AND_TIPTAP.md) — collaborative rich text over the same WebSocket with `SqliteYjsCache`.
- [Mobile Integration](MOBILE.md) — iOS (`WarpSyncFFI.xcframework`) and Android JNI bindings.
- [Deploying WarpSync Server](DEPLOY.md) — Docker, Cloud Run, Fly.io, retention, and metrics.

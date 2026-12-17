# Getting Started

This guide sets up `warpsync-server` on Postgres, connects a Node.js or Electron client (`@warpsync/node`), and reconciles optimistic writes from your API server (`@warpsync/server-sdk`).

## Install

Install the JS tarballs from [GitHub Releases](https://github.com/eddiew/warpsync/releases):

```bash
npm install https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-node-v0.3.2.tgz
npm install https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-server-sdk-v0.3.2.tgz
```

Download the `warpsync-server` binary from Releases, run the `Dockerfile`, or build locally:

```bash
cargo build --release -p warpsync-server --bin warpsync-server
cargo build --release -p warpsync-napi
```

## 1. Postgres Tables

WarpSync uses your existing tables. No replication slots are required.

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

On startup, `warpsync-server` creates its outbox tables (`sync_outbox`, `sync_outbox_meta`, `sync_settled_requests`, `sync_trigger_meta`) and installs statement-level capture triggers on `tasks`. Check readiness:

```bash
curl http://127.0.0.1:4040/readyz
# {"status":"ready"}
```

## 3. Auth Tokens and API Writes (`@warpsync/server-sdk`)

Your API server validates writes, commits them to Postgres, and tags the transaction with `requestId` so clients can clear optimistic overlays.

```ts
import { signIdentityJwt, withRequestId } from '@warpsync/server-sdk';

// Identity-only JWT ({ sub, exp }; default TTL is 900s).
export function createSyncToken(userId: string): string {
  return signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
}

// Wrap Postgres mutations in withRequestId (works with pg, postgres.js, and Drizzle).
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

`withRequestId` uses `SET LOCAL` (`set_config(..., true)`), so it resets on commit or rollback and works with PgBouncer and PlanetScale transaction pooling.

Use `suppressOutbox(tx)` to mute triggers during bulk backfills, and `notifyWakeup(serverUrl, internalSecret)` if you set `notify_on_write: false`.

## 4. Connect and Query (`@warpsync/node`)

Every synced table gets `id TEXT PRIMARY KEY NOT NULL` automatically. Declare the rest of the columns and indexes:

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

- `col_type`: `'Text'`, `'Integer'`, `'Real'`, `'Boolean'`, `'Json'`, or `'Blob'`. Set `source_name` (or `sourceName`) to alias a Postgres column name locally.
- Reads: `querySync` (direct WAL reader, file-backed DBs), `query` (WAL reader or actor fallback), `queryAsync` (background read pool), `queryRaw` (`{ columnNames, rows }`).

## 5. Reactive Queries and Status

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

Write locally with a unique `requestId`, then send the same `requestId` to your API:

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

// Roll back on permanent 4xx errors. Leave pending on network errors so a retry can settle it.
if (res.status >= 400 && res.status < 500) {
  await client.rejectMutation(requestId);
}
```

When the committed transaction arrives carrying `request_id` (or a snapshot lists it in `settled_request_ids`), SQLite applies the server rows, drops the pending entry, and rebases any other in-flight mutations in one transaction.

Use `patch('tasks', id, fields)` for partial updates and `del('tasks', id)` for deletes.

## 7. Offline Startup, Local Tables, and Transactions

Open SQLite immediately on launch with `openLocal`, then attach sync once auth and network are ready:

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

// Stop sync while keeping SQLite open:
await client.disconnectSync();
```

Use `executeLocal`, `executeLocalBatch`, and `executeLocalMany` for device-local tables and FTS5 indexes in the same database. A SQLite authorizer blocks direct writes to synced tables and `_sync_*` metadata.

```ts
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

const rtx = await client.beginReadTx();
try {
  const counts = await rtx.query('SELECT COUNT(*) AS n FROM tasks');
} finally {
  await rtx.finish();
}

await client.shutdown();
```

## Next

- [Slices and Auth](SLICES_AND_AUTH.md)
- [Yjs and TipTap](YJS_AND_TIPTAP.md)
- [Mobile](MOBILE.md)
- [Deploy](DEPLOY.md)

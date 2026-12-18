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
3. **Reads are local; writes stay in your API.** Clients read directly from local SQLite. To write, the client applies the edit locally, tagged with a `requestId`, and queues it; your send handler calls your normal API endpoint. Your API validates and commits to Postgres with `withRequestId`, triggers append the committed transaction to `sync_outbox`, `warpsync-server` streams it over WebSocket, and the client atomically settles the overlay.

## Install

```bash
npm install @warpsync/schema @warpsync/node @warpsync/server-sdk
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

## 2. Declare Your Schema and Slices Once (`@warpsync/schema`)

Define synced tables, local SQLite types/indexes, and slice rules once in a shared file (`sync-schema.ts`). This generates `warpsync.json`, the client `SchemaDef` + `sliceTables`, and TypeScript row/mutation types:

```ts
import { col, defineTable, defineWarpSync, type InferRow } from '@warpsync/schema';

const tasks = defineTable({
  table: 'tasks',
  columns: {
    workspaceId: col.text().from('workspace_id'),
    title: col.text(),
    done: col.boolean().default('0'),
    priority: col.integer().default('0'),
  },
  indexes: [
    { name: 'idx_tasks_ws_done', columns: ['workspaceId', 'done'] },
  ],
});

export const sync = defineWarpSync({
  tables: { tasks },
  slices: {
    workspace: {
      authSql: 'SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2',
      tables: [
        { table: 'tasks', sliceColumn: 'workspace_id', filterSql: 'deleted_at IS NULL' },
      ],
    },
  },
});

export type TaskRow = InferRow<typeof sync, 'tasks'>;
```

*(Already using Drizzle? Pass your `pgTable` directly to `fromDrizzleTable(tasksTable, { omit: ['deletedAt'], indexes: [...] })` with zero runtime dependency on `drizzle-orm`.)*

Write `warpsync.json` from that same definition:

```ts
import fs from 'node:fs';
import { sync } from './sync-schema';

fs.writeFileSync(
  'warpsync.json',
  JSON.stringify(
    sync.toServerConfig({
      bindAddr: '127.0.0.1:4040',
      outboxRetentionSecs: 86400,
      settledRequestRetentionSecs: 604800,
    }),
    null,
    2,
  ),
);
```

Then start `warpsync-server`:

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

Every synced table gets `id TEXT PRIMARY KEY NOT NULL` automatically. Pass `sync.schema` and `sync.sliceTables` directly from your shared definition:

```ts
import { WarpSyncClient } from '@warpsync/node';
import { sync, type TaskRow } from './sync-schema';

const client = await WarpSyncClient.connect({
  wsUrl: 'ws://127.0.0.1:4040/sync/ws',
  clientId: 'desktop-1',
  dbPath: './local.sqlite',
  token: createSyncToken('user-1'),
  slices: [sync.sliceId('workspace', 'ws1')],
  schema: sync.schema,
  sliceTables: sync.sliceTables,
});

await client.waitSynced();

const openTasks = client.querySync<Pick<TaskRow, 'id' | 'title'>>(
  'SELECT id, title FROM tasks WHERE workspaceId = ? AND done = 0 ORDER BY priority DESC',
  ['ws1'],
);
```

- `col.*`: `text()`, `integer()`, `real()`, `boolean()`, `json<T>()`, `blob()`, plus `.nullable()`, `.default(sql)`, `.from(pgCol)`, `.expr(pgSql)`, and `.ts<U>()`.
- Queries: `querySync`, `query`, `queryAsync` (read pool), `queryRaw` (`{ columnNames, rows }`).

## 5. Reactive Subscriptions

```ts
const stopQuery = await client.subscribeQuery<Pick<TaskRow, 'id' | 'title' | 'done'>>(
  'SELECT id, title, done FROM tasks WHERE workspaceId = ? ORDER BY id',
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

### Typed Queries with Kysely & React `useQuery`

For compile-time SQL checking across joins, projections, and automatic `watchedTables` extraction, use `@warpsync/schema/kysely` with `kysely` (optional peer dependency):

```ts
import { Kysely, SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler } from 'kysely';
import { createQueryClient, createWarpSyncDialect } from '@warpsync/schema/kysely';
import { sync, type InferDecodedDatabase } from './sync-schema';

const db = new Kysely<InferDecodedDatabase<typeof sync>>({
  dialect: createWarpSyncDialect(client, {
    kysely: { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler },
    sync,
    decode: true, // optional: converts SQLite 0/1 -> boolean and JSON text -> object
  }),
});

const qc = createQueryClient(client, { sync, decode: true });
const q = db
  .selectFrom('tasks')
  .select(['id', 'title', 'done'])
  .where('workspaceId', '=', 'ws1')
  .orderBy('priority', 'desc');

const initial = qc.querySync(q); // { id: string; title: string; done: boolean }[]
const stop = await qc.subscribe(q, (rows) => renderBoard(rows)); // watchedTables: ['tasks'] automatic
```

In React, `querySync` gives zero-flicker initial state on first render and `subscribe` keeps it live:

```tsx
import { useEffect, useRef, useState } from 'react';
import type { CompilableKyselyQuery, KyselyOutput } from '@warpsync/schema/kysely';

export function useQuery<Q extends CompilableKyselyQuery<any>>(
  qb: Q,
): Array<KyselyOutput<Q>> {
  const compiled = qb.compile();
  const key = `${compiled.sql}\0${JSON.stringify(compiled.parameters)}`;
  const [rows, setRows] = useState(() => qc.querySync(compiled));
  const lastKey = useRef(key);

  useEffect(() => {
    if (lastKey.current !== key) {
      lastKey.current = key;
      setRows(qc.querySync(compiled));
    }
    let active = true;
    const stopPromise = qc.subscribe(compiled, (next) => {
      if (active) setRows(next);
    });
    return () => {
      active = false;
      void stopPromise.then((stop) => stop());
    };
  }, [key]);

  return rows;
}
```

## 6. Writes

A write has two halves. `mutate` applies the edit to local SQLite at once and puts it in a queue. Your `onSend` handler takes edits from the queue and sends them to your API.

Register the handler once, at startup:

```ts
client.onSend(async (mutation) => {
  const res = await fetch('https://api.example.com/commands', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ requestId: mutation.request_id, ...mutation.payload }),
  });
  if (res.status >= 400 && res.status < 500) return 'rejected'; // rolled back locally
  if (!res.ok) return 'retry'; // tried again later; so is a thrown network error
});
```

Then make edits anywhere:

```ts
import { randomUUID } from 'node:crypto';
import { sync } from './sync-schema';

const taskId = randomUUID();

await client.mutate({
  slice: sync.sliceId('workspace', 'ws1'),
  ops: [
    sync.upsert('tasks', taskId, {
      workspaceId: 'ws1',
      title: 'Ship WarpSync docs',
      done: false,
      priority: 1,
    }),
  ],
  payload: { type: 'createTask', id: taskId, workspaceId: 'ws1', title: 'Ship WarpSync docs' },
});
```

`ops` is what the user sees now. `payload` is what your API needs. `mutate` returns the request ID.

What the queue does:

- **It survives restarts.** Edits made offline are sent when the app is next online.
- **It waits for the slice to catch up.** An edit is handed to `onSend` only while its slice is connected and has every change the server had. A slice that is behind does not hold back the others.
- **It sends one edit at a time, oldest first.** Failed sends are retried, from half a second apart up to thirty.
- **It may send an edit twice** if the app quits mid-send. Have your API treat a repeated `requestId` as already done.

An accepted edit stays visible until the committed transaction carrying its `request_id` syncs back (or a snapshot lists it in `settled_request_ids`). So the API must commit with `withRequestId`. `client.pendingMutations()` lists what has not settled.

### Conflicts

Two people can edit the same row while one of them is offline. WarpSync does not pick a winner. It gives your handler what it needs to decide, and your API has the final say.

Each mutation carries `before`: for each op, the values the user saw for the fields that op changes. The handler also gets `current`: the server's values for the same fields now. If they differ, someone else changed the row in the meantime.

```ts
client.onSend(async (mutation) => {
  const stale =
    mutation.current && JSON.stringify(mutation.current) !== JSON.stringify(mutation.before);
  if (stale && mutation.payload.type === 'renameTask') return 'rejected'; // keep their edit
  // ...send as above, passing mutation.before along
});
```

That check saves a round trip, but it cannot be the last word: two devices can both be caught up and send at the same moment. Close the gap in the API with the same `before` values:

```sql
UPDATE tasks SET title = $new WHERE id = $id AND title = $before;
-- zero rows updated: someone got there first. Answer 409 and the edit is rolled back.
```

Without such a check, the last write to reach Postgres wins.

`current` is `null` when an earlier edit still in the queue touches the same row, since the server's copy cannot include that edit yet. Field names in `before` and `current` are the local column names.

`mutateOptimistic(requestId, slice, ops)` and `rejectMutation(requestId)` still work if you would rather send writes yourself. If an `onSend` handler is registered, those edits reach it too, with a `null` payload; return nothing for them.

## 7. Offline Startup, Local Tables, and Transactions

```ts
const client = await WarpSyncClient.openLocal({
  dbPath: './local.sqlite',
  schema: sync.schema,
  sliceTables: sync.sliceTables,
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

# `@warpsync/schema`

Zero-dependency declarative schema, slice, and typed mutation builder for [WarpSync](https://github.com/eddiew/warpsync).

Define your synced tables and slices once in TypeScript (universal — runs in Node, Electron, browsers, and React Native) and derive:

1. **`sync.toServerConfig()`** — complete `warpsync.json` for `warpsync-server`
2. **`sync.schema` & `sync.sliceTables`** — client SQLite `SchemaDef` and slice ownership map
3. **`sync.sliceId(...)`** — validated slice ID builder
4. **`sync.upsert` / `sync.patch` / `sync.del`** — type-checked optimistic mutation ops (plus `wireUpsert` / `wirePatch` for manual server outbox writes)
5. **`InferRow` / `InferWriteRow` / `InferSliceName`** — compile-time TypeScript types

## Example

```ts
import { col, defineTable, defineWarpSync, type InferRow } from '@warpsync/schema';

const tasks = defineTable({
  table: 'tasks',
  columns: {
    workspaceId: col.text().from('workspace_id'),
    title: col.text(),
    done: col.boolean().default('0'),
    priority: col.integer().default('0'),
    meta: col.json<{ tags: string[] }>().nullable(),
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

## Drizzle Adapter

If your Postgres tables are already defined with Drizzle (`pgTable`), pass them to `fromDrizzleTable` without adding any runtime dependency on `drizzle-orm` (including automatic composite `primaryKey(...)` detection and `$inferSelect` TypeScript inference):

```ts
import { fromDrizzleTable } from '@warpsync/schema';
import { tasksTable } from './db/schema';

const tasks = fromDrizzleTable(tasksTable, {
  omit: ['deletedAt'],
  indexes: [{ name: 'idx_tasks_ws_done', columns: ['workspaceId', 'done'] }],
});
```

## Subsets & Channels / Yjs

Use `sync.subset(['tasks'])` to build a narrowed schema and `warpsync.json` for focused tests, and pass typed `channels` / `yjs` configs directly into `sync.toServerConfig({ channels, yjs })`.

## Typed Local Queries (`@warpsync/schema/kysely`)

Pair `InferDecodedDatabase<typeof sync>` (keyed by SQLite `targetTable` names) with `kysely` for typed `SELECT` / `JOIN` / `GROUP BY` queries, synchronous 60 µs reads, automatic `watchedTables` extraction from the Kysely AST, and optional `Boolean`/`Json` decoding:

```ts
import { Kysely, SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler } from 'kysely';
import { createQueryClient, createWarpSyncDialect } from '@warpsync/schema/kysely';
import { sync, type InferDecodedDatabase } from './sync-schema';

const db = new Kysely<InferDecodedDatabase<typeof sync>>({
  dialect: createWarpSyncDialect(client, {
    kysely: { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler },
    sync,
    decode: true,
  }),
});

const qc = createQueryClient(client, { sync, decode: true });

const openTasksQuery = db
  .selectFrom('tasks')
  .select(['id', 'title', 'done', 'meta'])
  .where('workspaceId', '=', 'ws1')
  .where('done', '=', false)
  .orderBy('priority', 'desc');

// Synchronous direct WAL read: { id: string; title: string; done: boolean; meta: ... }[]
const initial = qc.querySync(openTasksQuery);

// Reactive subscription (watchedTables: ['tasks'] extracted automatically from the AST)
const stop = await qc.subscribe(openTasksQuery, (rows) => renderBoard(rows));
```

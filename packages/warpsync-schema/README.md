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

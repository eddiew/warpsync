import {
  col,
  defineTable,
  defineWarpSync,
  fromDrizzleTable,
  type DrizzleTableLike,
  type InferDatabase,
  type InferDecodedDatabase,
  type InferDecodedRow,
  type InferPatchRow,
  type InferRow,
  type InferRows,
  type InferSliceName,
  type InferWriteRow,
} from './index.js';
import {
  createQueryClient,
  createWarpSyncDialect,
  type CompilableKyselyQuery,
  type WarpSyncQueryClientLike,
} from './kysely.js';
import type { SchemaDef as NodeSchemaDef } from '../../bindings/node/index.js';

const tasks = defineTable({
  table: 'tasks',
  columns: {
    workspaceId: col.text().from('workspace_id'),
    title: col.text(),
    done: col.boolean().default('0'),
    priority: col.integer().default('0'),
    status: col.text().ts<'todo' | 'doing' | 'done'>().default("'todo'"),
    meta: col.json<{ tags: string[] }>().nullable(),
  },
  indexes: [
    { name: 'idx_tasks_ws_done', columns: ['workspaceId', 'done'] },
    { name: 'idx_tasks_id', columns: ['id'], unique: true },
  ],
});

const itemContents = defineTable({
  table: 'items',
  targetTable: 'item_contents',
  columns: {
    body: col.text(),
  },
});

const sync = defineWarpSync({
  tables: { tasks, itemContents },
  slices: {
    workspace: {
      authSql: 'SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2',
      tables: [{ table: 'tasks', sliceColumn: 'workspace_id' }],
    },
    'catalog:global': {
      authSql: 'SELECT true',
      tables: [{ table: 'itemContents' }],
    },
  },
});

// Verify inferred SQLite read row type
type TaskRow = InferRow<typeof sync, 'tasks'>;
const row: TaskRow = {
  id: 't1',
  workspaceId: 'ws1',
  title: 'Hello',
  done: 0,
  priority: 1,
  status: 'todo',
  meta: '{"tags":["a"]}',
};
const nullableMetaRow: TaskRow = {
  ...row,
  meta: null,
};
void nullableMetaRow;

// @ts-expect-error invalid status literal union
const badStatus: TaskRow['status'] = 'archived';
void badStatus;

// Verify InferRows & InferSliceName
type AllRows = InferRows<typeof sync>;
const contentRow: AllRows['itemContents'] = { id: 'i1', body: 'hi' };
void contentRow;

const validSliceName: InferSliceName<typeof sync> = 'workspace';
const validExactSliceName: InferSliceName<typeof sync> = 'catalog:global';
void validSliceName;
void validExactSliceName;

// Verify InferWriteRow: required fields vs defaulted/nullable optional fields
type TaskWrite = InferWriteRow<typeof sync, 'tasks'>;
const minimalWrite: TaskWrite = {
  workspaceId: 'ws1',
  title: 'Only required fields',
};
void minimalWrite;

// @ts-expect-error missing required `title`
const missingTitle: TaskWrite = { workspaceId: 'ws1' };
void missingTitle;

// Verify typed mutation builders
sync.upsert('tasks', 't1', {
  workspaceId: 'ws1',
  title: 'Ship',
  done: true,
  meta: { tags: ['v1'] },
});

sync.patch('tasks', 't1', {
  done: false,
  status: 'done',
});

sync.del('itemContents', 'i1');

// @ts-expect-error unknown table key
sync.del('nonexistent', 'id1');

// @ts-expect-error unknown column key
sync.patch('tasks', 't1', { unknownCol: 'nope' });

// Verify typed sliceId builder
const s1: `workspace:${string}` = sync.sliceId('workspace', 'ws1');
const s2: 'catalog:global' = sync.sliceId('catalog:global');
void s1;
void s2;

// @ts-expect-error prefix slice requires suffix part
sync.sliceId('workspace');

// @ts-expect-error exact slice takes no suffix parts
sync.sliceId('catalog:global', 'extra');

// Verify InferPatchRow
type TaskPatch = InferPatchRow<typeof sync, 'tasks'>;
const patchVal: TaskPatch = { priority: 2 };
void patchVal;

// Verify SchemaDef & sliceTables compatibility with @warpsync/node + subset() + typed channels/yjs
const nodeSchema: NodeSchemaDef = sync.schema;
const nodeSliceTables: Record<string, string[]> = sync.sliceTables;
const serverCfg = sync.toServerConfig({
  bindAddr: '127.0.0.1:4040',
  channels: {
    enabled: true,
    auth_aliases: { doc: 'item' },
    ephemeral_prefixes: ['presence'],
  },
  yjs: {
    enabled: true,
    prefixes: ['doc'],
    flush_interval_ms: 300,
    compact_after_updates: 64,
    channel_sync_max_bytes: 2 * 1024 * 1024,
    channel_sync_max_check_channels: 64,
  },
});
const sub = sync.subset(['tasks']);
sub.del('tasks', 't1');
const subSlice: `workspace:${string}` = sub.sliceId('workspace', 'ws1');
void subSlice;
// @ts-expect-error itemContents was excluded from subset
sub.del('itemContents', 'i1');
// @ts-expect-error unknown slice key still rejected on subset
sub.sliceId('unknown_slice', 'x');
void nodeSchema;
void nodeSliceTables;
void serverCfg;

// Verify compile-time sliceColumn checking against Postgres wire columns
defineWarpSync({
  tables: { tasks, itemContents },
  slices: {
    workspace: {
      tables: [
        // @ts-expect-error typo in Postgres sliceColumn name
        { table: 'tasks', sliceColumn: 'workspce_id' },
      ],
    },
  },
});

defineWarpSync({
  tables: { tasks, itemContents },
  slices: {
    workspace: {
      tables: [
        // @ts-expect-error camelCase local SQLite name is not the Postgres column name (`workspace_id`)
        { table: 'tasks', sliceColumn: 'workspaceId' },
      ],
    },
  },
});

const unsyncedSliceTable = defineTable({
  table: 'messages',
  pgSliceColumns: ['workspace_id'],
  columns: {
    body: col.text(),
  },
});
defineWarpSync({
  tables: { unsyncedSliceTable },
  slices: {
    workspace: {
      tables: [{ table: 'unsyncedSliceTable', sliceColumn: 'workspace_id' }],
    },
  },
});

// Verify Drizzle structural type inference via $inferSelect + _.columns Postgres names
declare const drizzleNotes: DrizzleTableLike<
  {
    id: string;
    workspaceId: string;
    title: string;
    pinned: boolean;
    tags: { list: string[] } | null;
    createdAt: Date;
    deletedAt: Date | null;
  },
  {
    id: { readonly _: { readonly name: 'id' } };
    workspaceId: { readonly _: { readonly name: 'workspace_id' } };
    title: { readonly _: { readonly name: 'title' } };
    pinned: { readonly _: { readonly name: 'pinned' } };
    tags: { readonly _: { readonly name: 'tags' } };
    createdAt: { readonly _: { readonly name: 'created_at' } };
    deletedAt: { readonly _: { readonly name: 'deleted_at' } };
  }
>;
const notes = fromDrizzleTable(drizzleNotes, {
  omit: ['deletedAt', 'workspaceId'],
  extraColumns: {
    preview: col.text().nullable(),
  },
});
const drizzleSync = defineWarpSync({
  tables: { notes },
  slices: {
    workspace: { tables: [{ table: 'notes', sliceColumn: 'workspace_id' }] },
  },
});
defineWarpSync({
  tables: { notes },
  slices: {
    // @ts-expect-error bogus_col is not a Postgres column on drizzleNotes
    workspace: { tables: [{ table: 'notes', sliceColumn: 'bogus_col' }] },
  },
});
type NoteRow = InferRow<typeof drizzleSync, 'notes'>;
const noteRow: NoteRow = {
  id: 'n1',
  title: 'Hi',
  pinned: 1,
  tags: '{"list":["a"]}',
  createdAt: 1700000000000,
  preview: null,
};
void noteRow;

// @ts-expect-error deletedAt was omitted
const badNote: NoteRow = { ...noteRow, deletedAt: null };
void badNote;

// Verify InferDatabase / InferDecodedDatabase (keyed by SQLite targetTable name) & kysely subpath types
type RawDb = InferDatabase<typeof sync>;
type DecodedDb = InferDecodedDatabase<typeof sync>;
type DecodedTask = InferDecodedRow<typeof sync, 'tasks'>;

const rawDbContent: RawDb['item_contents'] = { id: 'i1', body: 'hi' };
const decodedDbTask: DecodedDb['tasks'] = {
  id: 't1',
  workspaceId: 'ws1',
  title: 'Hello',
  done: true,
  priority: 1,
  status: 'todo',
  meta: { tags: ['a'] },
};
const decodedTaskCheck: DecodedTask = decodedDbTask;
void rawDbContent;
void decodedTaskCheck;

// @ts-expect-error decoded `done` is boolean, not number
const badDecodedDone: DecodedDb['tasks']['done'] = 1;
void badDecodedDone;

declare const fakeWsClient: WarpSyncQueryClientLike;
declare const fakeKyselyQuery: CompilableKyselyQuery<{ id: string; title: string; done: boolean }>;
const qc = createQueryClient(fakeWsClient, { sync, decode: true });
const syncOut: Array<{ id: string; title: string; done: boolean }> = qc.querySync(fakeKyselyQuery);
void syncOut;
void createWarpSyncDialect;

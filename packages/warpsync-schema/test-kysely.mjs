import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';

import { col, defineTable, defineWarpSync } from './index.mjs';
import {
  createQueryClient,
  createQueryDecoder,
  createWarpSyncDialect,
  extractWatchedTables,
  query,
  queryAsync,
  querySync,
  subscribe,
} from './kysely.mjs';

const require = createRequire(import.meta.url);
const cjs = require('./kysely.cjs');

function makeFixtureSchema() {
  const tasks = defineTable({
    table: 'tasks',
    columns: {
      workspaceId: col.text().from('workspace_id'),
      title: col.text(),
      done: col.boolean().default('0'),
      priority: col.integer().default('0'),
      meta: col.json().nullable(),
    },
  });
  const itemContents = defineTable({
    table: 'items',
    targetTable: 'item_contents',
    columns: {
      body: col.text(),
      archived: col.boolean().default('0'),
    },
  });
  return defineWarpSync({
    tables: { tasks, itemContents },
    slices: {
      workspace: { tables: [{ table: 'tasks', sliceColumn: 'workspace_id' }] },
      item: { tables: [{ table: 'itemContents', sliceColumn: 'id' }] },
    },
  });
}

function tableNode(name) {
  return {
    kind: 'TableNode',
    table: {
      kind: 'SchemableIdentifierNode',
      identifier: { kind: 'IdentifierNode', name },
    },
  };
}

function colRef(colName, tableAlias) {
  return {
    kind: 'ReferenceNode',
    ...(tableAlias ? { table: tableNode(tableAlias) } : {}),
    column: { kind: 'ColumnNode', column: { kind: 'IdentifierNode', name: colName } },
  };
}

test('CJS and ESM kysely subpath exports match identically', () => {
  assert.deepEqual(
    Object.keys(cjs).sort(),
    [
      'createQueryClient',
      'createQueryDecoder',
      'createWarpSyncDialect',
      'extractWatchedTables',
      'query',
      'queryAsync',
      'querySync',
      'subscribe',
    ],
  );
  assert.equal(cjs.extractWatchedTables, extractWatchedTables);
  assert.equal(cjs.createQueryClient, createQueryClient);
  assert.equal(cjs.createWarpSyncDialect, createWarpSyncDialect);
});

test('extractWatchedTables handles FROM, JOIN aliases, WITH CTEs, subqueries, and ignores column-qualifier aliases', () => {
  const joinAst = {
    kind: 'SelectQueryNode',
    from: {
      kind: 'FromNode',
      froms: [
        {
          kind: 'AliasNode',
          node: tableNode('tasks'),
          alias: { kind: 'IdentifierNode', name: 't' },
        },
      ],
    },
    joins: [
      {
        kind: 'JoinNode',
        joinType: 'InnerJoin',
        table: {
          kind: 'AliasNode',
          node: tableNode('item_contents'),
          alias: { kind: 'IdentifierNode', name: 'c' },
        },
      },
    ],
    selections: [
      { kind: 'SelectionNode', selection: colRef('id', 't') },
      {
        kind: 'SelectionNode',
        selection: {
          kind: 'AliasNode',
          node: colRef('done', 't'),
          alias: { kind: 'IdentifierNode', name: 'isDone' },
        },
      },
      { kind: 'SelectionNode', selection: colRef('body', 'c') },
    ],
  };

  assert.deepEqual(extractWatchedTables({ sql: 'SELECT ...', parameters: [], query: joinAst }), [
    'tasks',
    'item_contents',
  ]);

  // CTE name must NOT appear in watchedTables; underlying table inside CTE MUST appear
  const cteAst = {
    kind: 'SelectQueryNode',
    with: {
      kind: 'WithNode',
      expressions: [
        {
          kind: 'CommonTableExpressionNode',
          name: { kind: 'CommonTableExpressionNameNode', table: tableNode('open_tasks') },
          expression: {
            kind: 'SelectQueryNode',
            from: { kind: 'FromNode', froms: [tableNode('tasks')] },
            selections: [{ kind: 'SelectionNode', selection: { kind: 'SelectAllNode' } }],
          },
        },
      ],
    },
    from: { kind: 'FromNode', froms: [tableNode('open_tasks')] },
    selections: [
      { kind: 'SelectionNode', selection: colRef('id') },
      { kind: 'SelectionNode', selection: colRef('done') },
    ],
  };

  assert.deepEqual(extractWatchedTables({ sql: 'WITH ...', parameters: [], query: cteAst }), ['tasks']);

  // Non-recursive CTE with the SAME name as a real table must still watch the underlying table!
  const shadowingCteAst = {
    kind: 'SelectQueryNode',
    with: {
      kind: 'WithNode',
      recursive: false,
      expressions: [
        {
          kind: 'CommonTableExpressionNode',
          name: { kind: 'CommonTableExpressionNameNode', table: tableNode('tasks') },
          expression: {
            kind: 'SelectQueryNode',
            from: { kind: 'FromNode', froms: [tableNode('tasks')] },
            selections: [{ kind: 'SelectionNode', selection: colRef('id') }],
          },
        },
      ],
    },
    from: { kind: 'FromNode', froms: [tableNode('tasks')] },
    selections: [{ kind: 'SelectionNode', selection: colRef('id') }],
  };
  assert.deepEqual(extractWatchedTables({ sql: 'WITH tasks AS ...', parameters: [], query: shadowingCteAst }), [
    'tasks',
  ]);
});

test('createQueryDecoder decodes Boolean and Json columns (including aliases, SELECT *, CTEs, nulls) and returns null for plain queries', () => {
  const sync = makeFixtureSchema();

  // Plain text/integer query -> returns null (zero overhead identity)
  const textOnlyAst = {
    kind: 'SelectQueryNode',
    from: { kind: 'FromNode', froms: [tableNode('tasks')] },
    selections: [
      { kind: 'SelectionNode', selection: colRef('id') },
      { kind: 'SelectionNode', selection: colRef('title') },
    ],
  };
  assert.equal(createQueryDecoder(sync, { sql: '', parameters: [], query: textOnlyAst }), null);

  // Aliased JOIN query with Boolean + Json + null
  const joinAst = {
    kind: 'SelectQueryNode',
    from: {
      kind: 'FromNode',
      froms: [
        { kind: 'AliasNode', node: tableNode('tasks'), alias: { kind: 'IdentifierNode', name: 't' } },
      ],
    },
    joins: [
      {
        kind: 'JoinNode',
        table: { kind: 'AliasNode', node: tableNode('item_contents'), alias: { kind: 'IdentifierNode', name: 'c' } },
      },
    ],
    selections: [
      { kind: 'SelectionNode', selection: colRef('id', 't') },
      {
        kind: 'SelectionNode',
        selection: {
          kind: 'AliasNode',
          node: colRef('done', 't'),
          alias: { kind: 'IdentifierNode', name: 'isDone' },
        },
      },
      { kind: 'SelectionNode', selection: colRef('meta', 't') },
      { kind: 'SelectionNode', selection: colRef('archived', 'c') },
    ],
  };
  const decode = createQueryDecoder(sync, { sql: '', parameters: [], query: joinAst });
  assert.equal(typeof decode, 'function');

  const input = [
    { id: '1', isDone: 1, meta: '{"tags":["a"]}', archived: 0 },
    { id: '2', isDone: 0, meta: null, archived: null },
  ];
  const decoded = decode(input);
  assert.deepEqual(decoded, [
    { id: '1', isDone: true, meta: { tags: ['a'] }, archived: false },
    { id: '2', isDone: false, meta: null, archived: null },
  ]);
  // Original input objects are not mutated
  assert.equal(input[0].isDone, 1);
  assert.equal(typeof input[0].meta, 'string');

  // Derived table subquery in FROM decodes Boolean/Json columns cleanly
  const derivedAst = {
    kind: 'SelectQueryNode',
    from: {
      kind: 'FromNode',
      froms: [
        {
          kind: 'AliasNode',
          alias: { kind: 'IdentifierNode', name: 'sub' },
          node: {
            kind: 'SelectQueryNode',
            from: { kind: 'FromNode', froms: [tableNode('tasks')] },
            selections: [
              { kind: 'SelectionNode', selection: colRef('id') },
              { kind: 'SelectionNode', selection: colRef('done') },
            ],
          },
        },
      ],
    },
    selections: [
      { kind: 'SelectionNode', selection: colRef('id', 'sub') },
      { kind: 'SelectionNode', selection: colRef('done', 'sub') },
    ],
  };
  const derivedDecode = createQueryDecoder(sync, { sql: '', parameters: [], query: derivedAst });
  assert.deepEqual(derivedDecode([{ id: '1', done: 1 }]), [{ id: '1', done: true }]);

  // Shadowing CTE that drops `done` hides base table's `done` from decoder (returns null)
  const shadowCteAst = {
    kind: 'SelectQueryNode',
    with: {
      kind: 'WithNode',
      expressions: [
        {
          kind: 'CommonTableExpressionNode',
          name: { kind: 'CommonTableExpressionNameNode', table: tableNode('tasks') },
          expression: {
            kind: 'SelectQueryNode',
            from: { kind: 'FromNode', froms: [tableNode('tasks')] },
            selections: [{ kind: 'SelectionNode', selection: colRef('id') }],
          },
        },
      ],
    },
    from: { kind: 'FromNode', froms: [tableNode('tasks')] },
    selections: [{ kind: 'SelectionNode', selection: { kind: 'SelectAllNode' } }],
  };
  assert.equal(createQueryDecoder(sync, { sql: '', parameters: [], query: shadowCteAst }), null);
});

test('createQueryClient forwards querySync, query, queryAsync, and subscribe with auto watchedTables & decoding', async () => {
  const sync = makeFixtureSchema();
  const calls = [];
  let subscribedCb = null;

  const fakeClient = {
    querySync(sql, params) {
      calls.push({ fn: 'querySync', sql, params });
      return [{ id: 't1', done: 1, meta: '{"ok":true}' }];
    },
    async query(sql, params) {
      calls.push({ fn: 'query', sql, params });
      return [{ id: 't1', done: 0, meta: null }];
    },
    async queryAsync(sql, params) {
      calls.push({ fn: 'queryAsync', sql, params });
      return [{ id: 't2', done: 1, meta: '[1,2]' }];
    },
    async subscribeQuery(sql, params, onRows, watchedTables) {
      calls.push({ fn: 'subscribeQuery', sql, params, watchedTables });
      subscribedCb = onRows;
      return async () => true;
    },
  };

  const qb = {
    compile() {
      return {
        sql: 'select "id", "done", "meta" from "tasks" where "workspaceId" = ?',
        parameters: ['ws1'],
        query: {
          kind: 'SelectQueryNode',
          from: { kind: 'FromNode', froms: [tableNode('tasks')] },
          selections: [
            { kind: 'SelectionNode', selection: colRef('id') },
            { kind: 'SelectionNode', selection: colRef('done') },
            { kind: 'SelectionNode', selection: colRef('meta') },
          ],
        },
      };
    },
  };

  const rawClient = createQueryClient(fakeClient, { sync });
  assert.deepEqual(rawClient.querySync(qb), [{ id: 't1', done: 1, meta: '{"ok":true}' }]);

  const decodedClient = createQueryClient(fakeClient, { sync, decode: true });
  assert.deepEqual(decodedClient.querySync(qb), [{ id: 't1', done: true, meta: { ok: true } }]);
  assert.deepEqual(await decodedClient.query(qb), [{ id: 't1', done: false, meta: null }]);
  assert.deepEqual(await decodedClient.queryAsync(qb), [{ id: 't2', done: true, meta: [1, 2] }]);

  const seen = [];
  const stop = await decodedClient.subscribe(qb, (rows) => seen.push(rows));
  assert.deepEqual(calls.at(-1).watchedTables, ['tasks']);
  subscribedCb([{ id: 't3', done: 1, meta: '{"x":9}' }]);
  assert.deepEqual(seen, [[{ id: 't3', done: true, meta: { x: 9 } }]]);
  assert.equal(await stop(), true);

  // Standalone helpers work identically
  assert.deepEqual(querySync(fakeClient, qb, { sync, decode: true }), [
    { id: 't1', done: true, meta: { ok: true } },
  ]);
  assert.deepEqual(await query(fakeClient, qb, { sync, decode: true }), [
    { id: 't1', done: false, meta: null },
  ]);
  assert.deepEqual(await queryAsync(fakeClient, qb, { sync, decode: true }), [
    { id: 't2', done: true, meta: [1, 2] },
  ]);
  const stop2 = await subscribe(fakeClient, qb, () => {}, { watchedTables: ['custom_tbl'] });
  assert.deepEqual(calls.at(-1).watchedTables, ['custom_tbl']);
  await stop2();

  // Fail-fast when decode: true is passed without sync or schema
  assert.throws(() => createQueryClient(fakeClient, { decode: true }), /requires passing `sync`/);
  assert.throws(() => querySync(fakeClient, qb, { decode: true }), /requires passing `sync`/);

  // queryAsync falls back to client.query when client does not implement queryAsync
  const minimalClient = {
    querySync: fakeClient.querySync,
    query: fakeClient.query,
    subscribeQuery: fakeClient.subscribeQuery,
  };
  assert.deepEqual(await queryAsync(minimalClient, qb, { sync, decode: true }), [
    { id: 't1', done: false, meta: null },
  ]);
});

test('Real Kysely integration: createWarpSyncDialect, extractWatchedTables, CTE/JOIN decoding, and querySync', async (t) => {
  let kyselyMod = null;
  for (const cand of ['kysely', '/Users/eddie/matter/node_modules/kysely']) {
    try {
      kyselyMod = require(cand);
      break;
    } catch {
      // try next
    }
  }
  if (!kyselyMod) {
    t.skip('kysely package not installed in this environment');
    return;
  }

  const { Kysely, SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler } = kyselyMod;
  const sync = makeFixtureSchema();
  const recorded = [];

  const fakeClient = {
    querySync(sql, params) {
      recorded.push({ kind: 'sync', sql, params });
      return [{ id: 't1', isDone: 1, meta: '{"tags":["kysely"]}', body: 'hello' }];
    },
    async query(sql, params) {
      recorded.push({ kind: 'async', sql, params });
      return [{ id: 't1', title: 'Ship Kysely', done: 1, meta: '{"tags":["kysely"]}' }];
    },
    async executeLocal(sql, params) {
      recorded.push({ kind: 'local', sql, params });
      return { rowsAffected: 1, touchedTables: ['local_drafts'] };
    },
    async subscribeQuery(sql, params, onRows, watchedTables) {
      recorded.push({ kind: 'sub', sql, params, watchedTables });
      onRows([{ id: 't1', done: 0, meta: null }]);
      return async () => true;
    },
  };

  const db = new Kysely({
    dialect: createWarpSyncDialect(fakeClient, {
      kysely: { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler },
      sync,
      decode: true,
    }),
  });

  // 1. Standard Kysely .execute() through dialect with automatic Boolean + Json decoding
  const execRows = await db
    .selectFrom('tasks')
    .select(['id', 'title', 'done', 'meta'])
    .where('workspaceId', '=', 'ws1')
    .execute();
  assert.deepEqual(execRows, [{ id: 't1', title: 'Ship Kysely', done: true, meta: { tags: ['kysely'] } }]);
  assert.equal(recorded[0].params[0], 'ws1');

  // 2. Synchronous JOIN query via createQueryClient with alias decoding + auto watchedTables
  const qc = createQueryClient(fakeClient, { sync, decode: true });
  const joinQuery = db
    .selectFrom('tasks as t')
    .innerJoin('item_contents as c', 'c.id', 't.id')
    .select(['t.id', 't.done as isDone', 't.meta', 'c.body'])
    .where('t.workspaceId', '=', 'ws1');

  assert.deepEqual(extractWatchedTables(joinQuery), ['tasks', 'item_contents']);
  const syncRows = qc.querySync(joinQuery);
  assert.deepEqual(syncRows, [{ id: 't1', isDone: true, meta: { tags: ['kysely'] }, body: 'hello' }]);

  // 3. CTE subscription excludes CTE name and watches underlying synced table
  const cteQuery = db
    .with('open_tasks', (eb) => eb.selectFrom('tasks').selectAll().where('done', '=', 0))
    .selectFrom('open_tasks')
    .select(['id', 'done', 'meta']);
  const subRows = [];
  await qc.subscribe(cteQuery, (rows) => subRows.push(rows));
  assert.deepEqual(recorded.at(-1).watchedTables, ['tasks']);
  assert.deepEqual(subRows, [[{ id: 't1', done: false, meta: null }]]);

  // 4. Explicit transaction state machine + RETURNING guard on local writes
  let rolledBack = 0;
  let committed = 0;
  const txClient = {
    ...fakeClient,
    async beginWriteTx() {
      return {
        query: fakeClient.query,
        executeLocal: fakeClient.executeLocal,
        async commit() {
          committed += 1;
        },
        async rollback() {
          rolledBack += 1;
        },
      };
    },
  };
  const dialect = createWarpSyncDialect(txClient, {
    kysely: { SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler },
    sync,
    decode: true,
  });
  const driver = dialect.createDriver();
  const conn = await driver.acquireConnection();
  await assert.rejects(() => driver.commitTransaction(conn), /no active transaction/);
  await driver.beginTransaction(conn);
  await assert.rejects(() => driver.beginTransaction(conn), /already active/);
  await driver.releaseConnection(conn);
  assert.equal(rolledBack, 1);
  assert.equal(committed, 0);

  await assert.rejects(
    () =>
      conn.executeQuery({
        sql: 'insert into "local_drafts" ("id") values (?) returning "id"',
        parameters: ['d1'],
        query: { kind: 'InsertQueryNode', returning: { kind: 'ReturningNode', selections: [] } },
      }),
    /does not support RETURNING/,
  );
});

import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { col, defineTable, defineWarpSync, fromDrizzleTable } from './index.mjs';

const require = createRequire(import.meta.url);
const cjs = require('./index.cjs');
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '../..');

test('CJS and ESM exports match identically', () => {
  assert.deepEqual(Object.keys(cjs).sort(), ['col', 'defineTable', 'defineWarpSync', 'fromDrizzleTable']);
  assert.equal(cjs.col, col);
  assert.equal(cjs.defineTable, defineTable);
  assert.equal(cjs.defineWarpSync, defineWarpSync);
  assert.equal(cjs.fromDrizzleTable, fromDrizzleTable);
});

test('col builders are immutable and preserve modifiers cleanly', () => {
  const base = col.text();
  const nullable = base.nullable();
  const aliased = base.from('task_title').default("''");
  const projected = nullable.from('preview').expr('substring("body", 1, 500)');

  assert.equal(base.colType, 'Text');
  assert.equal(base.isNullable, false);
  assert.equal(base.sourceName, null);
  assert.equal(base.defaultSql, null);
  assert.equal(base.columnExpr, null);

  assert.equal(nullable.isNullable, true);
  assert.equal(nullable.notNull().isNullable, false);
  assert.equal(aliased.sourceName, 'task_title');
  assert.equal(aliased.defaultSql, "''");
  assert.equal(projected.isNullable, true);
  assert.equal(projected.columnExpr, 'substring("body", 1, 500)');
});

test('defineWarpSync derives SchemaDef, sliceTables, warpsync.json, sliceId, and typed ops from one definition', () => {
  const tasks = defineTable({
    table: 'tasks',
    columns: {
      workspaceId: col.text().from('workspace_id'),
      title: col.text(),
      done: col.boolean().default('0'),
      priority: col.integer().default('0'),
      meta: col.json().nullable(),
    },
    indexes: [
      { name: 'idx_tasks_ws_done', columns: ['workspaceId', 'done'] },
      { name: 'idx_tasks_id_unique', columns: ['id'], unique: true },
    ],
  });

  const items = defineTable({
    table: 'items',
    columns: {
      workspaceId: col.text().from('workspace_id'),
      title: col.text(),
      preview: col.text().expr('substring("body", 1, 500)').nullable(),
    },
  });

  const itemContents = defineTable({
    table: 'items',
    targetTable: 'item_contents',
    columns: {
      body: col.text(),
    },
  });

  const threadReads = defineTable({
    table: 'thread_reads',
    idColumns: ['thread_id', 'user_id'],
    columns: {
      threadId: col.text().from('thread_id'),
      userId: col.text().from('user_id'),
      month: col.text(),
      readAt: col.integer().from('read_at').nullable(),
    },
  });

  const catalogItems = defineTable({
    table: 'catalog_items',
    columns: {
      name: col.text(),
    },
  });

  const releases = defineTable({
    table: 'releases',
    columns: {
      version: col.text(),
    },
  });

  const sync = defineWarpSync({
    tables: { tasks, items, itemContents, threadReads, catalogItems, releases },
    slices: {
      workspace: {
        authSql: 'SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2',
        tables: [
          { table: 'tasks', sliceColumn: 'workspace_id', filterSql: 'deleted_at IS NULL' },
          { table: 'items', sliceColumn: 'workspace_id' },
        ],
      },
      item: {
        authSql: 'SELECT 1 FROM items i JOIN workspace_members m ON m.workspace_id = i.workspace_id WHERE m.user_id = $1 AND i.id = $2',
        tables: [{ table: 'itemContents', sliceColumn: 'id' }],
      },
      thread_month: {
        authSql: "SELECT 1 FROM thread_members WHERE user_id = $1 AND thread_id = $2 AND $3 <> ''",
        tables: [{ table: 'threadReads', sliceColumns: ['thread_id', 'month'] }],
      },
      catalog: {
        authSql: 'SELECT true',
        tables: [{ table: 'catalogItems', sliceColumns: [], staticSliceValue: 'global' }],
      },
      'releases:all': {
        authSql: 'SELECT true',
        tables: ['releases'],
      },
    },
    extraAuthSql: {
      doc: 'SELECT 1 FROM items WHERE id = $2',
    },
  });

  // 1. Client SchemaDef
  assert.equal(sync.schema.tables.length, 6);
  assert.deepEqual(sync.schema.tables[0], {
    name: 'tasks',
    columns: [
      { name: 'workspaceId', col_type: 'Text', nullable: false, source_name: 'workspace_id' },
      { name: 'title', col_type: 'Text', nullable: false },
      { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
      { name: 'priority', col_type: 'Integer', nullable: false, default_sql: '0' },
      { name: 'meta', col_type: 'Json', nullable: true },
    ],
    indexes: [
      { name: 'idx_tasks_ws_done', columns: ['workspaceId', 'done'], unique: false },
      { name: 'idx_tasks_id_unique', columns: ['id'], unique: true },
    ],
  });
  assert.equal(sync.schema.tables[2].name, 'item_contents');

  // 2. Client sliceTables
  assert.deepEqual(sync.sliceTables, {
    workspace: ['tasks', 'items'],
    item: ['item_contents'],
    thread_month: ['thread_reads'],
    catalog: ['catalog_items'],
    'releases:all': ['releases'],
  });

  // 3. Server warpsync.json
  const cfg = sync.toServerConfig({
    bindAddr: '0.0.0.0:4040',
    outboxRetentionSecs: 86400,
    settledRequestRetentionSecs: 604800,
    authCacheTtlSecs: 30,
  });

  assert.equal(cfg.bind_addr, '0.0.0.0:4040');
  assert.equal(cfg.auto_migrate, true);
  assert.equal(cfg.auto_manage_triggers, true);
  assert.equal(cfg.outbox_retention_secs, 86400);
  assert.equal(cfg.settled_request_retention_secs, 604800);
  assert.equal(cfg.auth_cache_ttl_secs, 30);

  assert.deepEqual(cfg.prefix_slices.workspace, [
    {
      table: 'tasks',
      id_column: 'id',
      columns: ['id', 'workspace_id', 'title', 'done', 'priority', 'meta'],
      slice_column: 'workspace_id',
      filter_sql: 'deleted_at IS NULL',
    },
    {
      table: 'items',
      id_column: 'id',
      columns: ['id', 'workspace_id', 'title', 'preview'],
      slice_column: 'workspace_id',
      column_expressions: {
        preview: 'substring("body", 1, 500)',
      },
    },
  ]);

  assert.deepEqual(cfg.prefix_slices.item, [
    {
      table: 'items',
      target_table: 'item_contents',
      id_column: 'id',
      columns: ['id', 'body'],
      slice_column: 'id',
    },
  ]);

  assert.deepEqual(cfg.prefix_slices.thread_month, [
    {
      table: 'thread_reads',
      id_columns: ['thread_id', 'user_id'],
      columns: ['thread_id', 'user_id', 'month', 'read_at'],
      slice_columns: ['thread_id', 'month'],
    },
  ]);

  assert.deepEqual(cfg.prefix_slices.catalog, [
    {
      table: 'catalog_items',
      id_column: 'id',
      columns: ['id', 'name'],
      slice_columns: [],
      static_slice_value: 'global',
    },
  ]);

  assert.deepEqual(cfg.exact_slices['releases:all'], [
    {
      table: 'releases',
      id_column: 'id',
      columns: ['id', 'version'],
    },
  ]);

  assert.equal(cfg.slice_auth_sql.doc, 'SELECT 1 FROM items WHERE id = $2');

  // 4. sliceId builder (exact, single-part prefix, composite arity check, static prefix default)
  assert.equal(sync.sliceId('workspace', 'ws1'), 'workspace:ws1');
  assert.equal(sync.sliceId('thread_month', 't42', '2026-12'), 'thread_month:t42:2026-12');
  assert.equal(sync.sliceId('catalog'), 'catalog:global');
  assert.equal(sync.sliceId('catalog', 'global'), 'catalog:global');
  assert.equal(sync.sliceId('releases:all'), 'releases:all');
  assert.throws(() => sync.sliceId('workspace'), /requires at least one suffix part/);
  assert.throws(() => sync.sliceId('thread_month', 't42'), /expects 2 suffix part/);
  assert.throws(() => sync.sliceId('workspace', 'a:b'), /Invalid slice part/);
  assert.throws(() => sync.sliceId('releases:all', 'extra'), /does not take suffix parts/);

  // 5. Optimistic (local keys) vs manual outbox (wire keys) mutation ops + composite-PK safety
  assert.deepEqual(
    sync.wireUpsert('threadReads', 't1:u1', { id: 't1:u1', threadId: 't1', userId: 'u1', month: '2026-12' }),
    {
      op: 'upsert',
      table: 'thread_reads',
      id: 't1:u1',
      row: { thread_id: 't1', user_id: 'u1', month: '2026-12' },
    },
  );
  assert.deepEqual(
    sync.upsert('tasks', 't1', { workspaceId: 'ws1', title: 'Ship', done: false, priority: 1 }),
    {
      op: 'upsert',
      table: 'tasks',
      id: 't1',
      row: { workspaceId: 'ws1', title: 'Ship', done: false, priority: 1 },
    },
  );
  assert.deepEqual(
    sync.wireUpsert('tasks', 't1', { workspaceId: 'ws1', title: 'Ship', done: false }),
    {
      op: 'upsert',
      table: 'tasks',
      id: 't1',
      row: { workspace_id: 'ws1', title: 'Ship', done: false },
    },
  );
  assert.deepEqual(sync.patch('itemContents', 'i1', { body: 'Hello' }), {
    op: 'patch',
    table: 'item_contents',
    id: 'i1',
    fields: { body: 'Hello' },
  });
  assert.deepEqual(sync.wirePatch('tasks', 't1', { workspaceId: 'ws2' }), {
    op: 'patch',
    table: 'tasks',
    id: 't1',
    fields: { workspace_id: 'ws2' },
  });
  assert.deepEqual(sync.del('itemContents', 'i1'), {
    op: 'delete',
    table: 'item_contents',
    id: 'i1',
  });
  assert.throws(() => sync.patch('tasks', 't1', { bogus: 1 }), /Unknown column/);

  // 6. subset() narrows tables, slices, SchemaDef, sliceTables, and server config cleanly
  const sub = sync.subset(['tasks', 'itemContents']);
  assert.deepEqual(
    sub.schema.tables.map((t) => t.name),
    ['tasks', 'item_contents'],
  );
  assert.deepEqual(sub.sliceTables, {
    workspace: ['tasks'],
    item: ['item_contents'],
  });
  const subCfg = sub.toServerConfig({
    channels: { enabled: true, auth_aliases: { doc: 'item' }, ephemeral_prefixes: ['presence'] },
    yjs: {
      enabled: true,
      prefixes: ['doc'],
      flush_interval_ms: 300,
      channel_sync_max_bytes: 2 * 1024 * 1024,
      channel_sync_max_check_channels: 64,
    },
  });
  assert.deepEqual(Object.keys(subCfg.prefix_slices).sort(), ['item', 'workspace']);
  assert.equal(subCfg.exact_slices, undefined);
  assert.equal(subCfg.channels.auth_aliases.doc, 'item');
  assert.deepEqual(subCfg.yjs.prefixes, ['doc']);
  assert.equal(subCfg.yjs.channel_sync_max_bytes, 2 * 1024 * 1024);
  assert.equal(subCfg.yjs.channel_sync_max_check_channels, 64);
  assert.throws(() => sub.del('releases', 'r1'), /Unknown WarpSync table key/);
  assert.throws(() => sync.subset([]), /non-empty array/);
  assert.throws(() => sync.subset(['nonexistent']), /Unknown WarpSync table key/);

  // subset() is immune to later mutation of the caller's original definition object
  const mutableSlices = { workspace: { tables: [{ table: 'tasks', sliceColumn: 'workspace_id' }] } };
  const immSync = defineWarpSync({ tables: { tasks }, slices: mutableSlices });
  mutableSlices.workspace.tables.length = 0;
  assert.deepEqual(immSync.subset(['tasks']).sliceTables, { workspace: ['tasks'] });
});

test('fromDrizzleTable maps Drizzle pgTable metadata without requiring drizzle-orm', () => {
  const mockDrizzleTasks = {
    [Symbol.for('drizzle:Name')]: 'tasks',
    [Symbol.for('drizzle:Columns')]: {
      id: { name: 'id', columnType: 'PgText', dataType: 'string', notNull: true, primary: true },
      workspaceId: { name: 'workspace_id', columnType: 'PgUUID', dataType: 'string', notNull: true, primary: false },
      title: { name: 'title', columnType: 'PgText', dataType: 'string', notNull: true, primary: false },
      done: { name: 'done', columnType: 'PgBoolean', dataType: 'boolean', notNull: true, primary: false },
      sortOrder: { name: 'sort_order', columnType: 'PgDoublePrecision', dataType: 'number', notNull: false, primary: false },
      meta: { name: 'meta', columnType: 'PgJsonb', dataType: 'json', notNull: false, primary: false },
      createdAt: { name: 'created_at', columnType: 'PgTimestamp', dataType: 'date', notNull: true, primary: false },
      deletedAt: { name: 'deleted_at', columnType: 'PgTimestamp', dataType: 'date', notNull: false, primary: false },
    },
  };

  const tasks = fromDrizzleTable(mockDrizzleTasks, {
    omit: ['deletedAt'],
    columns: {
      done: { defaultSql: '0' },
    },
    extraColumns: {
      preview: col.text().expr('substring("title", 1, 40)').nullable(),
    },
    indexes: [{ name: 'idx_drizzle_tasks_ws', columns: ['workspaceId', 'done'] }],
  });

  const sync = defineWarpSync({
    tables: { tasks },
    slices: {
      workspace: {
        tables: [{ table: 'tasks', sliceColumn: 'workspace_id', filterSql: 'deleted_at IS NULL' }],
      },
    },
  });

  assert.deepEqual(sync.schema.tables[0].columns, [
    { name: 'workspaceId', col_type: 'Text', nullable: false, source_name: 'workspace_id' },
    { name: 'title', col_type: 'Text', nullable: false },
    { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
    { name: 'sortOrder', col_type: 'Real', nullable: true, source_name: 'sort_order' },
    { name: 'meta', col_type: 'Json', nullable: true },
    { name: 'createdAt', col_type: 'Integer', nullable: false, source_name: 'created_at' },
    { name: 'preview', col_type: 'Text', nullable: true },
  ]);

  const cfg = sync.toServerConfig();
  assert.deepEqual(cfg.prefix_slices.workspace[0], {
    table: 'tasks',
    id_column: 'id',
    columns: ['id', 'workspace_id', 'title', 'done', 'sort_order', 'meta', 'created_at', 'preview'],
    slice_column: 'workspace_id',
    filter_sql: 'deleted_at IS NULL',
    column_expressions: {
      preview: 'substring("title", 1, 40)',
    },
  });

  // Composite PK defined via Drizzle's ExtraConfigBuilder (works even when class name is minified via drizzle:entityKind)
  class MinifiedPk {
    static [Symbol.for('drizzle:entityKind')] = 'PgPrimaryKeyBuilder';
    constructor(columns) {
      this.columns = columns;
    }
  }
  const compCols = {
    threadId: { name: 'thread_id', columnType: 'PgText', dataType: 'string', notNull: true, primary: false },
    userId: { name: 'user_id', columnType: 'PgText', dataType: 'string', notNull: true, primary: false },
    readAt: { name: 'read_at', columnType: 'PgTimestamp', dataType: 'date', notNull: false, primary: false },
  };
  const mockCompositeDrizzle = {
    [Symbol.for('drizzle:Name')]: 'thread_reads',
    [Symbol.for('drizzle:Columns')]: compCols,
    [Symbol.for('drizzle:ExtraConfigBuilder')]: (tbl) => [new MinifiedPk([tbl.threadId, tbl.userId])],
  };
  const threadReads = fromDrizzleTable(mockCompositeDrizzle);
  assert.deepEqual(threadReads.idColumns, ['thread_id', 'user_id']);
});

test('strict validation rejects invalid SQL identifiers, reserved prefixes, and SQL injection in expressions', () => {
  assert.throws(
    () => defineTable({ table: 'bad table', columns: { a: col.text() } }),
    /Invalid SQL identifier/,
  );
  assert.throws(
    () => defineTable({ table: 'tasks', targetTable: '_sync_evil', columns: { a: col.text() } }),
    /reserved prefix/,
  );
  assert.throws(
    () => col.text().expr('title; DROP TABLE tasks'),
    /disallowed SQL syntax/,
  );
  assert.throws(
    () =>
      defineTable({
        table: 'tasks',
        columns: { a: col.text().from('same'), b: col.text().from('SAME') },
      }),
    /duplicate wire column/,
  );
  assert.throws(
    () =>
      defineTable({
        table: 'tasks',
        columns: { a: col.text() },
        indexes: [{ name: 'idx_sync_reserved', columns: ['a'] }],
      }),
    /reserved prefix/,
  );
  assert.throws(
    () =>
      defineTable({
        table: 'tasks',
        columns: { a: col.text() },
        indexes: [{ name: 'idx_bad', columns: ['missing'] }],
      }),
    /unknown column/,
  );
  const t = defineTable({ table: 'tasks', columns: { a: col.text() } });
  assert.throws(
    () =>
      defineWarpSync({
        tables: { t },
        slices: { 'bad:prefix': { kind: 'prefix', tables: ['t'] } },
      }),
    /must not contain ':'/,
  );
  assert.throws(
    () =>
      defineWarpSync({
        tables: { t },
        slices: { badExact: { kind: 'exact', tables: ['t'] } },
      }),
    /must contain ':'/,
  );
  assert.throws(
    () =>
      defineWarpSync({
        tables: { t },
        slices: { workspace: { kind: 'typo', tables: ['t'] } },
      }),
    /invalid kind/,
  );
  const mockDrizzle = {
    [Symbol.for('drizzle:Name')]: 'tasks',
    [Symbol.for('drizzle:Columns')]: {
      id: { name: 'id', columnType: 'PgText', dataType: 'string', notNull: true, primary: true },
    },
  };
  assert.throws(() => fromDrizzleTable(mockDrizzle, { omit: ['missing'] }), /omit references unknown column/);
  assert.throws(() => fromDrizzleTable(mockDrizzle, { columns: { missing: { nullable: true } } }), /columns override references unknown column/);
});

function findPostgresBinDir() {
  const candidates = [
    process.env.PG_BIN_DIR,
    '/opt/homebrew/opt/postgresql@18/bin',
    '/usr/local/opt/postgresql@18/bin',
    '/opt/homebrew/bin',
    '/usr/bin',
  ].filter(Boolean);
  for (const dir of candidates) {
    if (fs.existsSync(path.join(dir, 'initdb')) && fs.existsSync(path.join(dir, 'pg_ctl'))) {
      return dir;
    }
  }
  return null;
}

function findServerBinary() {
  const exe = process.platform === 'win32' ? 'warpsync-server.exe' : 'warpsync-server';
  const candidates = [
    process.env.WARPSYNC_SERVER_BIN,
    process.env.CARGO_TARGET_DIR ? path.join(process.env.CARGO_TARGET_DIR, 'debug', exe) : null,
    process.env.CARGO_TARGET_DIR ? path.join(process.env.CARGO_TARGET_DIR, 'release', exe) : null,
    path.join(REPO_ROOT, 'target/debug', exe),
    path.join(REPO_ROOT, 'target/release', exe),
  ].filter(Boolean);
  for (const c of candidates) {
    if (fs.existsSync(c)) return c;
  }
  return null;
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

test('Real Postgres 18 + warpsync-server E2E validates generated warpsync.json end-to-end', async (t) => {
  const pgBin = findPostgresBinDir();
  const serverBin = findServerBinary();
  if (!pgBin || !serverBin) {
    t.skip('Postgres or warpsync-server binary not present in this environment');
    return;
  }

  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-schema-e2e-'));
  const pgData = path.join(tmp, 'pgdata');
  const pgSock = path.join(tmp, 'pgsock');
  fs.mkdirSync(pgSock);
  const pgPort = await getFreePort();
  const srvPort = await getFreePort();
  let pgStarted = false;
  let serverProc = null;

  try {
    execFileSync(path.join(pgBin, 'initdb'), ['-D', pgData, '-U', 'postgres', '--auth=trust', '--no-sync', '--encoding=UTF8'], { stdio: 'pipe' });
    execFileSync(
      path.join(pgBin, 'pg_ctl'),
      ['-D', pgData, '-l', path.join(tmp, 'pg.log'), '-o', `-p ${pgPort} -k ${pgSock} -h 127.0.0.1 -F`, 'start', '-w'],
      { stdio: 'pipe' },
    );
    pgStarted = true;

    execFileSync(
      path.join(pgBin, 'psql'),
      ['-h', '127.0.0.1', '-p', String(pgPort), '-U', 'postgres', '-d', 'postgres', '-v', 'ON_ERROR_STOP=1'],
      {
        input: `
          CREATE TABLE workspace_members (workspace_id TEXT NOT NULL, user_id TEXT NOT NULL, PRIMARY KEY (workspace_id, user_id));
          CREATE TABLE tasks (
            id TEXT PRIMARY KEY,
            workspace_id TEXT NOT NULL,
            title TEXT NOT NULL,
            done BOOLEAN NOT NULL DEFAULT false,
            deleted_at TIMESTAMPTZ
          );
          INSERT INTO workspace_members VALUES ('ws1', 'u1');
          INSERT INTO tasks (id, workspace_id, title, done) VALUES ('t1', 'ws1', 'Declarative schema works', false);
        `,
        stdio: ['pipe', 'pipe', 'pipe'],
      },
    );

    const tasks = defineTable({
      table: 'tasks',
      columns: {
        workspaceId: col.text().from('workspace_id'),
        title: col.text(),
        done: col.boolean().default('0'),
      },
      indexes: [{ name: 'idx_tasks_ws', columns: ['workspaceId', 'done'] }],
    });

    const sync = defineWarpSync({
      tables: { tasks },
      slices: {
        workspace: {
          authSql: 'SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2',
          tables: [{ table: 'tasks', sliceColumn: 'workspace_id', filterSql: 'deleted_at IS NULL' }],
        },
      },
    });

    const configPath = path.join(tmp, 'warpsync.json');
    fs.writeFileSync(
      configPath,
      JSON.stringify(
        sync.toServerConfig({
          bindAddr: `127.0.0.1:${srvPort}`,
          databaseUrl: `postgres://postgres@127.0.0.1:${pgPort}/postgres`,
          jwtSecret: 'schema-test-secret',
          internalSecret: 'schema-internal-secret',
        }),
        null,
        2,
      ),
    );

    serverProc = spawn(serverBin, ['--config', configPath], { stdio: ['ignore', 'pipe', 'pipe'] });
    let stderr = '';
    serverProc.stderr.on('data', (d) => {
      stderr += d.toString();
    });

    // Wait for /readyz (which proves warpsync-server parsed warpsync.json, ran migrations,
    // installed & verified triggers against Postgres's real catalog, and connected cleanly).
    const deadline = Date.now() + 10_000;
    let ready = false;
    while (Date.now() < deadline) {
      if (serverProc.exitCode !== null) {
        throw new Error(`warpsync-server exited early (${serverProc.exitCode}): ${stderr}`);
      }
      try {
        const res = await fetch(`http://127.0.0.1:${srvPort}/readyz`);
        if (res.ok) {
          ready = true;
          break;
        }
      } catch {
        // retry
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    assert.equal(ready, true, `warpsync-server did not become ready: ${stderr}`);
  } finally {
    if (serverProc && serverProc.exitCode === null) {
      serverProc.kill('SIGTERM');
    }
    if (pgStarted) {
      try {
        execFileSync(path.join(pgBin, 'pg_ctl'), ['-D', pgData, '-m', 'immediate', 'stop'], { stdio: 'pipe' });
      } catch {
        // ignore
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

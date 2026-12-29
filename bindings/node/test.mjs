import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import v8 from 'node:v8';
import vm from 'node:vm';

import {
  WarpSyncClient,
  SliceSubscriptionHandle,
  WriteTransactionHandle,
  ReadTransactionHandle,
  upsert,
  patch,
  del,
} from './index.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '../..');

function findPostgresBinDir() {
  const candidates = [
    process.env.PG_BIN_DIR,
    '/opt/homebrew/opt/postgresql@18/bin',
    '/usr/local/opt/postgresql@18/bin',
    '/opt/homebrew/opt/postgresql@17/bin',
    '/usr/local/opt/postgresql@17/bin',
    '/opt/homebrew/opt/postgresql@16/bin',
    '/opt/homebrew/bin',
    '/usr/local/bin',
    '/usr/bin',
  ].filter(Boolean);

  for (const dir of candidates) {
    const initdb = path.join(dir, 'initdb');
    const pgCtl = path.join(dir, 'pg_ctl');
    const psql = path.join(dir, 'psql');
    if (fs.existsSync(initdb) && fs.existsSync(pgCtl) && fs.existsSync(psql)) {
      return dir;
    }
  }
  throw new Error(
    `Could not locate Postgres binaries (initdb, pg_ctl, psql). Searched: ${candidates.join(', ')}`,
  );
}

function findServerBinary() {
  const exe = process.platform === 'win32' ? 'warpsync-server.exe' : 'warpsync-server';
  const candidates = [
    process.env.WARPSYNC_SERVER_BIN,
    process.env.CARGO_TARGET_DIR
      ? path.join(process.env.CARGO_TARGET_DIR, 'debug', exe)
      : null,
    process.env.CARGO_TARGET_DIR
      ? path.join(process.env.CARGO_TARGET_DIR, 'release', exe)
      : null,
    path.join(REPO_ROOT, 'target/debug', exe),
    path.join(REPO_ROOT, 'target/release', exe),
  ].filter(Boolean);

  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error(
    `Could not locate warpsync-server binary. Searched:\n  - ${candidates.join('\n  - ')}`,
  );
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => {
        if (err) reject(err);
        else resolve(port);
      });
    });
  });
}

function signHs256Jwt(secret, claims) {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString(
    'base64url',
  );
  const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const signingInput = `${header}.${payload}`;
  const sig = crypto
    .createHmac('sha256', secret)
    .update(signingInput)
    .digest('base64url');
  return `${signingInput}.${sig}`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(condition, label, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${label}`);
    }
    await sleep(15);
  }
}

async function waitForReady(url, serverProc, stderrChunks, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  while (Date.now() < deadline) {
    if (serverProc.exitCode !== null) {
      throw new Error(
        `warpsync-server exited prematurely with code ${serverProc.exitCode}:\n${stderrChunks.join('')}`,
      );
    }
    try {
      const res = await fetch(url);
      if (res.ok) {
        return;
      }
      lastErr = `HTTP ${res.status}: ${await res.text()}`;
    } catch (err) {
      lastErr = err instanceof Error ? err.message : String(err);
    }
    await sleep(50);
  }
  throw new Error(
    `Timed out waiting for warpsync-server readiness at ${url} (${lastErr}):\n${stderrChunks.join('')}`,
  );
}

async function stopChild(proc, timeoutMs = 5_000) {
  if (!proc || proc.exitCode !== null) {
    return;
  }
  await new Promise((resolve) => {
    const timer = setTimeout(() => {
      try {
        proc.kill('SIGKILL');
      } catch {}
    }, timeoutMs);
    timer.unref();
    proc.once('exit', () => {
      clearTimeout(timer);
      resolve();
    });
    try {
      proc.kill('SIGTERM');
    } catch {
      clearTimeout(timer);
      resolve();
    }
  });
}

/**
 * Helper to observe reactive callback emissions cleanly without flaky fixed sleeps.
 */
class CallbackRecorder {
  constructor() {
    this.events = [];
    this._waiters = [];
  }

  mark() {
    return this.events.length;
  }

  push = (rows) => {
    this.events.push(rows);
    for (let i = this._waiters.length - 1; i >= 0; i--) {
      const w = this._waiters[i];
      if (w.predicate(rows, this.events)) {
        clearTimeout(w.timer);
        this._waiters.splice(i, 1);
        w.resolve(rows);
      }
    }
  };

  waitForSince(startIndex, predicate, label, timeoutMs = 5_000) {
    for (let i = startIndex; i < this.events.length; i++) {
      if (predicate(this.events[i], this.events)) {
        return Promise.resolve(this.events[i]);
      }
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this._waiters.findIndex((w) => w.timer === timer);
        if (idx !== -1) this._waiters.splice(idx, 1);
        reject(
          new Error(
            `Timed out after ${timeoutMs}ms waiting for callback (${label}). Received ${this.events.length} emissions (since ${startIndex}); latest: ${JSON.stringify(
              this.events.at(-1) ?? null,
            )}`,
          ),
        );
      }, timeoutMs);
      this._waiters.push({ predicate, resolve, reject, timer });
    });
  }
}

async function main() {
  const pgBinDir = findPostgresBinDir();
  const serverBin = findServerBinary();

  const initdb = path.join(pgBinDir, 'initdb');
  const pgCtl = path.join(pgBinDir, 'pg_ctl');
  const psql = path.join(pgBinDir, 'psql');

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-node-e2e-'));
  const pgDataDir = path.join(tmpRoot, 'pgdata');
  const pgSockDir = path.join(tmpRoot, 'pgsock');
  const pgLogFile = path.join(tmpRoot, 'postgres.log');
  const configPath = path.join(tmpRoot, 'server-config.json');
  const sqlitePath = path.join(tmpRoot, 'client.sqlite');

  fs.mkdirSync(pgSockDir, { recursive: true });

  const pgPort = await getFreePort();
  const serverPort = await getFreePort();
  const dbUrl = `postgres://postgres@127.0.0.1:${pgPort}/postgres`;
  const jwtSecret = 'warpsync-node-e2e-jwt-secret';
  const internalSecret = 'warpsync-node-e2e-internal-secret';

  const runPsql = (sql) =>
    execFileSync(psql, [dbUrl, '-v', 'ON_ERROR_STOP=1', '-q', '-c', sql], {
      encoding: 'utf8',
    });

  let pgStarted = false;
  let serverProc = null;
  let client = null;
  let unsub = null;

  try {
    console.log(`[e2e] Using Postgres binaries from ${pgBinDir}`);
    console.log(`[e2e] Using warpsync-server binary at ${serverBin}`);

    // 1. Spin up ephemeral Postgres cluster.
    execFileSync(
      initdb,
      ['-D', pgDataDir, '-U', 'postgres', '--auth=trust', '--no-sync', '--encoding=UTF8'],
      { stdio: 'pipe' },
    );

    execFileSync(
      pgCtl,
      [
        '-D',
        pgDataDir,
        '-l',
        pgLogFile,
        '-o',
        `-p ${pgPort} -k ${pgSockDir} -h 127.0.0.1 -F`,
        'start',
        '-w',
      ],
      { stdio: 'pipe' },
    );
    pgStarted = true;

    // 2. Create tasks table (with boolean, integer, real, JSONB, and nullable columns) and seed 3 initial rows.
    //    Also create snake_case project_items + project_members tables for Phase 6 aliasing, priority/TTL/warm-cache slices,
    //    identity-only JWT + slice_auth_sql, FTS5, and table-change tests.
    runPsql(`
      CREATE TABLE tasks (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        title TEXT NOT NULL,
        done BOOLEAN NOT NULL DEFAULT false,
        priority INTEGER NOT NULL DEFAULT 0,
        score DOUBLE PRECISION,
        meta JSONB,
        notes TEXT
      );
      INSERT INTO tasks (id, workspace_id, title, done, priority, score, meta, notes) VALUES
        ('t1', 'ws1', 'Design protocol', false, 1, 1.5, '{"tags":["core","v1"],"est":5}'::jsonb, NULL),
        ('t2', 'ws1', 'Build SQLite engine', true, 2, NULL, NULL, 'Shipped fast'),
        ('t3', 'ws1', 'Ship N-API bindings', false, 3, 9.25, '{"tags":["napi"],"nested":{"ok":true}}'::jsonb, 'Direct WAL');

      CREATE TABLE project_items (
        id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL,
        item_title TEXT NOT NULL,
        is_archived BOOLEAN NOT NULL DEFAULT false,
        sort_order INTEGER NOT NULL DEFAULT 0
      );
      INSERT INTO project_items (id, project_id, item_title, is_archived, sort_order) VALUES
        ('pi-1', 'p1', 'Alpha roadmap', false, 1),
        ('pi-2', 'p1', 'Archived milestone', true, 2),
        ('pi-3', 'p2', 'Beta launch checklist', false, 1),
        ('pi-4', 'p2', 'Beta telemetry', false, 2),
        ('pi-secret', 'secret', 'Confidential launch doc', false, 1);

      CREATE TABLE project_members (
        user_id TEXT NOT NULL,
        project_id TEXT NOT NULL,
        PRIMARY KEY (user_id, project_id)
      );
      INSERT INTO project_members (user_id, project_id) VALUES
        ('user-node-phase6', 'p1'),
        ('user-node-phase6', 'p2'),
        ('user-node-phase6', 'secret');
    `);

    // 3. Start compiled warpsync-server with temp AppConfig.
    const appConfig = {
      bind_addr: `127.0.0.1:${serverPort}`,
      database_url: dbUrl,
      jwt_secret: jwtSecret,
      internal_secret: internalSecret,
      auto_migrate: true,
      fallback_poll_ms: 5000,
      prefix_slices: {
        workspace: [
          {
            table: 'tasks',
            id_column: 'id',
            columns: ['id', 'workspace_id', 'title', 'done', 'priority', 'score', 'meta', 'notes'],
            slice_column: 'workspace_id',
          },
        ],
        project: [
          {
            table: 'project_items',
            target_table: 'projectItems',
            id_column: 'id',
            columns: ['id', 'project_id', 'item_title', 'is_archived', 'sort_order'],
            slice_column: 'project_id',
          },
        ],
      },
      slice_auth_sql: {
        project: 'SELECT 1 FROM project_members WHERE user_id = $1 AND project_id = $2',
      },
    };
    fs.writeFileSync(configPath, JSON.stringify(appConfig, null, 2));

    const serverStderr = [];
    serverProc = spawn(serverBin, ['--config', configPath], {
      env: { ...process.env, RUST_LOG: 'warn' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    serverProc.stderr.on('data', (chunk) => serverStderr.push(chunk.toString('utf8')));

    await waitForReady(
      `http://127.0.0.1:${serverPort}/readyz`,
      serverProc,
      serverStderr,
    );
    console.log(`[e2e] warpsync-server ready on 127.0.0.1:${serverPort}`);

    // 4. Mint real HS256 JWT in Node.
    const nowSecs = Math.floor(Date.now() / 1000);
    const token = signHs256Jwt(jwtSecret, {
      sub: 'user-node-e2e',
      slices: ['workspace:ws1'],
      exp: nowSecs + 300,
    });

    // 5. Connect WarpSyncClient backed by temp WAL SQLite file.
    const schema = {
      tables: [
        {
          name: 'tasks',
          columns: [
            { name: 'workspace_id', col_type: 'Text', nullable: false },
            { name: 'title', col_type: 'Text', nullable: false },
            { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
            { name: 'priority', col_type: 'Integer', nullable: false, default_sql: '0' },
            { name: 'score', col_type: 'Real', nullable: true },
            { name: 'meta', col_type: 'Json', nullable: true },
            { name: 'notes', col_type: 'Text', nullable: true },
          ],
          indexes: [
            {
              name: 'idx_tasks_workspace_done',
              columns: ['workspace_id', 'done'],
              unique: false,
            },
          ],
        },
      ],
    };

    client = await WarpSyncClient.connect({
      wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
      clientId: 'node-e2e-client-1',
      dbPath: sqlitePath,
      token,
      slices: ['workspace:ws1'],
      schema,
      connectTimeoutMs: 5000,
    });

    // 6. Wait synced and verify initial snapshot + typed rows.
    await client.waitSynced(5000);
    const status = client.status();
    assert.equal(status.state, 'Synced', `expected Synced, got ${JSON.stringify(status)}`);
    assert.equal(status.connected, true);
    assert.deepEqual(status.synced_slices, ['workspace:ws1']);
    assert.equal(status.pending_mutations, 0);

    const activeSlices = await client.activeSlices();
    assert.deepEqual(activeSlices, ['workspace:ws1']);
    const initialCursor = await client.cursor('workspace:ws1');
    assert.equal(typeof initialCursor, 'number');
    assert.ok(initialCursor >= 0);

    // Verify helper shapes too.
    assert.deepEqual(patch('tasks', 't1', { done: true }), {
      op: 'patch',
      table: 'tasks',
      id: 't1',
      fields: { done: true },
    });
    assert.deepEqual(del('tasks', 't1'), {
      op: 'delete',
      table: 'tasks',
      id: 't1',
    });

    const selectAllSql =
      'SELECT id, workspace_id, title, done, priority, score, meta, notes FROM tasks ORDER BY id ASC';
    assert.equal(client._native.hasDirectReader(), true);

    const allRows = await client.query(selectAllSql);
    const syncRows = client.querySync(selectAllSql);
    const actorRows = await client._native.query(selectAllSql, null);
    const asyncPoolRows = await client.queryAsync(selectAllSql);
    assert.deepEqual(syncRows, allRows, 'querySync and async query must return identical rows');
    assert.deepEqual(syncRows, actorRows, 'querySync and actor query must return identical rows');
    assert.deepEqual(syncRows, asyncPoolRows, 'querySync and queryAsync must return identical rows');

    assert.equal(allRows.length, 3);
    assert.deepEqual(
      allRows.map((r) => r.id),
      ['t1', 't2', 't3'],
    );
    for (const row of allRows) {
      assert.equal(typeof row.done, 'number', `expected raw SQLite integer done on ${row.id}`);
      assert.equal(typeof row.priority, 'number', `expected numeric priority on ${row.id}`);
    }
    assert.equal(allRows[0].done, 0);
    assert.equal(allRows[0].score, 1.5);
    assert.equal(typeof allRows[0].meta, 'string', 'expected JSON column as raw SQLite TEXT string');
    assert.deepEqual(JSON.parse(allRows[0].meta), { tags: ['core', 'v1'], est: 5 });
    assert.equal(allRows[0].notes, null);

    assert.equal(allRows[1].done, 1);
    assert.equal(allRows[1].score, null);
    assert.equal(allRows[1].meta, null);
    assert.equal(allRows[1].notes, 'Shipped fast');

    assert.equal(allRows[2].done, 0);
    assert.equal(allRows[2].score, 9.25);
    assert.equal(typeof allRows[2].meta, 'string', 'expected JSON column as raw SQLite TEXT string');
    assert.deepEqual(JSON.parse(allRows[2].meta), { tags: ['napi'], nested: { ok: true } });
    assert.equal(allRows[2].notes, 'Direct WAL');

    // Parameterized query check (boolean / string / integer / real / null / undefined params) on both query and querySync.
    const doneRows = await client.query(
      'SELECT id, title, done FROM tasks WHERE workspace_id = ?1 AND done = ?2 ORDER BY id ASC',
      ['ws1', true],
    );
    const doneRowsSync = client.querySync(
      'SELECT id, title, done FROM tasks WHERE workspace_id = ?1 AND done = ?2 ORDER BY id ASC',
      ['ws1', true],
    );
    assert.deepEqual(doneRowsSync, doneRows);
    assert.equal(doneRows.length, 1);
    assert.equal(doneRows[0].id, 't2');
    assert.equal(doneRows[0].done, 1);

    const scoreFilteredSync = client.querySync(
      'SELECT id, score, notes FROM tasks WHERE score >= ?1 AND (?2 IS NULL OR notes = ?2) ORDER BY id ASC',
      [1.5, undefined],
    );
    assert.deepEqual(
      scoreFilteredSync.map((r) => r.id),
      ['t1', 't3'],
    );

    // Direct WAL reader is read-only (PRAGMA query_only = ON + SQLITE_OPEN_READ_ONLY).
    assert.throws(
      () => client.querySync("DELETE FROM tasks WHERE id = 't1'"),
      /readonly|read-only/i,
    );

    // Verify idempotent applySchema (flushes read_conn statement cache) & updateToken.
    const diff = await client.applySchema(schema);
    assert.equal(diff.resync_triggered, false);
    assert.deepEqual(diff.created_tables, []);
    assert.equal(client.querySync(selectAllSql).length, 3);
    await client.updateToken(token, ['workspace:ws1']);

    // Verify in-memory client fallback (no dbPath -> hasDirectReader() === false, async query still works).
    const memClient = await WarpSyncClient.connect({
      wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
      clientId: 'node-e2e-mem-client',
      token,
      slices: ['workspace:ws1'],
      schema,
      connectTimeoutMs: 5000,
    });
    try {
      await memClient.waitSynced(5000);
      assert.equal(memClient._native.hasDirectReader(), false);
      assert.throws(
        () => memClient.querySync('SELECT 1'),
        /querySync requires a file-backed dbPath and open client/,
      );
      const memRows = await memClient.query(selectAllSql);
      assert.deepEqual(memRows, syncRows, 'in-memory async query must match direct WAL querySync');
    } finally {
      await memClient.shutdown();
    }

    console.log('[e2e] Initial sync, direct WAL querySync, & in-memory fallback verified (3 rows)');

    // 7. Register reactive SQL subscription and verify initial emission fires immediately.
    const recorder = new CallbackRecorder();
    unsub = await client.subscribeQuery(
      'SELECT id, title, done FROM tasks WHERE done = 0 ORDER BY id ASC',
      [],
      recorder.push,
    );

    const initialEmission = await recorder.waitForSince(
      0,
      (rows) => rows.length === 2,
      'initial subscription emission',
    );
    assert.deepEqual(
      initialEmission.map((r) => r.id),
      ['t1', 't3'],
    );
    assert.equal(typeof initialEmission[0].done, 'number');
    assert.equal(initialEmission[0].done, 0);
    console.log('[e2e] Initial reactive query callback fired with 2 open tasks');

    // 8. Optimistic mutation updates reactive callback and direct WAL querySync immediately BEFORE Postgres commit.
    const beforeOpt = recorder.mark();
    await client.mutateOptimistic('req-node-1', 'workspace:ws1', [
      upsert('tasks', 't-opt', {
        workspace_id: 'ws1',
        title: 'Optimistic draft title',
        done: false,
        priority: 10,
        score: 4.5,
        meta: { optimistic: true, rev: 1 },
        notes: null,
      }),
    ]);
    assert.equal(await client.pendingCount(), 1);

    // Immediately read via direct WAL querySync (read-your-writes consistency).
    const optSyncRows = client.querySync(
      'SELECT id, title, done, priority, score, meta, notes FROM tasks WHERE id = ?1',
      ['t-opt'],
    );
    assert.equal(optSyncRows.length, 1);
    assert.equal(optSyncRows[0].id, 't-opt');
    assert.equal(optSyncRows[0].title, 'Optimistic draft title');
    assert.equal(optSyncRows[0].done, 0);
    assert.equal(optSyncRows[0].priority, 10);
    assert.equal(optSyncRows[0].score, 4.5);
    assert.equal(typeof optSyncRows[0].meta, 'string');
    assert.deepEqual(JSON.parse(optSyncRows[0].meta), { optimistic: true, rev: 1 });
    assert.equal(optSyncRows[0].notes, null);
    const optAsyncRows = await client.query(
      'SELECT id, title, done, priority, score, meta, notes FROM tasks WHERE id = ?1',
      ['t-opt'],
    );
    assert.deepEqual(optAsyncRows, optSyncRows);

    const optEmission = await recorder.waitForSince(
      beforeOpt,
      (rows) => rows.some((r) => r.id === 't-opt' && r.title === 'Optimistic draft title'),
      'optimistic upsert emission',
    );
    assert.equal(optEmission.length, 3);
    console.log('[e2e] Optimistic mutation emitted & visible via direct WAL querySync (pendingCount = 1)');

    // 9. Commit authoritative row + outbox + settled_requests in Postgres, then trigger /internal/wakeup.
    const beforeCommit = recorder.mark();
    runPsql(`
      BEGIN;
      INSERT INTO tasks (id, workspace_id, title, done, priority, score, meta, notes)
      VALUES ('t-opt', 'ws1', 'Authoritative title from Postgres', false, 10, 4.5, '{"optimistic":false,"rev":2}'::jsonb, 'Committed');

      INSERT INTO sync_outbox (xid, slice, ops, request_id)
      VALUES (
        pg_current_xact_id()::text::bigint,
        'workspace:ws1',
        '[{"op":"upsert","table":"tasks","id":"t-opt","row":{"id":"t-opt","workspace_id":"ws1","title":"Authoritative title from Postgres","done":false,"priority":10,"score":4.5,"meta":{"optimistic":false,"rev":2},"notes":"Committed"}}]'::jsonb,
        'req-node-1'
      );

      INSERT INTO sync_settled_requests (slice, request_id, xid)
      VALUES ('workspace:ws1', 'req-node-1', pg_current_xact_id()::text::bigint);
      COMMIT;
    `);

    const wakeupRes = await fetch(`http://127.0.0.1:${serverPort}/internal/wakeup`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${internalSecret}` },
    });
    assert.equal(wakeupRes.status, 200);

    const reconciledEmission = await recorder.waitForSince(
      beforeCommit,
      (rows) =>
        rows.some(
          (r) => r.id === 't-opt' && r.title === 'Authoritative title from Postgres',
        ),
      'authoritative reconciliation emission',
    );
    assert.equal(reconciledEmission.length, 3);
    assert.equal(await client.pendingCount(), 0);
    const afterCursor = await client.cursor('workspace:ws1');
    assert.ok(afterCursor > initialCursor, 'cursor should advance after committed tx');
    console.log('[e2e] Authoritative Postgres commit reconciled (pendingCount = 0)');

    // 10. Optimistic mutation + rejectMutation rollback updates JS callback cleanly.
    const beforeRejectOpt = recorder.mark();
    await client.mutateOptimistic('req-node-reject', 'workspace:ws1', [
      upsert('tasks', 't-reject', {
        workspace_id: 'ws1',
        title: 'Temporary rejected task',
        done: false,
        priority: 99,
      }),
    ]);
    assert.equal(await client.pendingCount(), 1);
    await recorder.waitForSince(
      beforeRejectOpt,
      (rows) => rows.some((r) => r.id === 't-reject'),
      'optimistic row before rejection',
    );

    const beforeReject = recorder.mark();
    await client.rejectMutation('req-node-reject');
    assert.equal(await client.pendingCount(), 0);
    assert.deepEqual(
      client.querySync('SELECT id FROM tasks WHERE id = ?1', ['t-reject']),
      [],
      'querySync must immediately reflect rolled-back optimistic mutation',
    );
    const rolledBackEmission = await recorder.waitForSince(
      beforeReject,
      (rows) => rows.length === 3 && !rows.some((r) => r.id === 't-reject'),
      'rollback emission after rejectMutation',
    );
    assert.deepEqual(
      rolledBackEmission.map((r) => r.id),
      ['t-opt', 't1', 't3'],
    );
    console.log('[e2e] Optimistic mutation rollback via rejectMutation verified');

    // 10b. Send queue: mutate() applies the edit and queues it with a payload; the onSend
    //      handler gets one mutation at a time and decides accepted / rejected / retry.
    const attempts = [];
    const sendErrors = [];
    const stopSending = client.onSend(
      async (mutation) => {
        attempts.push(mutation);
        if (mutation.payload?.kind === 'forbidden') {
          return 'rejected';
        }
        if (attempts.length === 1) {
          throw new Error('server unreachable');
        }
        return undefined;
      },
      { onError: (err) => sendErrors.push(err) },
    );
    assert.throws(() => client.onSend(() => {}), /already registered/);

    const renameId = await client.mutate({
      slice: 'workspace:ws1',
      ops: [patch('tasks', 't1', { title: 'Queued rename', priority: 7 })],
      payload: { kind: 'rename', title: 'Queued rename' },
    });
    assert.match(renameId, /^[0-9a-f-]{36}$/);
    assert.equal(
      client.querySync('SELECT title FROM tasks WHERE id = ?1', ['t1'])[0].title,
      'Queued rename',
    );

    // The first attempt throws, so the same mutation comes back after the first backoff.
    await waitFor(() => attempts.length >= 2, 'send retry');
    assert.equal(sendErrors.length, 1);
    assert.equal(attempts[0].request_id, renameId);
    assert.equal(attempts[1].request_id, renameId);
    assert.equal(attempts[1].slice, 'workspace:ws1');
    assert.deepEqual(attempts[1].payload, { kind: 'rename', title: 'Queued rename' });
    assert.deepEqual(attempts[1].before, [{ title: 'Design protocol', priority: 1 }]);
    assert.deepEqual(attempts[1].current, attempts[1].before);

    // Accepted: it stays pending and visible, marked as acknowledged, and is not sent again.
    await waitFor(
      async () =>
        (await client.pendingMutations()).some((m) => m.request_id === renameId && m.acked),
      'accepted mutation marked acked',
    );
    assert.equal(await client.pendingCount(), 1);

    // Rejected by the handler: rolled back locally.
    const forbiddenId = await client.mutate({
      slice: 'workspace:ws1',
      ops: [patch('tasks', 't3', { title: 'Not allowed' })],
      payload: { kind: 'forbidden' },
      requestId: 'req-node-forbidden',
    });
    assert.equal(forbiddenId, 'req-node-forbidden');
    await waitFor(
      async () => attempts.length === 3 && (await client.pendingCount()) === 1,
      'rejected mutation rolled back',
    );
    assert.equal(attempts[2].request_id, 'req-node-forbidden');
    assert.equal(
      client.querySync('SELECT title FROM tasks WHERE id = ?1', ['t3'])[0].title,
      'Ship N-API bindings',
    );

    // With the handler removed, a new mutation waits in the queue.
    stopSending();
    stopSending(); // idempotent
    await client.mutate({
      slice: 'workspace:ws1',
      ops: [patch('tasks', 't3', { priority: 4 })],
      requestId: 'req-node-waiting',
    });
    await sleep(150);
    assert.equal(attempts.length, 3);
    assert.deepEqual(
      (await client.pendingMutations()).map((m) => [m.request_id, m.acked]),
      [
        [renameId, true],
        ['req-node-waiting', false],
      ],
    );
    await client.rejectMutation('req-node-waiting');
    await client.rejectMutation(renameId);
    assert.equal(await client.pendingCount(), 0);
    assert.equal(
      client.querySync('SELECT title FROM tasks WHERE id = ?1', ['t1'])[0].title,
      'Design protocol',
    );
    console.log('[e2e] Send queue: retry, accept, reject and handler removal verified');

    // 11. Slice revocation via POST /internal/revoke wipes local rows and emits [].
    const beforeRevoke = recorder.mark();
    const revokeRes = await fetch(`http://127.0.0.1:${serverPort}/internal/revoke`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${internalSecret}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ slice: 'workspace:ws1' }),
    });
    assert.equal(revokeRes.status, 200);

    const revokedEmission = await recorder.waitForSince(
      beforeRevoke,
      (rows) => rows.length === 0,
      'empty rows after slice revocation',
    );
    assert.deepEqual(revokedEmission, []);
    const remaining = await client.query('SELECT id FROM tasks');
    assert.deepEqual(remaining, []);
    console.log('[e2e] Slice revocation wiped local SQLite rows and updated JS callback to []');

    // 12. Clean unsubscribe & shutdown (also register a second subscription left active across shutdown
    //     to confirm shutdown aborts & drops all TSFNs so Node exits naturally with code 0).
    const didUnsub = await unsub();
    assert.equal(didUnsub, true);
    assert.equal(await unsub(), false); // idempotent second call
    unsub = null;

    await client.subscribeQuery('SELECT id FROM tasks', [], () => {});
    const shutDownClient = client;
    await client.shutdown();
    client = null;
    assert.equal(shutDownClient._native.hasDirectReader(), false);
    assert.throws(
      () => shutDownClient.querySync('SELECT 1'),
      /querySync requires a file-backed dbPath and open client/,
    );
    console.log('[e2e] Clean unsubscribe & shutdown completed — PASS');

    // =========================================================================
    // 13. Phase 6 E2E Suite:
    //     - Identity-only JWT ({ sub, exp }, no slices) authorized via slice_auth_sql
    //     - sourceName / source_name schema aliasing + sliceTables config
    //     - subscribeSlice (ref-counting, priority, TTL grace, warm unsubscribe + incremental catch-up)
    //     - unsubscribeAndEvict & evictSlice
    //     - waitForSlice & waitForPriority
    //     - executeLocal & executeLocalBatch (local table + FTS5 trigram + JOIN + ProtectedTableWrite)
    //     - subscribeTables (filtered + unfiltered, local writes + server deltas)
    // =========================================================================
    const phase6DbPath = path.join(tmpRoot, 'client-phase6.sqlite');
    const phase6Subject = 'user-node-phase6';
    // Identity-only JWT: no `slices` claim; warpsync-server authorizes via `slice_auth_sql`.
    const phase6IdentityToken = signHs256Jwt(jwtSecret, {
      sub: phase6Subject,
      exp: Math.floor(Date.now() / 1000) + 300,
    });

    const phase6Schema = {
      tables: [
        {
          name: 'projectItems',
          columns: [
            { name: 'projectId', sourceName: 'project_id', col_type: 'Text', nullable: false },
            { name: 'itemTitle', sourceName: 'item_title', col_type: 'Text', nullable: false },
            {
              name: 'isArchived',
              source_name: 'is_archived',
              col_type: 'Boolean',
              nullable: false,
              default_sql: '0',
            },
            {
              name: 'sortOrder',
              sourceName: 'sort_order',
              col_type: 'Integer',
              nullable: false,
              default_sql: '0',
            },
          ],
          indexes: [
            {
              name: 'idx_project_items_project',
              columns: ['projectId', 'sortOrder'],
              unique: false,
            },
          ],
        },
      ],
    };

    const p6Client = await WarpSyncClient.connect({
      wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
      clientId: 'node-e2e-phase6',
      dbPath: phase6DbPath,
      token: phase6IdentityToken,
      slices: ['project:p1'],
      schema: phase6Schema,
      sliceTables: {
        project: ['projectItems'],
      },
      connectTimeoutMs: 5000,
    });

    try {
      // 13a. Identity-only JWT + slice_auth_sql + waitForSlice + sourceName aliasing (snake_case wire -> camelCase SQLite)
      await p6Client.waitForSlice('project:p1', 5000);
      const p1Rows = p6Client.querySync(
        'SELECT id, projectId, itemTitle, isArchived, sortOrder FROM projectItems ORDER BY id ASC',
      );
      assert.deepEqual(p1Rows, [
        {
          id: 'pi-1',
          projectId: 'p1',
          itemTitle: 'Alpha roadmap',
          isArchived: 0,
          sortOrder: 1,
        },
        {
          id: 'pi-2',
          projectId: 'p1',
          itemTitle: 'Archived milestone',
          isArchived: 1,
          sortOrder: 2,
        },
      ]);
      console.log('[e2e] Phase 6 identity-only JWT (slice_auth_sql), sourceName aliasing & waitForSlice verified');

      // 13b. subscribeSlice with ref-counting, priority, TTL grace, and waitForPriority
      const h2a = await p6Client.subscribeSlice('project:p2', { priority: 1, ttlMs: 300 });
      const h2b = await p6Client.subscribeSlice('project:p2', { priority: 2 });
      assert.ok(h2a instanceof SliceSubscriptionHandle);
      assert.equal(h2a.slice, 'project:p2');
      assert.equal(h2b.slice, 'project:p2');

      await p6Client.waitForPriority(1, 5000);
      await p6Client.waitForSlice('project:p2', 5000);

      const p2Rows = p6Client.querySync(
        'SELECT id, projectId, itemTitle FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
        ['p2'],
      );
      assert.deepEqual(
        p2Rows.map((r) => r.id),
        ['pi-3', 'pi-4'],
      );

      // Releasing first handle (plus idempotent second unsubscribe) keeps slice alive via h2b.
      await h2a.unsubscribe();
      await h2a.unsubscribe();
      const stillPresent = p6Client.querySync(
        'SELECT id FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
        ['p2'],
      );
      assert.deepEqual(
        stillPresent.map((r) => r.id),
        ['pi-3', 'pi-4'],
      );

      // Releasing last handle starts TTL grace (300ms): rows remain hot immediately after unsubscribe.
      await h2b.unsubscribe();
      const duringGrace = p6Client.querySync(
        'SELECT id FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
        ['p2'],
      );
      assert.deepEqual(
        duringGrace.map((r) => r.id),
        ['pi-3', 'pi-4'],
      );

      // After TTL expires, rows are evicted cleanly.
      const evictionDeadline = Date.now() + 3000;
      let afterTtl = p6Client.querySync(
        'SELECT id FROM projectItems WHERE projectId = ?1',
        ['p2'],
      );
      while (afterTtl.length > 0 && Date.now() < evictionDeadline) {
        await sleep(50);
        afterTtl = p6Client.querySync(
          'SELECT id FROM projectItems WHERE projectId = ?1',
          ['p2'],
        );
      }
      assert.deepEqual(afterTtl, [], 'project:p2 rows must be evicted after TTL grace expires');
      console.log('[e2e] Phase 6 subscribeSlice ref-counting, priority, waitForPriority & TTL eviction verified');

      // 13c. Warm unsubscribe() keeps local cache + cursor for incremental catch-up;
      //      unsubscribeAndEvict() and evictSlice() wipe local rows + cursor cleanly.
      const secretRecorder = new CallbackRecorder();
      const unsubSecretQuery = await p6Client.subscribeQuery(
        'SELECT id, projectId, itemTitle FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
        ['secret'],
        secretRecorder.push,
      );

      try {
        const hSecret = await p6Client.subscribeSlice('project:secret', { priority: 0 });
        assert.equal(hSecret.slice, 'project:secret');
        await p6Client.waitForSlice('project:secret', 5000);

        const secretRows = p6Client.querySync(
          'SELECT id, projectId, itemTitle FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
          ['secret'],
        );
        assert.deepEqual(secretRows, [
          {
            id: 'pi-secret',
            projectId: 'secret',
            itemTitle: 'Confidential launch doc',
          },
        ]);
        const cursorBeforeWarmUnsub = await p6Client.cursor('project:secret');
        assert.equal(typeof cursorBeforeWarmUnsub, 'number');

        const metricsBeforeWarm = await fetch(`http://127.0.0.1:${serverPort}/metrics`).then((r) =>
          r.json(),
        );

        // Plain unsubscribe (no ttlMs) stops live updates while keeping local SQLite rows & cursor warm!
        await hSecret.unsubscribe();
        await sleep(50);
        assert.deepEqual(
          p6Client.querySync('SELECT id FROM projectItems WHERE projectId = ?1', ['secret']),
          [{ id: 'pi-secret' }],
          'warm unsubscribe() must keep local SQLite rows cached',
        );
        assert.equal(
          await p6Client.cursor('project:secret'),
          cursorBeforeWarmUnsub,
          'warm unsubscribe() must keep stored cursor for incremental resume',
        );

        // Commit a missed delta in Postgres while unsubscribed.
        runPsql(`
          BEGIN;
          INSERT INTO project_items (id, project_id, item_title, is_archived, sort_order)
          VALUES ('pi-secret-2', 'secret', 'Missed while warm-unsubscribed', false, 2);

          INSERT INTO sync_outbox (xid, slice, ops, request_id)
          VALUES (
            pg_current_xact_id()::text::bigint,
            'project:secret',
            '[{"op":"upsert","table":"projectItems","id":"pi-secret-2","row":{"id":"pi-secret-2","project_id":"secret","item_title":"Missed while warm-unsubscribed","is_archived":false,"sort_order":2}}]'::jsonb,
            'req-secret-missed'
          );
          COMMIT;
        `);
        const missedWakeup = await fetch(`http://127.0.0.1:${serverPort}/internal/wakeup`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${internalSecret}` },
        });
        assert.equal(missedWakeup.status, 200);

        // Give server a moment to pump outbox; unsubscribed client must NOT receive live push yet.
        await sleep(100);
        assert.deepEqual(
          p6Client.querySync('SELECT id FROM projectItems WHERE projectId = ?1 ORDER BY id ASC', [
            'secret',
          ]),
          [{ id: 'pi-secret' }],
          'warm-unsubscribed slice must not receive live deltas before re-subscribing',
        );

        // Re-subscribing resumes incrementally from stored cursor and catches up the missed delta with ZERO new snapshot!
        const markBeforeCatchup = secretRecorder.mark();
        const hSecret2 = await p6Client.subscribeSlice('project:secret', { priority: 0 });
        await p6Client.waitForSlice('project:secret', 5000);
        const caughtUpRows = await secretRecorder.waitForSince(
          markBeforeCatchup,
          (rows) => rows.length === 2 && rows.some((r) => r.id === 'pi-secret-2'),
          'incremental catch-up after warm unsubscribe',
        );
        assert.deepEqual(
          caughtUpRows.map((r) => r.id),
          ['pi-secret', 'pi-secret-2'],
        );
        const cursorAfterCatchup = await p6Client.cursor('project:secret');
        assert.ok(
          cursorAfterCatchup > cursorBeforeWarmUnsub,
          'cursor must advance after incremental catch-up',
        );
        const metricsAfterWarm = await fetch(`http://127.0.0.1:${serverPort}/metrics`).then((r) =>
          r.json(),
        );
        assert.equal(
          metricsAfterWarm.snapshots_served_total,
          metricsBeforeWarm.snapshots_served_total,
          'incremental re-subscribe must not trigger a second snapshot',
        );
        console.log('[e2e] Phase 6 warm unsubscribe() + incremental catch-up (0 extra snapshots) verified');

        // unsubscribeAndEvict() immediately unsubscribes and wipes local SQLite rows + cursor.
        const markBeforeUnsubEvict = secretRecorder.mark();
        await hSecret2.unsubscribeAndEvict();
        const afterUnsubEvict = await secretRecorder.waitForSince(
          markBeforeUnsubEvict,
          (rows) => rows.length === 0,
          'eviction after unsubscribeAndEvict',
        );
        assert.deepEqual(afterUnsubEvict, []);
        assert.deepEqual(
          p6Client.querySync('SELECT id FROM projectItems WHERE projectId = ?1', ['secret']),
          [],
        );
        assert.equal(await p6Client.cursor('project:secret'), null);

        // Re-subscribe with long TTL, then call client.evictSlice() directly to wipe immediately.
        const markBeforeRehydrate = secretRecorder.mark();
        const hSecret3 = await p6Client.subscribeSlice('project:secret', {
          priority: 0,
          ttlMs: 10_000,
        });
        await p6Client.waitForSlice('project:secret', 5000);
        await secretRecorder.waitForSince(
          markBeforeRehydrate,
          (rows) => rows.length === 2,
          'rehydration before evictSlice',
        );

        const markBeforeEvictSlice = secretRecorder.mark();
        await p6Client.evictSlice('project:secret');
        const afterEvictSlice = await secretRecorder.waitForSince(
          markBeforeEvictSlice,
          (rows) => rows.length === 0,
          'eviction after evictSlice',
        );
        assert.deepEqual(afterEvictSlice, []);
        assert.deepEqual(
          p6Client.querySync('SELECT id FROM projectItems WHERE projectId = ?1', ['secret']),
          [],
        );
        assert.equal(await p6Client.cursor('project:secret'), null);
        // Existing handle becomes an idempotent no-op after evictSlice().
        await hSecret3.unsubscribe();
        console.log('[e2e] Phase 6 unsubscribeAndEvict() & evictSlice() verified');
      } finally {
        await unsubSecretQuery();
      }

      // 13d. executeLocal / executeLocalBatch: local table + FTS5 trigram + querySync JOIN + ProtectedTableWrite
      const batchRes = await p6Client.executeLocalBatch(`
        CREATE TABLE local_notes (
          item_id TEXT PRIMARY KEY NOT NULL,
          body TEXT NOT NULL,
          meta_json TEXT
        );
        CREATE VIRTUAL TABLE local_search_fts USING fts5(
          item_id UNINDEXED,
          content,
          tokenize='trigram'
        );
      `);
      assert.equal(typeof batchRes.rowsAffected, 'number');
      assert.ok(Array.isArray(batchRes.touchedTables));

      const insNote = await p6Client.executeLocal(
        'INSERT INTO local_notes (item_id, body, meta_json) VALUES (?1, ?2, ?3)',
        ['pi-1', 'Supercharged local search note', { pinned: true }],
      );
      assert.equal(insNote.rowsAffected, 1);
      assert.ok(insNote.touchedTables.includes('local_notes'));

      const insFts = await p6Client.executeLocal(
        'INSERT INTO local_search_fts (item_id, content) VALUES (?1, ?2)',
        ['pi-1', 'Alpha roadmap supercharged trigram index'],
      );
      assert.equal(insFts.rowsAffected, 1);
      assert.ok(insFts.touchedTables.includes('local_search_fts'));

      // Direct WAL querySync immediately sees local table + FTS5 trigram + JOIN with synced aliased table!
      const joinedRows = p6Client.querySync(
        `SELECT p.id, p.itemTitle, p.isArchived, n.body
         FROM local_search_fts f
         JOIN projectItems p ON p.id = f.item_id
         JOIN local_notes n ON n.item_id = p.id
         WHERE local_search_fts MATCH ?1`,
        ['rcharged'],
      );
      assert.deepEqual(joinedRows, [
        {
          id: 'pi-1',
          itemTitle: 'Alpha roadmap',
          isArchived: 0,
          body: 'Supercharged local search note',
        },
      ]);

      // ProtectedTableWrite: direct writes to synced tables or _sync_* tables MUST be rejected.
      await assert.rejects(
        () => p6Client.executeLocal("DELETE FROM projectItems WHERE id = 'pi-1'"),
        /protected|not authorized|authoriz/i,
      );
      await assert.rejects(
        () => p6Client.executeLocalBatch("UPDATE projectItems SET itemTitle = 'hacked'"),
        /protected|not authorized|authoriz/i,
      );
      await assert.rejects(
        () => p6Client.executeLocal('DELETE FROM _sync_cursors'),
        /protected|not authorized|authoriz/i,
      );
      console.log('[e2e] Phase 6 executeLocal, executeLocalBatch, FTS5 trigram JOIN & ProtectedTableWrite verified');

      // 13e. subscribeTables: fires with exact local table names on executeLocal and live server delta
      const filteredRecorder = new CallbackRecorder();
      const allRecorder = new CallbackRecorder();

      const unsubFiltered = await p6Client.subscribeTables(
        ['projectItems', 'local_notes'],
        filteredRecorder.push,
      );
      const unsubAll = await p6Client.subscribeTables(null, allRecorder.push);

      // Local write fires both filtered and unfiltered listeners with 'local_notes'.
      const markLocalFiltered = filteredRecorder.mark();
      const markLocalAll = allRecorder.mark();
      await p6Client.executeLocal(
        'INSERT INTO local_notes (item_id, body, meta_json) VALUES (?1, ?2, ?3)',
        ['pi-2', 'Second local note', null],
      );
      const localEvFiltered = await filteredRecorder.waitForSince(
        markLocalFiltered,
        (tables) => tables.includes('local_notes'),
        'filtered local_notes change',
      );
      const localEvAll = await allRecorder.waitForSince(
        markLocalAll,
        (tables) => tables.includes('local_notes'),
        'unfiltered local_notes change',
      );
      assert.ok(localEvFiltered.includes('local_notes'));
      assert.ok(localEvAll.includes('local_notes'));

      // Server delta on target_table 'projectItems' emits exact local table name 'projectItems'.
      const markDeltaFiltered = filteredRecorder.mark();
      const markDeltaAll = allRecorder.mark();
      runPsql(`
        BEGIN;
        INSERT INTO project_items (id, project_id, item_title, is_archived, sort_order)
        VALUES ('pi-live', 'p1', 'Live aliased item', false, 3);

        INSERT INTO sync_outbox (xid, slice, ops, request_id)
        VALUES (
          pg_current_xact_id()::text::bigint,
          'project:p1',
          '[{"op":"upsert","table":"projectItems","id":"pi-live","row":{"id":"pi-live","project_id":"p1","item_title":"Live aliased item","is_archived":false,"sort_order":3}}]'::jsonb,
          'req-phase6-live'
        );
        COMMIT;
      `);
      const p6Wakeup = await fetch(`http://127.0.0.1:${serverPort}/internal/wakeup`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${internalSecret}` },
      });
      assert.equal(p6Wakeup.status, 200);

      const deltaEvFiltered = await filteredRecorder.waitForSince(
        markDeltaFiltered,
        (tables) => tables.includes('projectItems'),
        'filtered server delta on projectItems',
      );
      const deltaEvAll = await allRecorder.waitForSince(
        markDeltaAll,
        (tables) => tables.includes('projectItems'),
        'unfiltered server delta on projectItems',
      );
      assert.deepEqual(deltaEvFiltered, ['projectItems']);
      assert.ok(deltaEvAll.includes('projectItems'));
      assert.ok(!deltaEvAll.includes('project_items'), 'must emit local target table name, not physical table name');

      // Synchronous idempotent unsubscribe stops further callbacks immediately.
      unsubFiltered();
      unsubFiltered();
      const filteredCountBefore = filteredRecorder.events.length;
      const markAfterUnsub = allRecorder.mark();
      await p6Client.executeLocal(
        'UPDATE local_notes SET body = ?1 WHERE item_id = ?2',
        ['Updated note after unsub', 'pi-2'],
      );
      await allRecorder.waitForSince(
        markAfterUnsub,
        (tables) => tables.includes('local_notes'),
        'unfiltered listener still receives updates',
      );
      await sleep(50);
      assert.equal(
        filteredRecorder.events.length,
        filteredCountBefore,
        'unsubscribed table listener must not receive further events',
      );

      // Leave unsubAll active across shutdown to verify clean TSFN & task teardown.
      void unsubAll;
      console.log('[e2e] Phase 6 subscribeTables verified — PASS');
    } finally {
      await p6Client.shutdown();
    }

    // =========================================================================
    // 14. v0.2.0 Single-Engine SQLite N-API Suite:
    //     - WarpSyncClient.openLocal (offline reads, queryAsync, queryRaw, undefined params)
    //     - executeLocalMany, executeUnchecked, executeUncheckedMany
    //     - Diff triggers on synced tables writing to a local diff table
    //     - beginWriteTx (commit, explicit rollback, drop-rollback) & beginReadTx (snapshot isolation)
    //     - connectSync -> live sync -> updateToken -> disconnectSync -> offline R/W -> reconnect
    //     - Concurrent stress test (parallel write tx + parallel reads + live deltas) -> integrity_check === 'ok'
    // =========================================================================
    const v02DbPath = path.join(tmpRoot, 'client-v02-single-engine.sqlite');
    const v02Client = await WarpSyncClient.openLocal({
      dbPath: v02DbPath,
      schema: phase6Schema,
      sliceTables: { project: ['projectItems'] },
      readPoolSize: 4,
    });

    try {
      // 14a. Offline initial status + subscribeStatus push stream
      const initStatus = v02Client.status();
      assert.equal(initStatus.state, 'Disconnected');
      assert.equal(initStatus.connected, false);
      assert.equal(v02Client._native.hasDirectReader(), true);

      const statusRecorder = new CallbackRecorder();
      const unsubStatus = v02Client.subscribeStatus(statusRecorder.push);
      try {
        await statusRecorder.waitForSince(
          0,
          (st) => st.state === 'Disconnected' && st.connected === false,
          'initial Disconnected status',
        );

        // 14b. Local schema + diff triggers on synced `projectItems` table + executeLocalMany + undefined param normalization
        await v02Client.executeLocalBatch(`
          CREATE TABLE local_kv (
            k TEXT PRIMARY KEY NOT NULL,
            v INTEGER NOT NULL,
            note TEXT
          );
          CREATE TABLE _ws_diff_log (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            op TEXT NOT NULL,
            row_id TEXT NOT NULL,
            title TEXT
          );
          CREATE TRIGGER trg_project_items_ai AFTER INSERT ON projectItems BEGIN
            INSERT INTO _ws_diff_log (op, row_id, title) VALUES ('I', NEW.id, NEW.itemTitle);
          END;
          CREATE TRIGGER trg_project_items_au AFTER UPDATE ON projectItems BEGIN
            INSERT INTO _ws_diff_log (op, row_id, title) VALUES ('U', NEW.id, NEW.itemTitle);
          END;
          CREATE TRIGGER trg_project_items_ad AFTER DELETE ON projectItems BEGIN
            INSERT INTO _ws_diff_log (op, row_id, title) VALUES ('D', OLD.id, OLD.itemTitle);
          END;
        `);

        const manyRes = await v02Client.executeLocalMany(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          [
            ['k1', 10, 'first'],
            ['k2', 20, undefined],
            ['k3', 30, null],
          ],
        );
        assert.equal(manyRes.rowsAffected, 3);
        assert.ok(manyRes.touchedTables.includes('local_kv'));

        const kvAsync = await v02Client.queryAsync(
          'SELECT k, v, note FROM local_kv WHERE (?1 IS NULL OR k = ?1) ORDER BY k ASC',
          [undefined],
        );
        assert.deepEqual(kvAsync, [
          { k: 'k1', v: 10, note: 'first' },
          { k: 'k2', v: 20, note: null },
          { k: 'k3', v: 30, note: null },
        ]);

        const kvRaw = await v02Client.queryRaw(
          'SELECT k, v, note FROM local_kv ORDER BY k ASC',
          [],
        );
        assert.deepEqual(kvRaw, {
          columnNames: ['k', 'v', 'note'],
          rows: [
            ['k1', 10, 'first'],
            ['k2', 20, null],
            ['k3', 30, null],
          ],
        });

        // 14c. executeUnchecked & executeUncheckedMany against synced table fire diff triggers & return raw scalars
        const unchk1 = await v02Client.executeUnchecked(
          'INSERT INTO projectItems (id, projectId, itemTitle, isArchived, sortOrder) VALUES (?1, ?2, ?3, ?4, ?5)',
          ['local-pi-1', 'p-local', 'Seeded unchecked 1', false, 1],
        );
        assert.equal(unchk1.rowsAffected, 1);
        const unchkMany = await v02Client.executeUncheckedMany(
          'INSERT INTO projectItems (id, projectId, itemTitle, isArchived, sortOrder) VALUES (?1, ?2, ?3, ?4, ?5)',
          [
            ['local-pi-2', 'p-local', 'Seeded unchecked 2', true, 2],
            ['local-pi-3', 'p-local', 'Seeded unchecked 3', false, 3],
          ],
        );
        assert.equal(unchkMany.rowsAffected, 2);

        const rawSeeded = await v02Client.queryRaw(
          'SELECT id, isArchived, sortOrder FROM projectItems ORDER BY id ASC',
        );
        assert.deepEqual(rawSeeded, {
          columnNames: ['id', 'isArchived', 'sortOrder'],
          rows: [
            ['local-pi-1', 0, 1],
            ['local-pi-2', 1, 2],
            ['local-pi-3', 0, 3],
          ],
        });

        // Verify diff trigger fired for all 3 unchecked inserts on synced table.
        const diffAfterSeed = await v02Client.queryRaw(
          'SELECT op, row_id FROM _ws_diff_log ORDER BY seq ASC',
        );
        assert.deepEqual(diffAfterSeed.rows, [
          ['I', 'local-pi-1'],
          ['I', 'local-pi-2'],
          ['I', 'local-pi-3'],
        ]);

        // Clean up local seeded rows before connecting live sync.
        await v02Client.executeUnchecked('DELETE FROM projectItems WHERE projectId = ?1', [
          'p-local',
        ]);
        await v02Client.executeLocal('DELETE FROM _ws_diff_log');

        // 14d. beginWriteTx: commit + explicit rollback + drop-rollback (via GC)
        const wtxCommit = await v02Client.beginWriteTx();
        assert.ok(wtxCommit instanceof WriteTransactionHandle);
        await wtxCommit.executeLocal(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          ['tx-1', 100, undefined],
        );
        await wtxCommit.executeLocalMany(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          [
            ['tx-2', 200, 'batch'],
            ['tx-3', 300, null],
          ],
        );
        await wtxCommit.executeLocalBatch(
          "INSERT INTO local_kv (k, v, note) VALUES ('tx-4', 400, 'from-batch');",
        );
        const insideTxRows = await wtxCommit.query(
          'SELECT k, v FROM local_kv WHERE k LIKE ?1 ORDER BY k ASC',
          ['tx-%'],
        );
        assert.equal(insideTxRows.length, 4);
        const insideTxRaw = await wtxCommit.queryRaw(
          'SELECT COUNT(*) AS cnt FROM local_kv',
        );
        assert.deepEqual(insideTxRaw.rows, [[7]]);
        await wtxCommit.commit();
        await assert.rejects(() => wtxCommit.commit(), /closed/i);
        await assert.rejects(() => wtxCommit.query('SELECT 1'), /closed/i);

        // Explicit rollback discards all writes cleanly.
        const wtxRollback = await v02Client.beginWriteTx();
        await wtxRollback.executeLocal(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          ['rb-1', 999, 'rolled-back'],
        );
        await wtxRollback.rollback();
        await assert.rejects(() => wtxRollback.rollback(), /closed/i);

        // Drop without commit/rollback: trigger V8 GC and verify automatic rollback releases actor lock.
        v8.setFlagsFromString('--expose_gc');
        const forceGc = vm.runInNewContext('gc');
        await (async () => {
          let abandoned = await v02Client.beginWriteTx();
          await abandoned.executeLocal(
            'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
            ['drop-rb-1', 777, 'abandoned'],
          );
          abandoned = null;
        })();
        for (let i = 0; i < 10; i++) {
          forceGc();
          await sleep(15);
        }

        const afterDropCheck = await v02Client.queryRaw(
          "SELECT COUNT(*) FROM local_kv WHERE k IN ('rb-1', 'drop-rb-1')",
        );
        assert.deepEqual(afterDropCheck.rows, [[0]], 'rolled-back and dropped write tx rows must not persist');

        // 14e. beginReadTx: consistent snapshot isolation across concurrent writes + idempotent finish
        const rtx = await v02Client.beginReadTx();
        assert.ok(rtx instanceof ReadTransactionHandle);
        const snap1 = await rtx.query('SELECT COUNT(*) AS cnt FROM local_kv');
        assert.equal(snap1[0].cnt, 7);

        // Write concurrently on the writer actor while read tx holds its snapshot.
        await v02Client.executeLocal(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          ['after-snap', 800, 'new'],
        );
        const snap2 = await rtx.queryRaw('SELECT COUNT(*) FROM local_kv');
        assert.deepEqual(snap2.rows, [[7]], 'ReadTransactionHandle must keep snapshot isolation');
        await rtx.finish();
        await rtx.finish(); // idempotent

        const postFinishCount = await v02Client.queryRaw('SELECT COUNT(*) FROM local_kv');
        assert.deepEqual(postFinishCount.rows, [[8]]);
        console.log('[e2e] v0.2.0 openLocal, queryAsync, queryRaw, executeLocalMany, executeUnchecked, diff triggers, WriteTx & ReadTx verified');

        // 14f. connectSync -> live sync -> updateToken -> disconnectSync -> offline R/W -> reconnect
        const markBeforeConnect = statusRecorder.mark();
        await v02Client.connectSync({
          wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
          clientId: 'node-e2e-v02-single-engine',
          token: phase6IdentityToken,
          slices: ['project:p1'],
          connectTimeoutMs: 5000,
        });
        await v02Client.waitSynced(5000);
        await statusRecorder.waitForSince(
          markBeforeConnect,
          (st) => st.state === 'Synced' && st.connected === true,
          'v02 connectSync Synced',
        );

        // updateToken works cleanly after connectSync.
        await v02Client.updateToken(phase6IdentityToken, ['project:p1']);

        const syncedP1 = await v02Client.queryAsync(
          'SELECT id, itemTitle, isArchived FROM projectItems WHERE projectId = ?1 ORDER BY id ASC',
          ['p1'],
        );
        assert.ok(syncedP1.length >= 3, `expected >=3 p1 rows after connectSync, got ${syncedP1.length}`);
        assert.equal(syncedP1.find((r) => r.id === 'pi-2')?.isArchived, 1);

        // Diff trigger fired for snapshot inserts onto synced `projectItems` table!
        const diffFromSync = await v02Client.queryRaw(
          'SELECT COUNT(*) FROM _ws_diff_log WHERE op = ?1',
          ['I'],
        );
        assert.ok(diffFromSync.rows[0][0] >= 3, 'diff trigger must capture sync snapshot inserts');

        // disconnectSync stops WebSocket while keeping local SQLite alive.
        const markBeforeDisconnect = statusRecorder.mark();
        await v02Client.disconnectSync();
        await statusRecorder.waitForSince(
          markBeforeDisconnect,
          (st) => st.state === 'Disconnected' && st.connected === false,
          'v02 disconnectSync Disconnected',
        );

        // Offline local writes & reads still work cleanly after disconnectSync.
        await v02Client.executeLocal(
          'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
          ['offline-after-disc', 900, 'works'],
        );
        const offlineRead = await v02Client.queryRaw(
          'SELECT v FROM local_kv WHERE k = ?1',
          ['offline-after-disc'],
        );
        assert.deepEqual(offlineRead.rows, [[900]]);

        // Reconnect via connectSync and verify live delta delivery + concurrent stress test!
        const markBeforeReconnect = statusRecorder.mark();
        await v02Client.connectSync({
          wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
          clientId: 'node-e2e-v02-single-engine',
          token: phase6IdentityToken,
          slices: ['project:p1'],
          connectTimeoutMs: 5000,
        });
        await v02Client.waitSynced(5000);
        await statusRecorder.waitForSince(
          markBeforeReconnect,
          (st) => st.state === 'Synced' && st.connected === true,
          'v02 reconnect Synced',
        );

        // 14g. Concurrent stress test: parallel beginWriteTx + parallel queryAsync/queryRaw/beginReadTx + live sync deltas
        const stressWriteWorkers = Array.from({ length: 4 }, (_, w) =>
          (async () => {
            for (let i = 0; i < 15; i++) {
              const tx = await v02Client.beginWriteTx();
              await tx.executeLocal(
                'INSERT INTO local_kv (k, v, note) VALUES (?1, ?2, ?3)',
                [`stress-w${w}-${i}`, w * 100 + i, `worker-${w}`],
              );
              const check = await tx.queryRaw(
                'SELECT v FROM local_kv WHERE k = ?1',
                [`stress-w${w}-${i}`],
              );
              assert.deepEqual(check.rows, [[w * 100 + i]]);
              await tx.commit();
            }
          })(),
        );

        const stressReadWorkers = Array.from({ length: 4 }, () =>
          (async () => {
            for (let i = 0; i < 20; i++) {
              const rows = await v02Client.queryAsync(
                'SELECT id, itemTitle FROM projectItems ORDER BY id ASC',
              );
              assert.ok(rows.length >= 3);
              const rawCount = await v02Client.queryRaw('SELECT COUNT(*) FROM local_kv');
              assert.ok(rawCount.rows[0][0] >= 9);
              const r = await v02Client.beginReadTx();
              const snapA = await r.queryRaw('SELECT COUNT(*) FROM local_kv');
              const snapB = await r.queryRaw('SELECT COUNT(*) FROM local_kv');
              assert.deepEqual(snapA.rows, snapB.rows);
              await r.finish();
            }
          })(),
        );

        const stressLiveDeltas = (async () => {
          for (let d = 1; d <= 5; d++) {
            const rowId = `pi-stress-${d}`;
            runPsql(`
              BEGIN;
              INSERT INTO project_items (id, project_id, item_title, is_archived, sort_order)
              VALUES ('${rowId}', 'p1', 'Stress delta ${d}', false, ${100 + d});
              INSERT INTO sync_outbox (xid, slice, ops, request_id)
              VALUES (
                pg_current_xact_id()::text::bigint,
                'project:p1',
                '[{"op":"upsert","table":"projectItems","id":"${rowId}","row":{"id":"${rowId}","project_id":"p1","item_title":"Stress delta ${d}","is_archived":false,"sort_order":${100 + d}}}]'::jsonb,
                'req-stress-${d}'
              );
              COMMIT;
            `);
            const res = await fetch(`http://127.0.0.1:${serverPort}/internal/wakeup`, {
              method: 'POST',
              headers: { Authorization: `Bearer ${internalSecret}` },
            });
            assert.equal(res.status, 200);
            await sleep(20);
          }
        })();

        await Promise.all([...stressWriteWorkers, ...stressReadWorkers, stressLiveDeltas]);

        // Wait until all 5 stress deltas have arrived locally.
        const stressDeadline = Date.now() + 5000;
        let stressSyncedCount = 0;
        while (Date.now() < stressDeadline) {
          const res = await v02Client.queryRaw(
            "SELECT COUNT(*) FROM projectItems WHERE id LIKE 'pi-stress-%'",
          );
          stressSyncedCount = res.rows[0][0];
          if (stressSyncedCount === 5) break;
          await sleep(25);
        }
        assert.equal(stressSyncedCount, 5, 'all 5 live stress deltas must arrive');

        const totalStressKv = await v02Client.queryRaw(
          "SELECT COUNT(*) FROM local_kv WHERE k LIKE 'stress-%'",
        );
        assert.equal(totalStressKv.rows[0][0], 60, 'all 4x15 concurrent WriteTx commits must persist');

        // PRAGMA integrity_check MUST strictly equal 'ok'!
        const integrity = await v02Client.queryRaw('PRAGMA integrity_check');
        assert.deepEqual(
          integrity.rows,
          [['ok']],
          `PRAGMA integrity_check failed: ${JSON.stringify(integrity)}`,
        );
        console.log('[e2e] v0.2.0 connectSync/disconnectSync/reconnect & concurrent stress test (PRAGMA integrity_check = ok) — PASS');
      } finally {
        unsubStatus();
      }
    } finally {
      await v02Client.shutdown();
    }

    // =========================================================================
    // Native SQLite channel disk cache (LRU, persistence, zero-copy safety, validation)
    // =========================================================================
    console.log('[e2e] verifying native SQLite channel disk cache...');
    const chCacheDbPath = path.join(tmpRoot, 'channel-cache-e2e.sqlite');
    const chCacheSchema = {
      tables: [
        {
          name: 'items',
          columns: [{ name: 'title', col_type: 'Text', nullable: false }],
          indexes: [],
        },
      ],
    };

    const cc1 = await WarpSyncClient.openLocal({
      dbPath: chCacheDbPath,
      schema: chCacheSchema,
      channelCacheMaxBytes: 200,
    });
    try {
      assert.equal(await cc1.readChannelCache('doc:a'), null);

      const bufA = Buffer.alloc(80, 0xaa);
      const bufB = Buffer.alloc(80, 0xbb);
      // Test Uint8Array subarray with non-zero byteOffset AND immediate mutation after call
      // to verify synchronous JS-thread copy before Tokio handoff.
      const backing = new Uint8Array(100).fill(0xcc);
      const subC = backing.subarray(10, 90); // 80 bytes at offset 10

      await cc1.writeChannelCache('doc:a', 'gen-1', bufA);
      await cc1.writeChannelCache('doc:b', 'gen-1', bufB);

      // Touch doc:a via read so doc:b becomes the LRU victim.
      const gotA = await cc1.readChannelCache('doc:a');
      assert.equal(gotA.generation, 'gen-1');
      assert.ok(Buffer.isBuffer(gotA.state));
      assert.deepEqual(gotA.state, bufA);

      // Kick off write with subarray and immediately overwrite backing buffer synchronously!
      const writeCPromise = cc1.writeChannelCache('doc:c', 'gen-2', subC);
      backing.fill(0x00);
      await writeCPromise;

      // doc:b must be evicted; doc:a and doc:c (with original 0xcc bytes!) must remain.
      assert.equal(await cc1.readChannelCache('doc:b'), null);
      assert.deepEqual((await cc1.readChannelCache('doc:a')).state, bufA);
      const gotC = await cc1.readChannelCache('doc:c');
      assert.equal(gotC.generation, 'gen-2');
      assert.deepEqual(gotC.state, Buffer.alloc(80, 0xcc));

      // Oversized entry deletes only itself without wiping doc:c.
      await cc1.writeChannelCache('doc:a', 'gen-3', Buffer.alloc(201, 0xff));
      assert.equal(await cc1.readChannelCache('doc:a'), null);
      assert.deepEqual((await cc1.readChannelCache('doc:c')).state, Buffer.alloc(80, 0xcc));
    } finally {
      await cc1.shutdown();
    }

    // Reopen and verify persistence, removeChannelCache, and clearChannelCache.
    const cc2 = await WarpSyncClient.openLocal({
      dbPath: chCacheDbPath,
      schema: chCacheSchema,
    });
    try {
      const persisted = await cc2.readChannelCache('doc:c');
      assert.equal(persisted.generation, 'gen-2');
      assert.deepEqual(persisted.state, Buffer.alloc(80, 0xcc));

      await cc2.removeChannelCache('doc:c');
      assert.equal(await cc2.readChannelCache('doc:c'), null);

      await cc2.writeChannelCache('doc:x', 'g1', Buffer.from([0, 1, 2, 255]));
      await cc2.clearChannelCache();
      assert.equal(await cc2.readChannelCache('doc:x'), null);
    } finally {
      await cc2.shutdown();
    }

    // channelCacheMaxBytes: 0 disables writes and clears existing entries on open.
    const cc3 = await WarpSyncClient.openLocal({
      dbPath: chCacheDbPath,
      schema: chCacheSchema,
      channelCacheMaxBytes: 0,
    });
    try {
      await cc3.writeChannelCache('doc:z', 'g1', Buffer.from('disabled'));
      assert.equal(await cc3.readChannelCache('doc:z'), null);
    } finally {
      await cc3.shutdown();
    }

    // Invalid channelCacheMaxBytes / maxSyncedChannelBytes values reject cleanly.
    for (const bad of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 2]) {
      await assert.rejects(
        () => WarpSyncClient.openLocal({ schema: chCacheSchema, channelCacheMaxBytes: bad }),
        /channelCacheMaxBytes/,
        `expected channelCacheMaxBytes=${bad} to reject`,
      );
      await assert.rejects(
        () =>
          WarpSyncClient.connect({
            wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
            clientId: 'bad-sync-bytes',
            token,
            slices: ['workspace:ws1'],
            schema,
            maxSyncedChannelBytes: bad,
          }),
        /maxSyncedChannelBytes/,
        `expected maxSyncedChannelBytes=${bad} to reject`,
      );
    }

    // Valid & invalid maxSyncedChannelBytes options + syncChannels() on connectSync().
    const scClient = await WarpSyncClient.openLocal({
      schema,
      channelCacheMaxBytes: 1024 * 1024,
    });
    try {
      for (const bad of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 2]) {
        await assert.rejects(
          () =>
            scClient.connectSync({
              wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
              clientId: 'bad-connect-sync-bytes',
              token,
              slices: ['workspace:ws1'],
              maxSyncedChannelBytes: bad,
            }),
          /maxSyncedChannelBytes/,
          `expected connectSync maxSyncedChannelBytes=${bad} to reject`,
        );
      }
      // Calling syncChannels() before connectSync() queues cleanly without throwing.
      await scClient.syncChannels(['doc:offline-1'], 'workspace:ws1');
      await scClient.syncChannels([], 'workspace:ws1');
      await scClient.connectSync({
        wsUrl: `ws://127.0.0.1:${serverPort}/sync/ws`,
        clientId: 'channel-sync-opts-client',
        token,
        slices: ['workspace:ws1'],
        maxSyncedChannelBytes: 512 * 1024,
      });
      await scClient.waitSynced(5000);
      await scClient.syncChannels(['doc:online-1']);
      await scClient.disconnectSync();
    } finally {
      await scClient.shutdown();
    }
    console.log('[e2e] native SQLite channel disk cache & client-driven channel sync — PASS');
  } finally {
    if (unsub) {
      try {
        await unsub();
      } catch {}
    }
    if (client) {
      try {
        await client.shutdown();
      } catch {}
    }
    if (serverProc) {
      await stopChild(serverProc);
    }
    if (pgStarted) {
      try {
        execFileSync(pgCtl, ['-D', pgDataDir, '-m', 'fast', 'stop'], {
          stdio: 'pipe',
        });
      } catch {}
    }
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {}
  }
}

main().catch((err) => {
  console.error('[e2e] FAILED:', err);
  process.exitCode = 1;
});

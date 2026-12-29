import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import { createRequire } from 'node:module';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';

import {
  WARPSYNC_MIGRATION_SQL,
  INSERT_OUTBOX_SQL,
  INSERT_SETTLED_REQUEST_SQL,
  SET_REQUEST_ID_SQL,
  SUPPRESS_OUTBOX_SQL,
  upsert,
  patch,
  del,
  writeSyncOutbox,
  TxOutboxCollector,
  setRequestId,
  withRequestId,
  suppressOutbox,
  notifyWakeup,
  revokeSlice,
  revokeSubject,
  disconnectClient,
  signSliceJwt,
  signIdentityJwt,
} from './index.mjs';

const require = createRequire(import.meta.url);

function findPostgresBinDir() {
  const candidates = [
    process.env.PG_BIN_DIR,
    '/opt/homebrew/opt/postgresql@18/bin',
    '/usr/local/opt/postgresql@18/bin',
    '/opt/homebrew/opt/postgresql@17/bin',
    '/opt/homebrew/opt/postgresql@16/bin',
    '/opt/homebrew/bin',
    '/usr/local/bin',
    '/usr/bin',
  ].filter(Boolean);

  for (const dir of candidates) {
    if (
      fs.existsSync(path.join(dir, 'initdb')) &&
      fs.existsSync(path.join(dir, 'pg_ctl')) &&
      fs.existsSync(path.join(dir, 'psql'))
    ) {
      return dir;
    }
  }
  return null;
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

function sqlLiteral(val) {
  if (val === null || val === undefined) return 'NULL';
  if (typeof val === 'number' || typeof val === 'bigint') return String(val);
  return `'${String(val).replaceAll("'", "''")}'`;
}

function interpolatePgParams(sql, params = []) {
  return sql.replace(/\$(\d+)/g, (_, idxStr) => {
    const idx = Number(idxStr) - 1;
    return sqlLiteral(params[idx]);
  });
}

test('CJS and ESM exports match identically', () => {
  const cjs = require('./index.cjs');
  assert.equal(cjs.WARPSYNC_MIGRATION_SQL, WARPSYNC_MIGRATION_SQL);
  assert.equal(cjs.INSERT_OUTBOX_SQL, INSERT_OUTBOX_SQL);
  assert.equal(cjs.INSERT_SETTLED_REQUEST_SQL, INSERT_SETTLED_REQUEST_SQL);
  assert.equal(cjs.SET_REQUEST_ID_SQL, SET_REQUEST_ID_SQL);
  assert.equal(cjs.SUPPRESS_OUTBOX_SQL, SUPPRESS_OUTBOX_SQL);
  assert.equal(typeof cjs.upsert, 'function');
  assert.equal(typeof cjs.patch, 'function');
  assert.equal(typeof cjs.del, 'function');
  assert.equal(typeof cjs.writeSyncOutbox, 'function');
  assert.equal(typeof cjs.TxOutboxCollector, 'function');
  assert.equal(typeof cjs.setRequestId, 'function');
  assert.equal(typeof cjs.withRequestId, 'function');
  assert.equal(typeof cjs.suppressOutbox, 'function');
  assert.equal(typeof cjs.notifyWakeup, 'function');
  assert.equal(typeof cjs.revokeSlice, 'function');
  assert.equal(typeof cjs.revokeSubject, 'function');
  assert.equal(typeof cjs.disconnectClient, 'function');
  assert.equal(typeof cjs.signSliceJwt, 'function');
  assert.equal(typeof cjs.signIdentityJwt, 'function');
});

test('WARPSYNC_MIGRATION_SQL defines all outbox, retention, and trigger metadata tables', () => {
  assert.match(WARPSYNC_MIGRATION_SQL, /CREATE TABLE IF NOT EXISTS sync_outbox\b/);
  assert.match(WARPSYNC_MIGRATION_SQL, /PRIMARY KEY \(xid, slice\)/);
  assert.match(WARPSYNC_MIGRATION_SQL, /idx_sync_outbox_slice_published_seq/);
  assert.match(WARPSYNC_MIGRATION_SQL, /CREATE TABLE IF NOT EXISTS sync_outbox_meta\b/);
  assert.match(WARPSYNC_MIGRATION_SQL, /retention_floor BIGINT NOT NULL DEFAULT 0/);
  assert.match(WARPSYNC_MIGRATION_SQL, /CREATE TABLE IF NOT EXISTS sync_settled_requests\b/);
  assert.match(WARPSYNC_MIGRATION_SQL, /PRIMARY KEY \(slice, request_id\)/);
  assert.match(WARPSYNC_MIGRATION_SQL, /idx_sync_settled_requests_slice_xid/);
  assert.match(WARPSYNC_MIGRATION_SQL, /CREATE TABLE IF NOT EXISTS sync_trigger_meta\b/);
});

test('RowOp builders produce exact wire shapes and validate arguments', () => {
  assert.deepEqual(upsert('tasks', 't1', { title: 'Ship SDK', done: false }), {
    op: 'upsert',
    table: 'tasks',
    id: 't1',
    row: { title: 'Ship SDK', done: false },
  });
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

  assert.throws(() => upsert('', 't1', {}), TypeError);
  assert.throws(() => upsert('tasks', '', {}), TypeError);
  assert.throws(() => upsert('tasks', 't1', []), TypeError);
  assert.throws(() => patch('tasks', 't1', null), TypeError);
  assert.throws(() => del('tasks', ''), TypeError);
});

test('signSliceJwt creates verifiable HS256 JWT matching warpsync-server Hs256JwtAuth', () => {
  const secret = 'super-secret-signing-key';
  const token = signSliceJwt({
    secret,
    subject: 'user-42',
    slices: ['workspace:ws1', 'user:user-42'],
    ttlSecs: 600,
    nowSecs: 1_700_000_000,
  });

  const parts = token.split('.');
  assert.equal(parts.length, 3);

  const [headerB64, payloadB64, sigB64] = parts;
  const header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8'));
  const payload = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));

  assert.deepEqual(header, { alg: 'HS256', typ: 'JWT' });
  assert.deepEqual(payload, {
    sub: 'user-42',
    slices: ['workspace:ws1', 'user:user-42'],
    exp: 1_700_000_600,
  });

  const expectedSig = crypto
    .createHmac('sha256', secret)
    .update(`${headerB64}.${payloadB64}`)
    .digest('base64url');
  assert.equal(sigB64, expectedSig);

  // Default TTL is 3600s.
  const before = Math.floor(Date.now() / 1000);
  const defaultTok = signSliceJwt({ secret, subject: 'u1', slices: ['s1'] });
  const defaultPayload = JSON.parse(
    Buffer.from(defaultTok.split('.')[1], 'base64url').toString('utf8'),
  );
  assert.ok(defaultPayload.exp >= before + 3599 && defaultPayload.exp <= before + 3605);

  // Reject invalid arguments.
  assert.throws(() => signSliceJwt({ secret: '', subject: 'u1', slices: [] }), TypeError);
  assert.throws(() => signSliceJwt({ secret, subject: '', slices: [] }), TypeError);
  assert.throws(() => signSliceJwt({ secret, subject: 'u1', slices: 'not-array' }), TypeError);
  assert.throws(
    () => signSliceJwt({ secret, subject: 'u1', slices: [], ttlSecs: 0 }),
    TypeError,
  );
});

test('signIdentityJwt creates verifiable HS256 identity-only JWT without slices claim', () => {
  const secret = 'identity-signing-secret';
  const before = Math.floor(Date.now() / 1000);
  const token = signIdentityJwt(secret, 'alice-99');

  const parts = token.split('.');
  assert.equal(parts.length, 3);

  const [headerB64, payloadB64, sigB64] = parts;
  const header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8'));
  const payload = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));

  assert.deepEqual(header, { alg: 'HS256', typ: 'JWT' });
  assert.equal(payload.sub, 'alice-99');
  assert.equal('slices' in payload, false);
  assert.deepEqual(Object.keys(payload).sort(), ['exp', 'sub']);
  assert.ok(payload.exp >= before + 899 && payload.exp <= before + 905);

  const expectedSig = crypto
    .createHmac('sha256', secret)
    .update(`${headerB64}.${payloadB64}`)
    .digest('base64url');
  assert.equal(sigB64, expectedSig);

  // Custom TTL.
  const customBefore = Math.floor(Date.now() / 1000);
  const customTok = signIdentityJwt(Buffer.from(secret), 'bob-1', 120);
  const customPayload = JSON.parse(
    Buffer.from(customTok.split('.')[1], 'base64url').toString('utf8'),
  );
  assert.equal(customPayload.sub, 'bob-1');
  assert.equal('slices' in customPayload, false);
  assert.ok(customPayload.exp >= customBefore + 119 && customPayload.exp <= customBefore + 125);

  // Reject invalid arguments.
  assert.throws(() => signIdentityJwt('', 'u1'), TypeError);
  assert.throws(() => signIdentityJwt(secret, ''), TypeError);
  assert.throws(() => signIdentityJwt(secret, 'u1', 0), TypeError);
  assert.throws(() => signIdentityJwt(secret, 'u1', -10), TypeError);
  assert.throws(() => signIdentityJwt(secret, 'u1', Number.NaN), TypeError);
});

test('writeSyncOutbox executes exact SQL and params for pg, postgres.js, and client objects', async () => {
  const calls = [];
  const pgQuery = async (sql, params) => {
    calls.push({ sql, params });
    if (sql.includes('INSERT INTO sync_outbox')) {
      return { rows: [{ xid: '9007199254740993' }] };
    }
    return { rows: [] };
  };

  const ops = [upsert('tasks', 't1', { id: 't1', title: 'One' })];
  const xid = await writeSyncOutbox(pgQuery, {
    slice: 'workspace:ws1',
    ops,
    requestId: 'req-123',
  });

  assert.equal(xid, 9007199254740993n);
  assert.equal(calls.length, 2);
  assert.equal(calls[0].sql, INSERT_OUTBOX_SQL);
  assert.deepEqual(calls[0].params, ['workspace:ws1', JSON.stringify(ops), 'req-123']);
  assert.equal(calls[1].sql, INSERT_SETTLED_REQUEST_SQL);
  assert.deepEqual(calls[1].params, ['workspace:ws1', 'req-123', '9007199254740993']);

  // Without requestId, only sync_outbox is written (and postgres.js array shape works).
  const callsNoReq = [];
  const postgresJsQuery = async (sql, params) => {
    callsNoReq.push({ sql, params });
    return [{ xid: 42 }];
  };
  const xid2 = await writeSyncOutbox(postgresJsQuery, {
    slice: 'workspace:ws2',
    ops: [del('tasks', 't9')],
  });
  assert.equal(xid2, 42n);
  assert.equal(callsNoReq.length, 1);
  assert.deepEqual(callsNoReq[0].params, [
    'workspace:ws2',
    JSON.stringify([del('tasks', 't9')]),
    null,
  ]);

  // Client object `{ query }` shape also works.
  const clientCalls = [];
  const pgClient = {
    async query(sql, params) {
      clientCalls.push({ sql, params });
      return { rows: [{ xid: 77n }] };
    },
  };
  const xid3 = await writeSyncOutbox(pgClient, {
    slice: 'user:u1',
    ops: [patch('prefs', 'p1', { theme: 'dark' })],
  });
  assert.equal(xid3, 77n);
  assert.equal(clientCalls.length, 1);

  // postgres.js TransactionSql is BOTH callable (tagged template) AND has `.unsafe(sql, params)`.
  // Ensure `.unsafe` is chosen over invoking the tagged-template function directly.
  const unsafeCalls = [];
  const postgresJsTx = Object.assign(
    function taggedTemplate() {
      throw new Error('tagged template function must not be called directly');
    },
    {
      async unsafe(sql, params) {
        unsafeCalls.push({ sql, params });
        return [{ xid: 88 }];
      },
    },
  );
  const xid4 = await writeSyncOutbox(postgresJsTx, {
    slice: 'user:u2',
    ops: [del('prefs', 'p2')],
  });
  assert.equal(xid4, 88n);
  assert.equal(unsafeCalls.length, 1);
  assert.equal(unsafeCalls[0].sql, INSERT_OUTBOX_SQL);
});

test('setRequestId, withRequestId, and suppressOutbox support pg, postgres.js, Drizzle, and query functions', async () => {
  // 1. pg client (`{ query }`)
  const pgCalls = [];
  const pgTx = {
    async query(sql, params) {
      pgCalls.push({ sql, params });
      return { rows: [{ set_config: params?.[0] ?? '1' }] };
    },
  };
  await setRequestId(pgTx, 'req-pg-42');
  await setRequestId(pgTx, null);
  await suppressOutbox(pgTx);

  assert.deepEqual(pgCalls, [
    { sql: SET_REQUEST_ID_SQL, params: ['req-pg-42'] },
    { sql: SET_REQUEST_ID_SQL, params: [''] },
    { sql: SUPPRESS_OUTBOX_SQL, params: [] },
  ]);

  // 2. postgres.js TransactionSql (callable function with `.unsafe`)
  const pjsCalls = [];
  const pjsTx = Object.assign(
    function taggedTemplate() {
      throw new Error('postgres.js tagged template must not be invoked directly');
    },
    {
      async unsafe(sql, params) {
        pjsCalls.push({ sql, params });
        return [{ set_config: params?.[0] ?? '1' }];
      },
    },
  );
  const pjsResult = await withRequestId(pjsTx, 'req-pjs-7', async (tx) => {
    assert.equal(tx, pjsTx);
    pjsCalls.push({ sql: 'APP_QUERY', params: [] });
    return { id: 'task-7' };
  });
  assert.deepEqual(pjsResult, { id: 'task-7' });
  await suppressOutbox(pjsTx);

  assert.deepEqual(pjsCalls, [
    { sql: SET_REQUEST_ID_SQL, params: ['req-pjs-7'] },
    { sql: 'APP_QUERY', params: [] },
    { sql: SUPPRESS_OUTBOX_SQL, params: [] },
  ]);

  // 3. Drizzle transaction (`tx.query` is an object of relational builders, `tx.session.client` is pg/postgres.js)
  const drizzleCalls = [];
  const drizzleTx = {
    query: { tasks: { findMany: async () => [] } },
    session: {
      client: {
        async unsafe(sql, params) {
          drizzleCalls.push({ sql, params });
          return [];
        },
      },
    },
  };
  const drizzleResult = await withRequestId(drizzleTx, 'req-drizzle-1', async (tx) => {
    assert.equal(tx, drizzleTx);
    return 'ok-drizzle';
  });
  assert.equal(drizzleResult, 'ok-drizzle');
  await suppressOutbox(drizzleTx);
  assert.deepEqual(drizzleCalls, [
    { sql: SET_REQUEST_ID_SQL, params: ['req-drizzle-1'] },
    { sql: SUPPRESS_OUTBOX_SQL, params: [] },
  ]);

  // 4. Drizzle session fallback via `prepareQuery` when `session.client` is absent
  const preparedCalls = [];
  const drizzlePrepareTx = {
    query: {},
    _: {
      session: {
        prepareQuery(q) {
          return {
            async execute() {
              preparedCalls.push(q);
              return [];
            },
          };
        },
      },
    },
  };
  await setRequestId(drizzlePrepareTx, 'req-prep-1');
  assert.deepEqual(preparedCalls, [{ sql: SET_REQUEST_ID_SQL, params: ['req-prep-1'] }]);

  // 5. withRequestId skips set_config when requestId is null/undefined/'' and still runs fn(tx)
  const skippedCalls = [];
  const skippedTx = async (sql, params) => {
    skippedCalls.push({ sql, params });
    return [];
  };
  assert.equal(await withRequestId(skippedTx, null, async () => 1), 1);
  assert.equal(await withRequestId(skippedTx, undefined, async () => 2), 2);
  assert.equal(await withRequestId(skippedTx, '', async () => 3), 3);
  assert.equal(skippedCalls.length, 0);

  // 6. Error propagation and argument validation
  await assert.rejects(
    () =>
      withRequestId(skippedTx, 'req-err', async () => {
        throw new Error('boom');
      }),
    /boom/,
  );
  assert.equal(skippedCalls.length, 1);

  await assert.rejects(() => setRequestId(null, 'req-1'), TypeError);
  await assert.rejects(() => setRequestId(pgTx, 123), TypeError);
  await assert.rejects(() => withRequestId(pgTx, 'req-1', null), TypeError);
  await assert.rejects(() => withRequestId(null, null, async () => {}), TypeError);
  await assert.rejects(() => withRequestId(pgTx, 42, async () => {}), TypeError);
  await assert.rejects(() => suppressOutbox({}), TypeError);
});

test('TxOutboxCollector buffers per slice, flushes in sorted order, and clears', async () => {
  const collector = new TxOutboxCollector('req-tx-1');
  assert.equal(collector.isEmpty(), true);
  assert.equal(collector.sliceCount(), 0);
  assert.equal(collector.opCount(), 0);

  // Empty flush is a no-op returning null.
  assert.equal(
    await collector.flush(() => {
      throw new Error('should not be called');
    }),
    null,
  );

  collector
    .push('workspace:ws2', upsert('tasks', 't2', { title: 'Second' }))
    .extend('workspace:ws1', [
      upsert('tasks', 't1', { title: 'First' }),
      patch('tasks', 't1', { done: true }),
    ]);

  assert.equal(collector.isEmpty(), false);
  assert.equal(collector.sliceCount(), 2);
  assert.equal(collector.opCount(), 3);

  const calls = [];
  const query = async (sql, params) => {
    calls.push({ sql, params });
    return { rows: [{ xid: '555' }] };
  };

  const flushedXid = await collector.flush(query);
  assert.equal(flushedXid, 555n);
  assert.equal(collector.isEmpty(), true);
  assert.equal(collector.opCount(), 0);

  // 2 slices * (outbox + settled_requests) = 4 queries, sorted workspace:ws1 then workspace:ws2.
  assert.equal(calls.length, 4);
  assert.equal(calls[0].params[0], 'workspace:ws1');
  assert.equal(JSON.parse(calls[0].params[1]).length, 2);
  assert.equal(calls[1].params[0], 'workspace:ws1');
  assert.equal(calls[1].params[1], 'req-tx-1');
  assert.equal(calls[2].params[0], 'workspace:ws2');
  assert.equal(JSON.parse(calls[2].params[1]).length, 1);
  assert.equal(calls[3].params[0], 'workspace:ws2');
  assert.equal(calls[3].params[1], 'req-tx-1');
});

test('notifyWakeup, revokeSlice, revokeSubject, and disconnectClient send expected HTTP requests and handle errors', async () => {
  const received = [];
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const bodyStr = Buffer.concat(chunks).toString('utf8');
      received.push({
        method: req.method,
        url: req.url,
        auth: req.headers.authorization,
        contentType: req.headers['content-type'],
        body: bodyStr ? JSON.parse(bodyStr) : null,
      });

      if (req.headers.authorization !== 'Bearer top-secret') {
        res.writeHead(401, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'unauthorized' }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}///`;

  try {
    const wRes = await notifyWakeup(baseUrl, 'top-secret');
    assert.deepEqual(wRes, { ok: true });

    const r1 = await revokeSlice(baseUrl, { slice: 'workspace:ws1' }, 'top-secret');
    assert.deepEqual(r1, { ok: true });

    const r2 = await revokeSlice(
      baseUrl,
      { slice: 'workspace:ws1', clientId: 'client-9' },
      'top-secret',
    );
    assert.deepEqual(r2, { ok: true });

    const r3 = await revokeSlice(
      baseUrl,
      { slice: 'workspace:ws1', subject: 'user-42' },
      'top-secret',
    );
    assert.deepEqual(r3, { ok: true });

    const r4 = await revokeSubject(baseUrl, 'user-42', 'top-secret');
    assert.deepEqual(r4, { ok: true });

    const r5 = await disconnectClient(baseUrl, 'client-9', 'top-secret');
    assert.deepEqual(r5, { ok: true });

    // Explicit null / undefined mean omitted and send `{ slice }`.
    const r6 = await revokeSlice(
      baseUrl,
      { slice: 'workspace:ws1', clientId: null, subject: undefined },
      'top-secret',
    );
    assert.deepEqual(r6, { ok: true });

    await assert.rejects(
      () => notifyWakeup(baseUrl, 'wrong-secret'),
      /HTTP 401/,
    );
    const countBeforeInvalid = received.length;
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', clientId: 'c1', subject: 'u1' }),
      TypeError,
    );
    await assert.rejects(() => revokeSlice(baseUrl, { slice: '   ' }), TypeError);
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', subject: '' }),
      TypeError,
    );
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', subject: '   ' }),
      TypeError,
    );
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', subject: 123 }),
      TypeError,
    );
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', clientId: '' }),
      TypeError,
    );
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', clientId: '   ' }),
      TypeError,
    );
    await assert.rejects(
      () => revokeSlice(baseUrl, { slice: 'workspace:ws1', clientId: 123 }),
      TypeError,
    );
    await assert.rejects(() => revokeSubject(baseUrl, ''), TypeError);
    await assert.rejects(() => disconnectClient(baseUrl, '   '), TypeError);
    assert.equal(
      received.length,
      countBeforeInvalid,
      'invalid revoke inputs must fail closed before sending any HTTP request',
    );

    assert.equal(received.length, 8);
    assert.deepEqual(received[0], {
      method: 'POST',
      url: '/internal/wakeup',
      auth: 'Bearer top-secret',
      contentType: undefined,
      body: null,
    });
    assert.deepEqual(received[1], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { slice: 'workspace:ws1' },
    });
    assert.deepEqual(received[2], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { slice: 'workspace:ws1', client_id: 'client-9' },
    });
    assert.deepEqual(received[3], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { slice: 'workspace:ws1', subject: 'user-42' },
    });
    assert.deepEqual(received[4], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { subject: 'user-42' },
    });
    assert.deepEqual(received[5], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { client_id: 'client-9' },
    });
    assert.deepEqual(received[6], {
      method: 'POST',
      url: '/internal/revoke',
      auth: 'Bearer top-secret',
      contentType: 'application/json',
      body: { slice: 'workspace:ws1' },
    });
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
});

test('Real Postgres 18 round-trip: migration, TxOutboxCollector, ON CONFLICT merge, and settled_requests', async (t) => {
  const pgBinDir = findPostgresBinDir();
  if (!pgBinDir) {
    t.skip('Postgres binaries not found on PATH');
    return;
  }

  const initdb = path.join(pgBinDir, 'initdb');
  const pgCtl = path.join(pgBinDir, 'pg_ctl');
  const psql = path.join(pgBinDir, 'psql');

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-sdk-pg-'));
  const pgDataDir = path.join(tmpRoot, 'pgdata');
  const pgSockDir = path.join(tmpRoot, 'pgsock');
  const pgLogFile = path.join(tmpRoot, 'postgres.log');
  fs.mkdirSync(pgSockDir, { recursive: true });

  const pgPort = await getFreePort();
  const dbUrl = `postgres://postgres@127.0.0.1:${pgPort}/postgres`;
  let pgStarted = false;

  const runPsql = (sql) =>
    execFileSync(psql, [dbUrl, '-v', 'ON_ERROR_STOP=1', '-t', '-A', '-c', sql], {
      encoding: 'utf8',
    }).trim();

  try {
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

    // 1. Apply WARPSYNC_MIGRATION_SQL verbatim (including sync_trigger_meta).
    runPsql(WARPSYNC_MIGRATION_SQL);
    runPsql(`INSERT INTO sync_trigger_meta (key, value) VALUES ('schema_hash', 'ok')`);
    assert.equal(
      runPsql(`SELECT value FROM sync_trigger_meta WHERE key = 'schema_hash'`),
      'ok',
    );

    // 2. Capture exact SQL generated by TxOutboxCollector + a second writeSyncOutbox
    //    and execute them together inside a single Postgres transaction so ON CONFLICT (xid, slice)
    //    concatenates ops cleanly under the same xid.
    const statements = [];
    const capturingQuery = async (sql, params) => {
      statements.push(interpolatePgParams(sql, params));
      return { rows: [{ xid: '1' }] };
    };

    const collector = new TxOutboxCollector('req-pg-1');
    collector.push(
      'workspace:ws1',
      upsert('tasks', 't1', { id: 't1', title: 'From SDK', done: false }),
    );
    await collector.flush(capturingQuery);

    // Second write to the same slice inside the same transaction should append via `||`.
    await writeSyncOutbox(capturingQuery, {
      slice: 'workspace:ws1',
      ops: [patch('tasks', 't1', { done: true })],
    });

    // Replace the placeholder xid ('1') in sync_settled_requests with pg_current_xact_id()
    // when replaying the captured statements in one psql transaction block.
    const txSql = [
      'BEGIN;',
      ...statements.map((stmt) =>
        stmt.includes('INSERT INTO sync_settled_requests')
          ? stmt.replace(/'1'::bigint/, 'pg_current_xact_id()::text::bigint')
          : stmt,
      ).map((s) => `${s};`),
      'COMMIT;',
    ].join('\n');

    execFileSync(psql, [dbUrl, '-v', 'ON_ERROR_STOP=1', '-q'], {
      input: txSql,
      encoding: 'utf8',
    });

    const outboxJson = runPsql(
      `SELECT json_build_object('xid', xid, 'slice', slice, 'request_id', request_id, 'ops', ops)::text FROM sync_outbox`,
    );
    const outboxRow = JSON.parse(outboxJson);
    assert.equal(outboxRow.slice, 'workspace:ws1');
    assert.equal(outboxRow.request_id, 'req-pg-1');
    assert.equal(outboxRow.ops.length, 2);
    assert.equal(outboxRow.ops[0].op, 'upsert');
    assert.equal(outboxRow.ops[1].op, 'patch');

    const settledJson = runPsql(
      `SELECT json_build_object('slice', slice, 'request_id', request_id, 'xid', xid)::text FROM sync_settled_requests`,
    );
    const settledRow = JSON.parse(settledJson);
    assert.equal(settledRow.slice, 'workspace:ws1');
    assert.equal(settledRow.request_id, 'req-pg-1');
    assert.equal(settledRow.xid, outboxRow.xid);

    // 3. Verify setRequestId, withRequestId, and suppressOutbox are transaction-local
    //    on a single persistent Postgres backend connection across COMMIT and ROLLBACK
    //    (proving pooled connections are never polluted), and test a capture trigger end-to-end.
    const captureHelperSql = async (fn) => {
      const stmts = [];
      const mockTx = {
        async query(sql, params) {
          stmts.push(interpolatePgParams(sql, params));
          return { rows: [] };
        },
      };
      await fn(mockTx);
      return stmts.map((s) => `${s};`).join('\n');
    };

    const setReqCommitSql = await captureHelperSql((tx) =>
      withRequestId(tx, 'req-commit-1', async () => {}),
    );
    const setReqRollbackSql = await captureHelperSql((tx) => setRequestId(tx, 'req-rollback-2'));
    const setReqClearSql = await captureHelperSql((tx) => setRequestId(tx, null));
    const suppressSql = await captureHelperSql((tx) => suppressOutbox(tx));
    const setReqTriggerSql = await captureHelperSql((tx) =>
      withRequestId(tx, 'req-trigger-1', async () => {}),
    );

    // Execute all checks inside ONE psql session (single Postgres backend connection) so any
    // non-local GUC would leak across subsequent transactions just like on a pooled connection.
    const poolSafetyScript = `
      CREATE TABLE guc_audit (
        step TEXT PRIMARY KEY,
        pid INT NOT NULL,
        req_id TEXT,
        suppressed TEXT
      );

      CREATE TABLE items (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL
      );

      CREATE OR REPLACE FUNCTION items_capture_trigger()
      RETURNS TRIGGER
      LANGUAGE plpgsql
      AS $$
      DECLARE
        v_req_id TEXT;
        v_xid BIGINT;
      BEGIN
        IF current_setting('warpsync.suppress_outbox', true) = '1' THEN
          RETURN NULL;
        END IF;
        v_req_id := NULLIF(current_setting('warpsync.request_id', true), '');
        v_xid := pg_current_xact_id()::text::bigint;
        INSERT INTO sync_outbox (xid, slice, ops, request_id)
        VALUES (
          v_xid,
          'items',
          jsonb_build_array(jsonb_build_object('op', 'upsert', 'table', 'items', 'id', NEW.id, 'row', to_jsonb(NEW))),
          v_req_id
        )
        ON CONFLICT (xid, slice) DO UPDATE
        SET ops = sync_outbox.ops || EXCLUDED.ops,
            request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id);
        IF v_req_id IS NOT NULL THEN
          INSERT INTO sync_settled_requests (slice, request_id, xid)
          VALUES ('items', v_req_id, v_xid)
          ON CONFLICT (slice, request_id) DO NOTHING;
        END IF;
        RETURN NULL;
      END;
      $$;

      CREATE TRIGGER trg_items_capture
        AFTER INSERT ON items
        FOR EACH ROW
        EXECUTE FUNCTION items_capture_trigger();

      -- A) withRequestId inside tx, then COMMIT: must be visible inside tx and reset after COMMIT.
      BEGIN;
      ${setReqCommitSql}
      INSERT INTO guc_audit VALUES (
        'in_tx_commit',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );
      COMMIT;

      INSERT INTO guc_audit VALUES (
        'after_commit',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );

      -- B) setRequestId inside tx, then clear with null in same tx, verify cleared.
      BEGIN;
      ${setReqRollbackSql}
      ${setReqClearSql}
      INSERT INTO guc_audit VALUES (
        'in_tx_cleared',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );
      COMMIT;

      -- C) setRequestId + suppressOutbox inside tx, then ROLLBACK: both must reset after ROLLBACK.
      BEGIN;
      ${setReqRollbackSql}
      ${suppressSql}
      -- Verify both were set inside tx before rollback by asserting via DO block.
      DO $$
      BEGIN
        IF current_setting('warpsync.request_id', true) <> 'req-rollback-2' THEN
          RAISE EXCEPTION 'expected warpsync.request_id to be req-rollback-2 inside tx';
        END IF;
        IF current_setting('warpsync.suppress_outbox', true) <> '1' THEN
          RAISE EXCEPTION 'expected warpsync.suppress_outbox to be 1 inside tx';
        END IF;
      END;
      $$;
      ROLLBACK;

      INSERT INTO guc_audit VALUES (
        'after_rollback',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );

      -- D) suppressOutbox inside tx, then COMMIT: must reset after COMMIT.
      BEGIN;
      ${suppressSql}
      INSERT INTO guc_audit VALUES (
        'in_tx_suppress',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );
      COMMIT;

      INSERT INTO guc_audit VALUES (
        'after_suppress_commit',
        pg_backend_pid(),
        NULLIF(current_setting('warpsync.request_id', true), ''),
        NULLIF(current_setting('warpsync.suppress_outbox', true), '')
      );

      -- E) End-to-end trigger checks on the same connection:
      --    1. withRequestId -> attributed to req-trigger-1
      BEGIN;
      ${setReqTriggerSql}
      INSERT INTO items (id, title) VALUES ('i1', 'First');
      COMMIT;

      --    2. Next tx without setRequestId -> request_id must be NULL (no connection leak)
      BEGIN;
      INSERT INTO items (id, title) VALUES ('i2', 'Second');
      COMMIT;

      --    3. suppressOutbox -> no outbox row emitted
      BEGIN;
      ${suppressSql}
      INSERT INTO items (id, title) VALUES ('i3', 'Suppressed');
      COMMIT;

      --    4. Next tx without suppressOutbox -> outbox row emitted normally again
      BEGIN;
      INSERT INTO items (id, title) VALUES ('i4', 'After suppress');
      COMMIT;
    `;

    execFileSync(psql, [dbUrl, '-v', 'ON_ERROR_STOP=1', '-q'], {
      input: poolSafetyScript,
      encoding: 'utf8',
    });

    const auditJson = runPsql(
      `SELECT json_agg(json_build_object('step', step, 'pid', pid, 'req_id', req_id, 'suppressed', suppressed) ORDER BY step)::text FROM guc_audit`,
    );
    const auditRows = JSON.parse(auditJson);
    const byStep = Object.fromEntries(auditRows.map((r) => [r.step, r]));

    // Every single check must have executed on the exact same backend connection.
    const uniquePids = new Set(auditRows.map((r) => r.pid));
    assert.equal(uniquePids.size, 1);

    assert.equal(byStep.in_tx_commit.req_id, 'req-commit-1');
    assert.equal(byStep.in_tx_commit.suppressed, null);
    assert.equal(byStep.after_commit.req_id, null);
    assert.equal(byStep.after_commit.suppressed, null);
    assert.equal(byStep.in_tx_cleared.req_id, null);
    assert.equal(byStep.after_rollback.req_id, null);
    assert.equal(byStep.after_rollback.suppressed, null);
    assert.equal(byStep.in_tx_suppress.req_id, null);
    assert.equal(byStep.in_tx_suppress.suppressed, '1');
    assert.equal(byStep.after_suppress_commit.req_id, null);
    assert.equal(byStep.after_suppress_commit.suppressed, null);

    // Check trigger-captured outbox rows for slice 'items':
    // Expected: i1 (req-trigger-1), i2 (null), i4 (null); i3 must be suppressed.
    const triggerOutboxJson = runPsql(
      `SELECT json_agg(json_build_object('id', ops->0->>'id', 'request_id', request_id) ORDER BY xid)::text FROM sync_outbox WHERE slice = 'items'`,
    );
    const triggerOutboxRows = JSON.parse(triggerOutboxJson);
    assert.deepEqual(triggerOutboxRows, [
      { id: 'i1', request_id: 'req-trigger-1' },
      { id: 'i2', request_id: null },
      { id: 'i4', request_id: null },
    ]);

    const triggerSettledJson = runPsql(
      `SELECT json_agg(json_build_object('slice', slice, 'request_id', request_id) ORDER BY xid)::text FROM sync_settled_requests WHERE slice = 'items'`,
    );
    assert.deepEqual(JSON.parse(triggerSettledJson), [
      { slice: 'items', request_id: 'req-trigger-1' },
    ]);
  } finally {
    if (pgStarted) {
      try {
        execFileSync(pgCtl, ['-D', pgDataDir, '-m', 'fast', 'stop'], { stdio: 'pipe' });
      } catch {}
    }
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {}
  }
});

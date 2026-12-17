#!/usr/bin/env node
/**
 * Head-to-Head Benchmark: WarpSync vs PowerSync 1.31.1 (raw SQLite tables + default views)
 * vs Raw Postgres 18 (with ~5 ms simulated client<->server RTT and 0 ms loopback).
 *
 * Reproduces the numbers in docs/BENCHMARKS.md:
 *   1. Cold Initial Sync (5,000 rows, 3 trials) + Client SQLite Disk Size
 *   2. Query Latency on 5,000 rows (Q1 Indexed Top-50, Q2 5k GROUP BY + direct SQLite diag)
 *   3. End-to-End Live Replication Latency (PG COMMIT -> reactive JS callback, 5 ms RTT + loopback)
 *   4. Server Footprint (Postgres + sync storage disk size, Docker container RAM working set)
 *   5. WarpSync Optimistic Overlay (local write + atomic request_id reconcile)
 *   6. Server Write Overhead (200 sequential ACID commits, synchronous_commit=on)
 *
 * Usage:
 *   # Using local cargo release builds (default):
 *   cargo build --release -p warpsync-server -p warpsync-napi
 *   node benchmarks/vs-powersync/run.mjs
 *
 *   # Or using a prebuilt linux binary for warpsync-server inside Docker (matches PowerSync's Docker bridge):
 *   WARPSYNC_NAPI_PATH=/path/to/warpsync-node.node \
 *   WARPSYNC_DOCKER_BIN=/path/to/warpsync-server-linux-arm64 \
 *   node benchmarks/vs-powersync/run.mjs
 *
 * Required npm packages (install once in benchmarks/vs-powersync or pass via NODE_PATH):
 *   @powersync/node better-sqlite3 postgres jose
 */

import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import { createRequire } from 'node:module';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WARPSYNC_ROOT = path.resolve(__dirname, '../..');
const COMPOSE_FILE = path.join(__dirname, 'compose.yaml');
const PROJECT_NAME = 'warpsync-vs-powersync-bench';

const TARGET_DIR = process.env.CARGO_TARGET_DIR || path.join(WARPSYNC_ROOT, 'target');
const NAPI_LIB_NAME =
  process.platform === 'darwin'
    ? 'libwarpsync_napi.dylib'
    : process.platform === 'win32'
      ? 'warpsync_napi.dll'
      : 'libwarpsync_napi.so';
const SERVER_BIN_NAME = process.platform === 'win32' ? 'warpsync-server.exe' : 'warpsync-server';
const RELEASE_NAPI_PATH =
  process.env.WARPSYNC_NAPI_PATH || path.join(TARGET_DIR, 'release', NAPI_LIB_NAME);
const USE_DOCKER_WARPSYNC = Boolean(process.env.WARPSYNC_DOCKER_BIN || process.env.WARPSYNC_DOCKER_IMAGE);
const RELEASE_SERVER_BIN =
  process.env.WARPSYNC_SERVER_BIN || path.join(TARGET_DIR, 'release', SERVER_BIN_NAME);

if (!fs.existsSync(RELEASE_NAPI_PATH)) {
  throw new Error(`Missing WarpSync N-API library: ${RELEASE_NAPI_PATH} (set WARPSYNC_NAPI_PATH or run cargo build --release -p warpsync-napi)`);
}
if (!USE_DOCKER_WARPSYNC && !fs.existsSync(RELEASE_SERVER_BIN)) {
  throw new Error(`Missing warpsync-server binary: ${RELEASE_SERVER_BIN} (set WARPSYNC_SERVER_BIN, WARPSYNC_DOCKER_BIN, or run cargo build --release -p warpsync-server)`);
}
process.env.WARPSYNC_NAPI_PATH = RELEASE_NAPI_PATH;

const { WarpSyncClient, patch } = await import(path.join(WARPSYNC_ROOT, 'bindings/node/index.mjs'));

const require = createRequire(import.meta.url);
const { PowerSyncDatabase, Schema, Table, column } = require('@powersync/node');
const BetterSqlite3 = require('better-sqlite3');
const postgresMod = require('postgres');
const postgres = postgresMod.default ?? postgresMod;
const { exportJWK, generateKeyPair, SignJWT } = require('jose');

const PG_PORT = 55449;
const STORAGE_PORT = 55448;
const PG_PROXY_PORT = 55450;
const POWERSYNC_PORT = 8099;
const POWERSYNC_PROXY_PORT = 8100;
const JWKS_PORT = 4098;
const WARPSYNC_PORT = 4099;
const WARPSYNC_PROXY_PORT = 4100;

const PG_URL = `postgres://bench:bench@127.0.0.1:${PG_PORT}/bench`;
const STORAGE_URL = `postgres://powersync_storage:bench@127.0.0.1:${STORAGE_PORT}/powersync_storage`;
const PG_PROXY_URL = `postgres://bench:bench@127.0.0.1:${PG_PROXY_PORT}/bench`;
const POWERSYNC_URL = `http://127.0.0.1:${POWERSYNC_PORT}`;
const POWERSYNC_PROXY_URL = `http://127.0.0.1:${POWERSYNC_PROXY_PORT}`;
const WARPSYNC_WS_URL = `ws://127.0.0.1:${WARPSYNC_PORT}/sync/ws`;
const WARPSYNC_WS_PROXY_URL = `ws://127.0.0.1:${WARPSYNC_PROXY_PORT}/sync/ws`;
const WARPSYNC_HTTP_URL = `http://127.0.0.1:${WARPSYNC_PORT}`;

const WORKSPACE_ID = 'ws-bench';
const SLICE_ID = `workspace:${WORKSPACE_ID}`;
const ROW_COUNT = 5000;
const STATUSES = ['backlog', 'todo', 'in_progress', 'in_review', 'done'];

const WS_JWT_SECRET = 'warpsync-vs-powersync-bench-hs256-secret';
const WS_INTERNAL_SECRET = 'warpsync-vs-powersync-bench-internal-secret';
const PS_AUDIENCE = 'warpsync-bench-powersync';

const nowNs = () => process.hrtime.bigint();
const nsToMs = (ns) => Number(ns) / 1e6;
const nsToUs = (ns) => Number(ns) / 1e3;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const fmt = (v, d = 2) => (Number.isFinite(v) ? v.toFixed(d) : String(v));

function stats(samples) {
  const s = [...samples].sort((a, b) => a - b);
  const n = s.length;
  const pct = (p) => s[Math.min(n - 1, Math.max(0, Math.ceil((p / 100) * n) - 1))];
  return {
    n,
    min: s[0],
    p50: pct(50),
    p95: pct(95),
    p99: pct(99),
    max: s[n - 1],
    mean: s.reduce((a, b) => a + b, 0) / n,
  };
}

function signHs256Jwt(secret, claims) {
  const h = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const p = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const sig = crypto.createHmac('sha256', secret).update(`${h}.${p}`).digest('base64url');
  return `${h}.${p}.${sig}`;
}

async function waitHttpOk(url, label, timeoutMs = 45_000) {
  const deadline = Date.now() + timeoutMs;
  let last = '';
  while (Date.now() < deadline) {
    try {
      const r = await fetch(url);
      if (r.ok) return;
      last = `HTTP ${r.status}`;
    } catch (e) {
      last = String(e.message ?? e);
    }
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${label} at ${url}: ${last}`);
}

/**
 * FIFO-preserving TCP proxy injecting symmetric one-way delay to simulate
 * client <-> server network RTT (~5 ms total with 1.5 ms each way + timer granularity).
 */
function startLatencyProxy(listenPort, targetPort, c2sDelayMs, s2cDelayMs) {
  const sockets = new Set();
  const server = net.createServer((clientSock) => {
    clientSock.setNoDelay(true);
    const serverSock = net.connect({ host: '127.0.0.1', port: targetPort });
    serverSock.setNoDelay(true);
    sockets.add(clientSock);
    sockets.add(serverSock);

    function pipeWithDelay(src, dst, delayMs) {
      const queue = [];
      let timer = null;
      const delayNs = BigInt(Math.round(delayMs * 1e6));

      function pump() {
        timer = null;
        const now = nowNs();
        while (queue.length > 0 && queue[0].due <= now) {
          const item = queue.shift();
          if (item.end) {
            if (!dst.destroyed) dst.end();
          } else if (!dst.destroyed) {
            dst.write(item.chunk);
          }
        }
        if (queue.length > 0) {
          const waitMs = Math.max(0.5, Number(queue[0].due - now) / 1e6);
          timer = setTimeout(pump, Math.floor(waitMs));
        }
      }

      src.on('data', (chunk) => {
        queue.push({ due: nowNs() + delayNs, chunk: Buffer.from(chunk), end: false });
        if (!timer) timer = setTimeout(pump, Math.max(1, Math.floor(delayMs)));
      });
      src.on('end', () => {
        queue.push({ due: nowNs() + delayNs, end: true });
        if (!timer) timer = setTimeout(pump, Math.max(1, Math.floor(delayMs)));
      });
      src.on('error', () => {
        if (!dst.destroyed) dst.destroy();
      });
      src.on('close', () => {
        if (timer) clearTimeout(timer);
        sockets.delete(src);
      });
    }

    pipeWithDelay(clientSock, serverSock, c2sDelayMs);
    pipeWithDelay(serverSock, clientSock, s2cDelayMs);
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(listenPort, '127.0.0.1', () => {
      resolve({
        close: () =>
          new Promise((res) => {
            for (const s of sockets) s.destroy();
            server.close(() => res());
          }),
      });
    });
  });
}

function checkpointAndMeasure(sqlitePath) {
  const db = new BetterSqlite3(sqlitePath);
  try {
    db.pragma('wal_checkpoint(TRUNCATE)');
  } finally {
    db.close();
  }
  let totalBytes = 0;
  for (const f of [sqlitePath, `${sqlitePath}-wal`, `${sqlitePath}-shm`]) {
    if (fs.existsSync(f)) totalBytes += fs.statSync(f).size;
  }
  return totalBytes;
}

function readDockerMemory() {
  const out = execFileSync(
    'docker',
    ['stats', '--no-stream', '--format', '{{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}'],
    { encoding: 'utf8' },
  );
  const res = {};
  for (const line of out.trim().split('\n')) {
    if (!line.startsWith(PROJECT_NAME)) continue;
    const [name, memUsage, memPerc] = line.split('\t');
    res[name] = { memUsage, memPerc };
  }
  return res;
}

const WARPSYNC_SCHEMA = {
  tables: [
    {
      name: 'tasks',
      columns: [
        { name: 'workspace_id', col_type: 'Text', nullable: false },
        { name: 'board_id', col_type: 'Text', nullable: false },
        { name: 'owner_id', col_type: 'Text', nullable: false },
        { name: 'title', col_type: 'Text', nullable: false },
        { name: 'status', col_type: 'Text', nullable: false },
        { name: 'priority', col_type: 'Integer', nullable: false },
        { name: 'sort_order', col_type: 'Real', nullable: false },
        { name: 'done', col_type: 'Boolean', nullable: false, default_sql: '0' },
        { name: 'meta', col_type: 'Json', nullable: true },
        { name: 'updated_at', col_type: 'Integer', nullable: false },
      ],
      indexes: [
        { name: 'idx_tasks_ws_status_sort', columns: ['workspace_id', 'status', 'sort_order'], unique: false },
        { name: 'idx_tasks_ws_owner_status', columns: ['workspace_id', 'owner_id', 'status'], unique: false },
      ],
    },
  ],
};

// PowerSync default mode (JSON views over ps_data)
const PS_VIEWS_SCHEMA = new Schema({
  tasks: new Table(
    {
      workspace_id: column.text,
      board_id: column.text,
      owner_id: column.text,
      title: column.text,
      status: column.text,
      priority: column.integer,
      sort_order: column.real,
      done: column.integer,
      meta: column.text,
      updated_at: column.integer,
    },
    {
      indexes: {
        ws_status_sort: ['workspace_id', 'status', 'sort_order'],
        ws_owner_status: ['workspace_id', 'owner_id', 'status'],
      },
    },
  ),
});

// PowerSync raw typed SQLite table mode (identical table & composite indexes)
const PS_RAW_SCHEMA = new Schema({});
PS_RAW_SCHEMA.withRawTables({
  tasks: {
    put: {
      sql: 'INSERT OR REPLACE INTO tasks (id, workspace_id, board_id, owner_id, title, status, priority, sort_order, done, meta, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
      params: [
        'Id',
        { Column: 'workspace_id' },
        { Column: 'board_id' },
        { Column: 'owner_id' },
        { Column: 'title' },
        { Column: 'status' },
        { Column: 'priority' },
        { Column: 'sort_order' },
        { Column: 'done' },
        { Column: 'meta' },
        { Column: 'updated_at' },
      ],
    },
    delete: { sql: 'DELETE FROM tasks WHERE id = ?', params: ['Id'] },
    clear: 'DELETE FROM tasks',
  },
});

const PS_RAW_DDL = [
  `CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY NOT NULL,
    workspace_id TEXT NOT NULL,
    board_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    priority INTEGER NOT NULL,
    sort_order REAL NOT NULL,
    done INTEGER NOT NULL DEFAULT 0,
    meta TEXT,
    updated_at INTEGER NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS idx_tasks_ws_status_sort ON tasks (workspace_id, status, sort_order)`,
  `CREATE INDEX IF NOT EXISTS idx_tasks_ws_owner_status ON tasks (workspace_id, owner_id, status)`,
];

const SILENT_LOGGER = {
  trace() {}, debug() {}, log() {}, info() {}, time() {}, timeEnd() {},
  warn(...a) { if (a.join(' ').includes('error')) console.warn('[ps-warn]', ...a); },
  error(...a) { console.error('[ps-err]', ...a); },
};

async function startJwks() {
  const { privateKey } = await generateKeyPair('RS256', { extractable: true });
  const jwk = await exportJWK(privateKey);
  const { d, p, q, dp, dq, qi, ...pub } = jwk;
  const kid = crypto.createHash('sha256').update(String(pub.n)).digest('hex').slice(0, 24);
  const body = JSON.stringify({ keys: [{ ...pub, kid, alg: 'RS256', use: 'sig' }] });
  const server = http.createServer((req, res) => {
    if (req.url === '/sync/keys') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(body);
    } else {
      res.writeHead(404).end();
    }
  });
  await new Promise((r) => server.listen(JWKS_PORT, '0.0.0.0', r));
  const mint = (sub) =>
    new SignJWT({})
      .setProtectedHeader({ alg: 'RS256', kid })
      .setSubject(sub)
      .setAudience(PS_AUDIENCE)
      .setIssuedAt()
      .setExpirationTime(Math.floor(Date.now() / 1000) + 3600)
      .sign(privateKey);
  return { server, mint };
}

function makeConnector(mint, endpoint = POWERSYNC_URL) {
  return {
    async fetchCredentials() {
      return { endpoint, token: await mint(WORKSPACE_ID) };
    },
    async uploadData() {},
  };
}

async function openPs(dbPath, mode) {
  return new PowerSyncDatabase({
    schema: mode === 'raw' ? PS_RAW_SCHEMA : PS_VIEWS_SCHEMA,
    database: { dbFilename: path.basename(dbPath), dbLocation: path.dirname(dbPath) },
    logger: SILENT_LOGGER,
  });
}

async function initPs(db, mode) {
  await db.init();
  if (mode === 'raw') {
    for (const stmt of PS_RAW_DDL) await db.execute(stmt);
  }
}

function createTasksTableSql(name) {
  return `
    CREATE TABLE ${name} (
      id TEXT PRIMARY KEY,
      workspace_id TEXT NOT NULL,
      board_id TEXT NOT NULL,
      owner_id TEXT NOT NULL,
      title TEXT NOT NULL,
      status TEXT NOT NULL,
      priority INTEGER NOT NULL,
      sort_order DOUBLE PRECISION NOT NULL,
      done BOOLEAN NOT NULL DEFAULT FALSE,
      meta JSONB,
      updated_at BIGINT NOT NULL
    );
    CREATE INDEX idx_${name}_ws_status_sort ON ${name} (workspace_id, status, sort_order);
    CREATE INDEX idx_${name}_ws_owner_status ON ${name} (workspace_id, owner_id, status);
  `;
}

function genRows(n) {
  const rows = [];
  const baseTs = 1765900000000;
  for (let i = 0; i < n; i++) {
    const status = STATUSES[i % STATUSES.length];
    rows.push({
      id: `task-${String(i).padStart(5, '0')}`,
      workspace_id: WORKSPACE_ID,
      board_id: `board-${i % 10}`,
      owner_id: `member-${i % 20}`,
      title: `Task #${i}: Ship distributed sync milestone ${i % 50}`,
      status,
      priority: i % 5,
      sort_order: (i + 1) * 1.5,
      done: status === 'done',
      meta: { tags: ['backend', 'sync', `q${(i % 4) + 1}`], estimate: (i % 8) + 1, source: 'board' },
      updated_at: baseTs + i * 1000,
    });
  }
  return rows;
}

async function main() {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-vs-ps-'));
  const psConfigDir = path.join(tmpRoot, 'config');
  fs.mkdirSync(psConfigDir, { recursive: true });
  for (const f of ['powersync-service.yaml', 'sync-config.yaml', 'warpsync.json']) {
    fs.copyFileSync(path.join(__dirname, f), path.join(psConfigDir, f));
  }

  const composeEnv = {
    ...process.env,
    PS_CONFIG_DIR: psConfigDir,
    ...(process.env.WARPSYNC_DOCKER_BIN && !process.env.WARPSYNC_DOCKER_ENTRYPOINT
      ? { WARPSYNC_DOCKER_ENTRYPOINT: '/opt/warpsync-bench/warpsync-server' }
      : {}),
  };
  const runCompose = (args) =>
    execFileSync('docker', ['compose', '-p', PROJECT_NAME, '-f', COMPOSE_FILE, ...args], {
      encoding: 'utf8',
      stdio: 'pipe',
      timeout: 90_000,
      env: composeEnv,
    });

  let jwks, pgProxy, wsProxy, psProxy, sql, sql5ms, storageSql, wsServerProc;
  const openWs = new Set();
  const openPsDbs = new Set();

  try {
    console.log('[setup] Cleaning any previous compose stack...');
    try { runCompose(['--profile', 'warpsync-docker', 'down', '-v', '--remove-orphans']); } catch {}

    jwks = await startJwks();
    // 1.5 ms each way + Node/OS timer granularity ~= 5 ms RTT (measured & logged below)
    pgProxy = await startLatencyProxy(PG_PROXY_PORT, PG_PORT, 1.5, 1.5);
    wsProxy = await startLatencyProxy(WARPSYNC_PROXY_PORT, WARPSYNC_PORT, 1.5, 1.5);
    psProxy = await startLatencyProxy(POWERSYNC_PROXY_PORT, POWERSYNC_PORT, 1.5, 1.5);

    console.log('[setup] Starting postgres:18 + powersync storage...');
    runCompose(['up', '-d', '--wait', 'postgres', 'storage']);

    sql = postgres(PG_URL, { max: 4, onnotice: () => {} });
    sql5ms = postgres(PG_PROXY_URL, { max: 4, onnotice: () => {} });
    storageSql = postgres(STORAGE_URL, { max: 4, onnotice: () => {} });

    // Measure actual proxy RTT (SELECT 1)
    const rttSamples = [];
    for (let i = 0; i < 40; i++) {
      const t0 = nowNs();
      await sql5ms`SELECT 1`;
      if (i >= 10) rttSamples.push(nsToMs(nowNs() - t0));
    }
    const rttStats = stats(rttSamples);
    console.log(`[setup] Measured client<->PG proxy RTT: p50=${fmt(rttStats.p50)}ms p95=${fmt(rttStats.p95)}ms min=${fmt(rttStats.min)}ms`);

    // Create tables & seed 5,000 rows BEFORE starting sync servers
    await sql.unsafe(createTasksTableSql('tasks'));
    await sql.unsafe(createTasksTableSql('tasks_raw'));
    await sql.unsafe(createTasksTableSql('tasks_ws'));
    const rows = genRows(ROW_COUNT);
    for (const tableName of ['tasks', 'tasks_raw', 'tasks_ws']) {
      for (let s = 0; s < rows.length; s += 500) {
        const batch = rows.slice(s, s + 500).map((r) => ({ ...r, meta: sql.json(r.meta) }));
        await sql`INSERT INTO ${sql(tableName)} ${sql(batch, 'id','workspace_id','board_id','owner_id','title','status','priority','sort_order','done','meta','updated_at')}`;
      }
      await sql.unsafe(`ANALYZE ${tableName}`);
    }

    const WRITE_WARMUP = 20;
    const WRITE_ITERS = 200;
    async function benchRawPgWrites(tag) {
      const samples = [];
      for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
        const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
        const t0 = nowNs();
        await sql`UPDATE tasks_raw SET title = ${`Raw ${tag} #${i}`}, priority = ${i % 5}, updated_at = ${1770000000000 + i} WHERE id = ${id}`;
        if (i >= WRITE_WARMUP) samples.push(nsToMs(nowNs() - t0));
      }
      return stats(samples);
    }

    // 1A baseline BEFORE logical replication slot or sync servers are active
    const writeRawBaseline = await benchRawPgWrites('baseline');

    await sql.unsafe('CREATE PUBLICATION powersync FOR TABLE tasks');
    const [pgSizes] = await sql`
      SELECT pg_total_relation_size('tasks')::bigint AS total,
             pg_relation_size('tasks')::bigint AS heap,
             pg_indexes_size('tasks')::bigint AS indexes
    `;

    // Start PowerSync + WarpSync (either Docker container or local host binary)
    if (USE_DOCKER_WARPSYNC) {
      runCompose(['--profile', 'warpsync-docker', 'up', '-d', 'powersync', 'warpsync']);
    } else {
      runCompose(['up', '-d', 'powersync']);
      wsServerProc = spawn(RELEASE_SERVER_BIN, ['--config', path.join(psConfigDir, 'warpsync.json')], {
        env: {
          ...process.env,
          DATABASE_URL: PG_URL,
          WARPSYNC_BIND: `127.0.0.1:${WARPSYNC_PORT}`,
          WARPSYNC_JWT_SECRET: WS_JWT_SECRET,
          WARPSYNC_INTERNAL_SECRET: WS_INTERNAL_SECRET,
          RUST_LOG: 'warn',
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    }

    await waitHttpOk(`${POWERSYNC_URL}/probes/liveness`, 'PowerSync');
    await waitHttpOk(`${WARPSYNC_HTTP_URL}/readyz`, 'WarpSync');

    const wsToken = signHs256Jwt(WS_JWT_SECRET, {
      sub: 'bench-user',
      slices: [SLICE_ID],
      exp: Math.floor(Date.now() / 1000) + 3600,
    });

    // Warmup both engines to verify 5,000 rows ready
    {
      const c = await WarpSyncClient.connect({
        wsUrl: WARPSYNC_WS_URL, clientId: 'warm-ws', dbPath: path.join(tmpRoot, 'warm-ws.sqlite'),
        token: wsToken, slices: [SLICE_ID], schema: WARPSYNC_SCHEMA,
      });
      await c.waitSynced(30_000);
      const [{ cnt }] = await c.query('SELECT COUNT(*) AS cnt FROM tasks');
      assert.equal(cnt, ROW_COUNT);
      await c.shutdown();
    }
    {
      const db = await openPs(path.join(tmpRoot, 'warm-ps-raw.sqlite'), 'raw');
      await initPs(db, 'raw');
      await db.connect(makeConnector(jwks.mint));
      await db.waitForFirstSync();
      const deadline = Date.now() + 45_000;
      let cnt = 0;
      while (Date.now() < deadline) {
        cnt = Number((await db.getAll('SELECT COUNT(*) AS cnt FROM tasks'))[0].cnt);
        if (cnt === ROW_COUNT) break;
        await sleep(200);
      }
      assert.equal(cnt, ROW_COUNT, `PowerSync raw warmup got ${cnt}`);
      await db.disconnect();
      await db.close();
    }
    console.log('[setup] Both WarpSync and PowerSync 1.31.1 (raw tables) verified at 5,000 rows.');

    const results = {
      meta: {
        timestamp: new Date().toISOString(),
        cpu: os.cpus()[0]?.model,
        node: process.version,
        powersyncNodeVersion: require('@powersync/node/package.json').version,
        warpsyncDockerMode: USE_DOCKER_WARPSYNC,
        proxyRttMs: rttStats,
        pgRelationBytes: {
          total: Number(pgSizes.total),
          heap: Number(pgSizes.heap),
          indexes: Number(pgSizes.indexes),
        },
      },
    };

    // ------------------------------------------------------------------
    // 1. COLD INITIAL SYNC (5,000 rows, 3 trials)
    // ------------------------------------------------------------------
    console.log('\n[1] Cold Initial Sync (5,000 rows, 3 trials)...');
    const TRIALS = 3;
    const coldPgLoop = [], coldPg5ms = [], coldWs = [], coldWs5ms = [];
    const coldPsRaw = [], coldPsRaw5ms = [], coldPsRawSync = [], coldPsView = [];
    let finalWsPath, finalPsRawPath, finalPsViewPath;
    let activeWs, activePsRaw, activePsView;

    for (let t = 0; t < TRIALS; t++) {
      const t0 = nowNs();
      const r = await sql`SELECT id, workspace_id, board_id, owner_id, title, status, priority, sort_order, done, meta, updated_at FROM tasks WHERE workspace_id = ${WORKSPACE_ID}`;
      assert.equal(r.length, ROW_COUNT);
      coldPgLoop.push(nsToMs(nowNs() - t0));

      const t1 = nowNs();
      const r5 = await sql5ms`SELECT id, workspace_id, board_id, owner_id, title, status, priority, sort_order, done, meta, updated_at FROM tasks WHERE workspace_id = ${WORKSPACE_ID}`;
      assert.equal(r5.length, ROW_COUNT);
      coldPg5ms.push(nsToMs(nowNs() - t1));
    }

    for (let t = 0; t < TRIALS; t++) {
      const p = path.join(tmpRoot, `cold-ws-${t}.sqlite`);
      const t0 = nowNs();
      const c = await WarpSyncClient.connect({
        wsUrl: WARPSYNC_WS_URL, clientId: `cold-ws-${t}`, dbPath: p, token: wsToken, slices: [SLICE_ID], schema: WARPSYNC_SCHEMA,
      });
      openWs.add(c);
      await c.waitSynced(30_000);
      coldWs.push(nsToMs(nowNs() - t0));
      assert.equal((await c.query('SELECT COUNT(*) AS cnt FROM tasks'))[0].cnt, ROW_COUNT);
      if (t < TRIALS - 1) { await c.shutdown(); openWs.delete(c); }
      else { activeWs = c; finalWsPath = p; }
    }

    for (let t = 0; t < TRIALS; t++) {
      const p = path.join(tmpRoot, `cold-ws5-${t}.sqlite`);
      const t0 = nowNs();
      const c = await WarpSyncClient.connect({
        wsUrl: WARPSYNC_WS_PROXY_URL, clientId: `cold-ws5-${t}`, dbPath: p, token: wsToken, slices: [SLICE_ID], schema: WARPSYNC_SCHEMA,
      });
      await c.waitSynced(30_000);
      coldWs5ms.push(nsToMs(nowNs() - t0));
      await c.shutdown();
    }

    for (let t = 0; t < TRIALS; t++) {
      const p = path.join(tmpRoot, `cold-ps-raw-${t}.sqlite`);
      const t0 = nowNs();
      const db = await openPs(p, 'raw');
      openPsDbs.add(db);
      await initPs(db, 'raw');
      const tInit = nowNs();
      await db.connect(makeConnector(jwks.mint));
      await db.waitForFirstSync();
      const tEnd = nowNs();
      assert.equal(Number((await db.getAll('SELECT COUNT(*) AS cnt FROM tasks'))[0].cnt), ROW_COUNT);
      coldPsRaw.push(nsToMs(tEnd - t0));
      coldPsRawSync.push(nsToMs(tEnd - tInit));
      if (t < TRIALS - 1) { await db.disconnect(); await db.close(); openPsDbs.delete(db); }
      else { activePsRaw = db; finalPsRawPath = p; }
    }

    for (let t = 0; t < TRIALS; t++) {
      const p = path.join(tmpRoot, `cold-ps-raw5-${t}.sqlite`);
      const t0 = nowNs();
      const db = await openPs(p, 'raw');
      await initPs(db, 'raw');
      await db.connect(makeConnector(jwks.mint, POWERSYNC_PROXY_URL));
      await db.waitForFirstSync();
      coldPsRaw5ms.push(nsToMs(nowNs() - t0));
      await db.disconnect();
      await db.close();
    }

    for (let t = 0; t < TRIALS; t++) {
      const p = path.join(tmpRoot, `cold-ps-view-${t}.sqlite`);
      const t0 = nowNs();
      const db = await openPs(p, 'views');
      openPsDbs.add(db);
      await initPs(db, 'views');
      await db.connect(makeConnector(jwks.mint));
      await db.waitForFirstSync();
      coldPsView.push(nsToMs(nowNs() - t0));
      assert.equal(Number((await db.getAll('SELECT COUNT(*) AS cnt FROM tasks'))[0].cnt), ROW_COUNT);
      if (t < TRIALS - 1) { await db.disconnect(); await db.close(); openPsDbs.delete(db); }
      else { activePsView = db; finalPsViewPath = p; }
    }

    results.coldSyncMs = {
      pgLoopback: stats(coldPgLoop),
      pg5msRtt: stats(coldPg5ms),
      warpSync: stats(coldWs),
      warpSync5msRtt: stats(coldWs5ms),
      powerSyncRaw: stats(coldPsRaw),
      powerSyncRaw5msRtt: stats(coldPsRaw5ms),
      powerSyncRawSyncOnly: stats(coldPsRawSync),
      powerSyncViews: stats(coldPsView),
    };
    console.log(`  WarpSync (5k):             loop=${fmt(results.coldSyncMs.warpSync.p50)}ms | 5msRTT=${fmt(results.coldSyncMs.warpSync5msRtt.p50)}ms`);
    console.log(`  PowerSync RAW tables (5k): loop=${fmt(results.coldSyncMs.powerSyncRaw.p50)}ms | 5msRTT=${fmt(results.coldSyncMs.powerSyncRaw5msRtt.p50)}ms (syncOnly=${fmt(results.coldSyncMs.powerSyncRawSyncOnly.p50)}ms)`);
    console.log(`  PowerSync views (5k):      loop=${fmt(results.coldSyncMs.powerSyncViews.p50)}ms`);
    console.log(`  Raw PG SELECT * (ref):     loop=${fmt(results.coldSyncMs.pgLoopback.p50)}ms | 5msRTT=${fmt(results.coldSyncMs.pg5msRtt.p50)}ms`);

    // ------------------------------------------------------------------
    // 2. QUERIES ON 5,000 ROWS (Q1 Indexed Top-50, Q2 5k GROUP BY)
    // ------------------------------------------------------------------
    console.log('\n[2] Query Speed on 5,000 rows...');
    const psRawPlanQ1 = await activePsRaw.getAll(
      'EXPLAIN QUERY PLAN SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    const wsPlanQ1 = await activeWs.query(
      'EXPLAIN QUERY PLAN SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    console.log('  WarpSync Q1 plan:', wsPlanQ1.map((r) => r.detail).join(' | '));
    console.log('  PS Raw   Q1 plan:', psRawPlanQ1.map((r) => r.detail).join(' | '));

    async function benchUs(warmup, iters, fn) {
      const s = [];
      for (let i = 0; i < warmup + iters; i++) {
        const t0 = nowNs();
        await fn(i);
        const dt = nsToUs(nowNs() - t0);
        if (i >= warmup) s.push(dt);
      }
      return stats(s);
    }

    const q1Ws = await benchUs(50, 1000, async (i) => {
      await activeWs.query(
        'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY sort_order ASC LIMIT 50',
        [WORKSPACE_ID, STATUSES[i % 5]],
      );
    });
    const q1PsRaw = await benchUs(50, 1000, async (i) => {
      await activePsRaw.getAll(
        'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
        [WORKSPACE_ID, STATUSES[i % 5]],
      );
    });
    const q1PsView = await benchUs(50, 1000, async (i) => {
      await activePsView.getAll(
        'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
        [WORKSPACE_ID, STATUSES[i % 5]],
      );
    });
    const q1PgLoop = await benchUs(20, 200, async (i) => {
      await sql`SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ${WORKSPACE_ID} AND status = ${STATUSES[i % 5]} ORDER BY sort_order ASC LIMIT 50`;
    });
    const q1Pg5ms = await benchUs(10, 80, async (i) => {
      await sql5ms`SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ${WORKSPACE_ID} AND status = ${STATUSES[i % 5]} ORDER BY sort_order ASC LIMIT 50`;
    });

    const q2Ws = await benchUs(25, 500, async () => {
      await activeWs.query('SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ?1 GROUP BY status', [WORKSPACE_ID]);
    });
    const q2PsRaw = await benchUs(25, 500, async () => {
      await activePsRaw.getAll('SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status', [WORKSPACE_ID]);
    });
    const q2PsView = await benchUs(25, 500, async () => {
      await activePsView.getAll('SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status', [WORKSPACE_ID]);
    });
    const q2PgLoop = await benchUs(10, 100, async () => {
      await sql`SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ${WORKSPACE_ID} GROUP BY status`;
    });
    const q2Pg5ms = await benchUs(10, 80, async () => {
      await sql5ms`SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ${WORKSPACE_ID} GROUP BY status`;
    });

    results.queriesUs = {
      q1: { warpSync: q1Ws, powerSyncRaw: q1PsRaw, powerSyncViews: q1PsView, pgLoopback: q1PgLoop, pg5msRtt: q1Pg5ms },
      q2: { warpSync: q2Ws, powerSyncRaw: q2PsRaw, powerSyncViews: q2PsView, pgLoopback: q2PgLoop, pg5msRtt: q2Pg5ms },
    };
    console.log(`  Q1 (Top-50):  WS=${fmt(q1Ws.p50,1)}µs | PS-Raw=${fmt(q1PsRaw.p50,1)}µs | PS-Views=${fmt(q1PsView.p50,1)}µs | PG(5ms)=${fmt(q1Pg5ms.p50,1)}µs (loop=${fmt(q1PgLoop.p50,1)}µs)`);
    console.log(`  Q2 (5k GRP):  WS=${fmt(q2Ws.p50,1)}µs | PS-Raw=${fmt(q2PsRaw.p50,1)}µs | PS-Views=${fmt(q2PsView.p50,1)}µs | PG(5ms)=${fmt(q2Pg5ms.p50,1)}µs (loop=${fmt(q2PgLoop.p50,1)}µs)`);

    // ------------------------------------------------------------------
    // 3. CLIENT DISK SIZE (checkpointed 5,000 rows + 2 composite indexes)
    // ------------------------------------------------------------------
    await activeWs.shutdown(); openWs.delete(activeWs);
    await activePsRaw.disconnect(); await activePsRaw.close(); openPsDbs.delete(activePsRaw);
    await activePsView.disconnect(); await activePsView.close(); openPsDbs.delete(activePsView);

    const diskWs = checkpointAndMeasure(finalWsPath);
    const diskPsRaw = checkpointAndMeasure(finalPsRawPath);
    const diskPsView = checkpointAndMeasure(finalPsViewPath);
    results.clientDiskBytes = {
      warpSync: diskWs,
      powerSyncRaw: diskPsRaw,
      powerSyncViews: diskPsView,
    };
    console.log(`\n[3] Client SQLite Disk Size (5,000 rows, checkpointed):`);
    console.log(`  WarpSync:       ${fmt(diskWs / 1024, 1)} KiB`);
    console.log(`  PowerSync RAW:  ${fmt(diskPsRaw / 1024, 1)} KiB`);
    console.log(`  PowerSync View: ${fmt(diskPsView / 1024, 1)} KiB`);

    function directDiag(fp) {
      const db = new BetterSqlite3(fp, { readonly: true });
      try {
        const s1 = db.prepare('SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50');
        const s2 = db.prepare('SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status');
        const r1 = [], r2 = [];
        for (let i = 0; i < 1050; i++) { const t0 = nowNs(); s1.all(WORKSPACE_ID, STATUSES[i % 5]); if (i >= 50) r1.push(nsToUs(nowNs() - t0)); }
        for (let i = 0; i < 525; i++) { const t0 = nowNs(); s2.all(WORKSPACE_ID); if (i >= 25) r2.push(nsToUs(nowNs() - t0)); }
        return { q1: stats(r1), q2: stats(r2) };
      } finally { db.close(); }
    }
    results.directSqliteUs = {
      warpSync: directDiag(finalWsPath),
      powerSyncRaw: directDiag(finalPsRawPath),
      powerSyncViews: directDiag(finalPsViewPath),
    };
    console.log(`  Direct SQLite Q1: WS=${fmt(results.directSqliteUs.warpSync.q1.p50,1)}µs | PS-Raw=${fmt(results.directSqliteUs.powerSyncRaw.q1.p50,1)}µs | PS-View=${fmt(results.directSqliteUs.powerSyncViews.q1.p50,1)}µs`);
    console.log(`  Direct SQLite Q2: WS=${fmt(results.directSqliteUs.warpSync.q2.p50,1)}µs | PS-Raw=${fmt(results.directSqliteUs.powerSyncRaw.q2.p50,1)}µs | PS-View=${fmt(results.directSqliteUs.powerSyncViews.q2.p50,1)}µs`);

    // ------------------------------------------------------------------
    // 4. LIVE REPLICATION LATENCY (PG COMMIT -> JS callback, 5 warmup + 30 timed)
    // ------------------------------------------------------------------
    console.log('\n[4] Live Replication Latency (PG COMMIT -> JS callback, 30 iters)...');
    const TARGET = 'task-00000';

    async function benchWsLive(wsUrl, dbPath, prefix) {
      const client = await WarpSyncClient.connect({
        wsUrl, clientId: `live-${prefix}`, dbPath, token: wsToken, slices: [SLICE_ID], schema: WARPSYNC_SCHEMA,
      });
      openWs.add(client);
      await client.waitSynced(15_000);
      let wait = null, initRes = null;
      const initP = new Promise((r) => (initRes = r));
      const unsub = await client.subscribeQuery(
        'SELECT id, title FROM tasks WHERE id = ?1', [TARGET],
        (rows) => {
          if (initRes && rows.length === 1) { const r = initRes; initRes = null; r(); }
          if (wait && rows[0]?.title === wait.title) { const w = wait; wait = null; clearTimeout(w.t); w.res(nowNs()); }
        }, ['tasks'],
      );
      await initP;
      const samples = [];
      for (let i = 0; i < 35; i++) {
        const title = `${prefix} live #${i}`;
        const p = new Promise((res, rej) => { const t = setTimeout(() => rej(new Error(`${prefix} live timeout`)), 5000); wait = { title, res, t }; });
        const ops = [{ op: 'patch', table: 'tasks', id: TARGET, fields: { title } }];
        await sql.begin(async (tx) => {
          await tx`UPDATE tasks SET title = ${title} WHERE id = ${TARGET}`;
          await tx`INSERT INTO sync_outbox (xid, slice, ops, request_id) VALUES (pg_current_xact_id()::text::bigint, ${SLICE_ID}, ${sql.json(ops)}, ${`${prefix}-${i}`})`;
          await tx`SELECT pg_notify('warpsync_wakeup', '')`;
        });
        const tCommit = nowNs();
        const tCb = await p;
        if (i >= 5) samples.push(nsToMs(tCb - tCommit));
      }
      await unsub();
      return { client, samples };
    }

    const { client: liveWs, samples: liveWsSamples } = await benchWsLive(WARPSYNC_WS_URL, finalWsPath, 'ws');
    const { client: liveWs5, samples: liveWs5Samples } = await benchWsLive(WARPSYNC_WS_PROXY_URL, path.join(tmpRoot, 'live-ws5.sqlite'), 'ws5');
    await liveWs5.shutdown(); openWs.delete(liveWs5);

    async function benchPsRawLive(endpoint, prefix) {
      const db = await openPs(path.join(tmpRoot, `live-${prefix}.sqlite`), 'raw');
      openPsDbs.add(db);
      await initPs(db, 'raw');
      await db.connect(makeConnector(jwks.mint, endpoint));
      await db.waitForFirstSync();
      const ab = new AbortController();
      let wait = null, initRes = null;
      const initP = new Promise((r) => (initRes = r));
      db.watch(
        'SELECT id, title FROM tasks WHERE id = ?', [TARGET],
        {
          onResult: (res) => {
            const rows = res.rows?._array ?? [];
            if (initRes && rows.length === 1) { const r = initRes; initRes = null; r(); }
            if (wait && rows[0]?.title === wait.title) { const w = wait; wait = null; clearTimeout(w.t); w.res(nowNs()); }
          },
          onError: (e) => { if (!ab.signal.aborted) console.error(e); },
        },
        { signal: ab.signal, throttleMs: 0 },
      );
      await initP;
      const samples = [];
      for (let i = 0; i < 35; i++) {
        const title = `${prefix} live #${i}`;
        const pr = new Promise((res, rej) => { const t = setTimeout(() => rej(new Error(`${prefix} live timeout`)), 15_000); wait = { title, res, t }; });
        await sql`UPDATE tasks SET title = ${title} WHERE id = ${TARGET}`;
        const tCommit = nowNs();
        const tCb = await pr;
        if (i >= 5) samples.push(nsToMs(tCb - tCommit));
      }
      ab.abort();
      await db.disconnect(); await db.close(); openPsDbs.delete(db);
      return samples;
    }
    const livePsRawSamples = await benchPsRawLive(POWERSYNC_URL, 'ps-raw');
    const livePsRaw5Samples = await benchPsRawLive(POWERSYNC_PROXY_URL, 'ps-raw5');

    results.liveReplicationMs = {
      warpSync: stats(liveWsSamples),
      warpSync5msRtt: stats(liveWs5Samples),
      powerSyncRaw: stats(livePsRawSamples),
      powerSyncRaw5msRtt: stats(livePsRaw5Samples),
    };
    console.log(`  WarpSync (NOTIFY -> WS -> SQLite):     loop=${fmt(results.liveReplicationMs.warpSync.p50)}ms | 5msRTT=${fmt(results.liveReplicationMs.warpSync5msRtt.p50)}ms`);
    console.log(`  PowerSync RAW (WAL -> stream -> SQL):  loop=${fmt(results.liveReplicationMs.powerSyncRaw.p50)}ms | 5msRTT=${fmt(results.liveReplicationMs.powerSyncRaw5msRtt.p50)}ms`);

    // ------------------------------------------------------------------
    // 5. SERVER FOOTPRINT: DISK SIZE & SYNC SERVER RAM
    // ------------------------------------------------------------------
    console.log('\n[5] Server Footprint (Disk Size & Sync Server RAM)...');
    const benchTables = await sql`
      SELECT tablename, pg_total_relation_size(format('%I.%I', schemaname, tablename))::bigint AS total_bytes
      FROM pg_tables
      WHERE schemaname = 'public' AND (tablename = 'tasks' OR tablename LIKE 'sync_%')
    `;
    const storageTables = await storageSql`
      SELECT tablename, pg_total_relation_size(format('%I.%I', schemaname, tablename))::bigint AS total_bytes
      FROM pg_tables
      WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
    `;
    const tasksBytes = Number(benchTables.find((r) => r.tablename === 'tasks')?.total_bytes ?? 0);
    const wsSyncBytes = benchTables.filter((r) => r.tablename !== 'tasks').reduce((a, r) => a + Number(r.total_bytes), 0);
    const psStorageBytes = storageTables.reduce((a, r) => a + Number(r.total_bytes), 0);
    const dockerMemory = readDockerMemory();
    let hostWarpsyncRssKiB = null;
    if (wsServerProc?.pid) {
      try {
        hostWarpsyncRssKiB = Number(execFileSync('ps', ['-o', 'rss=', '-p', String(wsServerProc.pid)], { encoding: 'utf8' }).trim());
      } catch {}
    }
    results.serverFootprint = {
      diskBytes: {
        postgresBase: tasksBytes,
        warpsyncOverhead: wsSyncBytes,
        warpsyncTotal: tasksBytes + wsSyncBytes,
        powersyncBucketDb: psStorageBytes,
        powersyncTotal: tasksBytes + psStorageBytes,
      },
      dockerMemory,
      hostWarpsyncRssKiB,
    };
    console.log(`  Server Disk: PG base=${fmt(tasksBytes / 1024, 1)} KiB | PG+WarpSync=${fmt((tasksBytes + wsSyncBytes) / 1024, 1)} KiB (+${fmt(wsSyncBytes / 1024, 1)} KiB) | PG+PowerSync=${fmt((tasksBytes + psStorageBytes) / 1024, 1)} KiB (+${fmt(psStorageBytes / 1024, 1)} KiB)`);
    console.log('  Docker RAM:', JSON.stringify(dockerMemory), hostWarpsyncRssKiB ? `hostWarpsyncRss=${fmt(hostWarpsyncRssKiB / 1024, 2)} MiB` : '');

    // ------------------------------------------------------------------
    // 6. WARPSYNC OPTIMISTIC OVERLAY (local write + atomic reconcile)
    // ------------------------------------------------------------------
    console.log('\n[6] WarpSync Optimistic Local Write (50 timed cycles)...');
    let optWait = null, optInitRes = null;
    const optInitP = new Promise((r) => (optInitRes = r));
    const unsubOpt = await liveWs.subscribeQuery(
      'SELECT id, title FROM tasks WHERE id = ?1', ['task-00001'],
      (rows) => {
        if (optInitRes && rows.length === 1) { const r = optInitRes; optInitRes = null; r(); }
        if (optWait && rows[0]?.title === optWait.title) { const w = optWait; optWait = null; clearTimeout(w.t); w.res(nowNs()); }
      }, ['tasks'],
    );
    await optInitP;
    const optSamples = [];
    for (let i = 0; i < 55; i++) {
      const title = `Opt #${i}`;
      const p = new Promise((res, rej) => { const t = setTimeout(() => rej(new Error('opt timeout')), 5000); optWait = { title, res, t }; });
      const t0 = nowNs();
      await liveWs.mutateOptimistic(`opt-${i}`, SLICE_ID, [patch('tasks', 'task-00001', { title })]);
      const tCb = await p;
      if (i >= 5) optSamples.push(nsToMs(tCb - t0));
    }
    await unsubOpt();
    await liveWs.shutdown(); openWs.delete(liveWs);
    results.optimisticWriteMs = stats(optSamples);
    console.log(`  WarpSync optimistic write -> callback: p50=${fmt(results.optimisticWriteMs.p50, 3)}ms  p99=${fmt(results.optimisticWriteMs.p99, 3)}ms`);

    // ------------------------------------------------------------------
    // 7. SERVER WRITE OVERHEAD (200 sequential ACID commits, synchronous_commit=on)
    // ------------------------------------------------------------------
    console.log('\n[7] Server Write Overhead (20 warmup + 200 timed ACID commits)...');
    const writeRawAlongside = await benchRawPgWrites('alongside');

    const writePsSamples = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const t0 = nowNs();
      await sql`UPDATE tasks SET title = ${`PS pub write #${i}`}, priority = ${i % 5}, updated_at = ${1770000000000 + i} WHERE id = ${id}`;
      if (i >= WRITE_WARMUP) writePsSamples.push(nsToMs(nowNs() - t0));
    }
    const writePowerSyncPub = stats(writePsSamples);

    const writeWsCteSamples = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const title = `WS CTE #${i}`;
      const prio = i % 5;
      const ts = 1772000000000 + i;
      const reqId = `bench-cte-${i}`;
      const ops = [{ op: 'patch', table: 'tasks', id, fields: { title, priority: prio, updated_at: ts } }];
      const t0 = nowNs();
      await sql`
        WITH upd AS (
          UPDATE tasks_ws SET title = ${title}, priority = ${prio}, updated_at = ${ts} WHERE id = ${id}
        ),
        ob AS (
          INSERT INTO sync_outbox (xid, slice, ops, request_id)
          VALUES (pg_current_xact_id()::text::bigint, ${'workspace:ws-write-bench'}, ${sql.json(ops)}, ${reqId})
        ),
        sr AS (
          INSERT INTO sync_settled_requests (slice, request_id, xid)
          VALUES (${'workspace:ws-write-bench'}, ${reqId}, pg_current_xact_id()::text::bigint)
        )
        SELECT 1
      `;
      if (i >= WRITE_WARMUP) writeWsCteSamples.push(nsToMs(nowNs() - t0));
    }
    const writeWarpSyncCte = stats(writeWsCteSamples);

    const writeWs3StmtSamples = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const title = `WS 3stmt #${i}`;
      const prio = i % 5;
      const ts = 1773000000000 + i;
      const reqId = `bench-3stmt-${i}`;
      const ops = [{ op: 'patch', table: 'tasks', id, fields: { title, priority: prio, updated_at: ts } }];
      const t0 = nowNs();
      await sql.begin(async (tx) => {
        await tx`UPDATE tasks_ws SET title = ${title}, priority = ${prio}, updated_at = ${ts} WHERE id = ${id}`;
        await tx`INSERT INTO sync_outbox (xid, slice, ops, request_id) VALUES (pg_current_xact_id()::text::bigint, ${'workspace:ws-write-bench'}, ${sql.json(ops)}, ${reqId})`;
        await tx`INSERT INTO sync_settled_requests (slice, request_id, xid) VALUES (${'workspace:ws-write-bench'}, ${reqId}, pg_current_xact_id()::text::bigint)`;
      });
      if (i >= WRITE_WARMUP) writeWs3StmtSamples.push(nsToMs(nowNs() - t0));
    }
    const writeWarpSync3Stmt = stats(writeWs3StmtSamples);

    results.serverWriteOverheadMs = {
      rawPgBaseline: writeRawBaseline,
      rawPgAlongside: writeRawAlongside,
      powerSyncPublication: writePowerSyncPub,
      warpSyncOutboxCte: writeWarpSyncCte,
      warpSyncOutbox3Stmt: writeWarpSync3Stmt,
    };
    console.log(`  Raw PG (baseline):      p50=${fmt(writeRawBaseline.p50, 3)}ms`);
    console.log(`  Raw PG (alongside):     p50=${fmt(writeRawAlongside.p50, 3)}ms`);
    console.log(`  PG + PowerSync pub:     p50=${fmt(writePowerSyncPub.p50, 3)}ms`);
    console.log(`  PG + WarpSync (CTE):    p50=${fmt(writeWarpSyncCte.p50, 3)}ms`);
    console.log(`  PG + WarpSync (3-stmt): p50=${fmt(writeWarpSync3Stmt.p50, 3)}ms`);

    const outPath = path.join(__dirname, 'last-results.json');
    fs.writeFileSync(outPath, JSON.stringify(results, null, 2));
    console.log(`\n[done] Saved ${outPath}`);
  } finally {
    for (const c of openWs) { try { await c.shutdown(); } catch {} }
    for (const d of openPsDbs) { try { await d.disconnect(); await d.close(); } catch {} }
    if (sql) { try { await sql.end({ timeout: 3 }); } catch {} }
    if (sql5ms) { try { await sql5ms.end({ timeout: 3 }); } catch {} }
    if (storageSql) { try { await storageSql.end({ timeout: 3 }); } catch {} }
    if (wsServerProc) { try { wsServerProc.kill('SIGTERM'); } catch {} }
    if (pgProxy) { try { await pgProxy.close(); } catch {} }
    if (wsProxy) { try { await wsProxy.close(); } catch {} }
    if (psProxy) { try { await psProxy.close(); } catch {} }
    if (jwks) { try { await new Promise((r) => jwks.server.close(r)); } catch {} }
    try { runCompose(['--profile', 'warpsync-docker', 'down', '-v', '--remove-orphans']); } catch {}
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error('\n[FAILED]', err);
  process.exitCode = 1;
});

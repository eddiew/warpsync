#!/usr/bin/env node
/**
 * Head-to-Head Benchmark: Raw Postgres 18 vs WarpSync vs PowerSync 1.29.1
 *
 * Measures:
 *   1. Server Write Overhead (200 sequential ACID commits, synchronous_commit=on)
 *      - A. Raw Postgres (non-published table, no logical replication consumer)
 *      - B. Postgres + PowerSync Publication (wal_level=logical + active slot)
 *      - C. Postgres + WarpSync Outbox (row + sync_outbox + sync_settled_requests + non-blocking wakeup)
 *   2. Cold Initial Sync / Full Snapshot of 5,000 rows + checkpointed SQLite disk size
 *   3. Local Query Speed on 5,000 rows (Indexed board column query & full-table aggregation)
 *   4. End-to-End Live Replication Latency (PG COMMIT -> reactive JS callback fires)
 *   5. Optimistic Local Write & Atomic Reconcile Latency (WarpSync)
 */

import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const WARPSYNC_ROOT = path.resolve(__dirname, '../..');
const COMPOSE_FILE = path.join(__dirname, 'compose.yaml');
const PROJECT_NAME = 'warpsync-vs-powersync-bench';

// Resolve WarpSync release N-API library and server binary BEFORE loading @warpsync/node.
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
const RELEASE_SERVER_BIN =
  process.env.WARPSYNC_SERVER_BIN || path.join(TARGET_DIR, 'release', SERVER_BIN_NAME);

if (!fs.existsSync(RELEASE_NAPI_PATH)) {
  throw new Error(`Missing release N-API library: ${RELEASE_NAPI_PATH}`);
}
if (!fs.existsSync(RELEASE_SERVER_BIN)) {
  throw new Error(`Missing release server binary: ${RELEASE_SERVER_BIN}`);
}
process.env.WARPSYNC_NAPI_PATH = RELEASE_NAPI_PATH;

const { WarpSyncClient, patch } = await import(
  path.join(WARPSYNC_ROOT, 'bindings/node/index.mjs')
);

const require = createRequire(import.meta.url);
const { PowerSyncDatabase, Schema, Table, column } = require('@powersync/node');
const BetterSqlite3 = require('better-sqlite3');
const postgresMod = require('postgres');
const postgres = postgresMod.default ?? postgresMod;
const { exportJWK, generateKeyPair, SignJWT } = require('jose');

// Isolated benchmark ports.
const PG_PORT = 55449;
const POWERSYNC_PORT = 8099;
const JWKS_PORT = 4098;
const WARPSYNC_PORT = 4099;

const PG_URL = `postgres://bench:bench@127.0.0.1:${PG_PORT}/bench`;
const POWERSYNC_URL = `http://127.0.0.1:${POWERSYNC_PORT}`;
const WARPSYNC_WS_URL = `ws://127.0.0.1:${WARPSYNC_PORT}/sync/ws`;
const WARPSYNC_HTTP_URL = `http://127.0.0.1:${WARPSYNC_PORT}`;

const WORKSPACE_ID = 'ws-bench';
const SLICE_ID = `workspace:${WORKSPACE_ID}`;
const ROW_COUNT = 5000;
const STATUSES = ['backlog', 'todo', 'in_progress', 'in_review', 'done'];

const WS_JWT_SECRET = 'warpsync-vs-powersync-bench-hs256-secret';
const WS_INTERNAL_SECRET = 'warpsync-vs-powersync-bench-internal-secret';
const PS_AUDIENCE = 'warpsync-bench-powersync';

// ---------------------------------------------------------------------------
// Helpers: timing, stats, formatting
// ---------------------------------------------------------------------------

function nowNs() {
  return process.hrtime.bigint();
}

function nsToMs(ns) {
  return Number(ns) / 1e6;
}

function nsToUs(ns) {
  return Number(ns) / 1e3;
}

function computeStats(samples) {
  assert.ok(samples.length > 0, 'cannot compute stats on empty sample set');
  const sorted = [...samples].sort((a, b) => a - b);
  const n = sorted.length;
  const pct = (p) => sorted[Math.min(n - 1, Math.max(0, Math.ceil((p / 100) * n) - 1))];
  const sum = sorted.reduce((acc, v) => acc + v, 0);
  return {
    n,
    min: sorted[0],
    p50: pct(50),
    p95: pct(95),
    p99: pct(99),
    max: sorted[n - 1],
    mean: sum / n,
    total: sum,
  };
}

function fmt(v, digits = 2) {
  return Number.isFinite(v) ? v.toFixed(digits) : String(v);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function signHs256Jwt(secret, claims) {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const input = `${header}.${payload}`;
  const sig = crypto.createHmac('sha256', secret).update(input).digest('base64url');
  return `${input}.${sig}`;
}

function runDockerCompose(args, opts = {}) {
  return execFileSync('docker', ['compose', '-p', PROJECT_NAME, '-f', COMPOSE_FILE, ...args], {
    cwd: __dirname,
    env: { ...process.env, ...(opts.env ?? {}) },
    encoding: 'utf8',
    stdio: opts.stdio ?? 'pipe',
    timeout: opts.timeout ?? 60_000,
  });
}

async function waitForHttpOk(url, label, timeoutMs = 45_000, extraCheck = null) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = '';
  while (Date.now() < deadline) {
    if (extraCheck) extraCheck();
    try {
      const res = await fetch(url);
      if (res.ok) return;
      lastErr = `HTTP ${res.status}`;
    } catch (err) {
      lastErr = err instanceof Error ? err.message : String(err);
    }
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${label} at ${url} (${lastErr})`);
}

async function stopChild(proc, timeoutMs = 5_000) {
  if (!proc || proc.exitCode !== null) return;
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

function checkpointAndMeasureSqlite(sqlitePath) {
  const db = new BetterSqlite3(sqlitePath);
  try {
    db.pragma('wal_checkpoint(TRUNCATE)');
  } finally {
    db.close();
  }
  const files = [sqlitePath, `${sqlitePath}-wal`, `${sqlitePath}-shm`];
  const breakdown = {};
  let totalBytes = 0;
  for (const f of files) {
    const sz = fs.existsSync(f) ? fs.statSync(f).size : 0;
    breakdown[path.basename(f)] = sz;
    totalBytes += sz;
  }
  return { totalBytes, breakdown };
}

// ---------------------------------------------------------------------------
// Schema definitions (realistic `tasks` table)
// ---------------------------------------------------------------------------

const WARPSYNC_CLIENT_SCHEMA = {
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
        {
          name: 'idx_tasks_ws_status_sort',
          columns: ['workspace_id', 'status', 'sort_order'],
          unique: false,
        },
        {
          name: 'idx_tasks_ws_owner_status',
          columns: ['workspace_id', 'owner_id', 'status'],
          unique: false,
        },
      ],
    },
  ],
};

const POWERSYNC_SCHEMA = new Schema({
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

const SILENT_PS_LOGGER = {
  trace() {},
  debug() {},
  log() {},
  info() {},
  time() {},
  timeEnd() {},
  warn(...args) {
    // Only surface unexpected warnings.
    const msg = args.map(String).join(' ');
    if (msg.includes('error') || msg.includes('failed')) {
      console.warn('[powersync-warn]', ...args);
    }
  },
  error(...args) {
    console.error('[powersync-error]', ...args);
  },
};

function createTasksTableSql(tableName) {
  return `
    CREATE TABLE ${tableName} (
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
    CREATE INDEX idx_${tableName}_ws_status_sort
      ON ${tableName} (workspace_id, status, sort_order);
    CREATE INDEX idx_${tableName}_ws_owner_status
      ON ${tableName} (workspace_id, owner_id, status);
  `;
}

function generateSeedRows(count) {
  const rows = [];
  const baseTs = 1765900000000;
  for (let i = 0; i < count; i++) {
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
      meta: {
        tags: ['backend', 'sync', `q${(i % 4) + 1}`],
        estimate: (i % 8) + 1,
        source: 'board',
      },
      updated_at: baseTs + i * 1000,
    });
  }
  return rows;
}

async function seedTable(sql, tableName, rows) {
  const batchSize = 500;
  for (let start = 0; start < rows.length; start += batchSize) {
    const batch = rows.slice(start, start + batchSize).map((r) => ({
      id: r.id,
      workspace_id: r.workspace_id,
      board_id: r.board_id,
      owner_id: r.owner_id,
      title: r.title,
      status: r.status,
      priority: r.priority,
      sort_order: r.sort_order,
      done: r.done,
      meta: sql.json(r.meta),
      updated_at: r.updated_at,
    }));
    await sql`INSERT INTO ${sql(tableName)} ${sql(
      batch,
      'id',
      'workspace_id',
      'board_id',
      'owner_id',
      'title',
      'status',
      'priority',
      'sort_order',
      'done',
      'meta',
      'updated_at',
    )}`;
  }
  await sql.unsafe(`ANALYZE ${tableName}`);
}

// ---------------------------------------------------------------------------
// JWKS / JWT helper for PowerSync
// ---------------------------------------------------------------------------

async function startJwksServer() {
  const { privateKey } = await generateKeyPair('RS256', { extractable: true });
  const exported = await exportJWK(privateKey);
  const { d, p, q, dp, dq, qi, ...publicJwk } = exported;
  const kid = crypto.createHash('sha256').update(String(publicJwk.n)).digest('hex').slice(0, 24);
  const jwksPayload = JSON.stringify({
    keys: [{ ...publicJwk, kid, alg: 'RS256', use: 'sig' }],
  });

  const server = http.createServer((req, res) => {
    if (req.url === '/sync/keys') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(jwksPayload);
      return;
    }
    res.writeHead(404);
    res.end('not found');
  });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(JWKS_PORT, '0.0.0.0', resolve);
  });

  async function mintPowerSyncJwt(subject) {
    const exp = Math.floor(Date.now() / 1000) + 3600;
    return new SignJWT({})
      .setProtectedHeader({ alg: 'RS256', kid })
      .setSubject(subject)
      .setAudience(PS_AUDIENCE)
      .setIssuedAt()
      .setExpirationTime(exp)
      .sign(privateKey);
  }

  return { server, mintPowerSyncJwt };
}

function makePowerSyncConnector(mintPowerSyncJwt) {
  return {
    fetchCredentials: async () => ({
      endpoint: POWERSYNC_URL,
      token: await mintPowerSyncJwt(WORKSPACE_ID),
    }),
    uploadData: async () => {},
  };
}

function openPowerSyncDb(dbFilename) {
  return new PowerSyncDatabase({
    schema: POWERSYNC_SCHEMA,
    database: {
      dbFilename,
      implementation: { type: 'better-sqlite3' },
      readWorkerCount: 1,
    },
    logger: SILENT_PS_LOGGER,
  });
}

// ---------------------------------------------------------------------------
// Main Benchmark Runner
// ---------------------------------------------------------------------------

async function main() {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-vs-ps-bench-'));
  // Copy PowerSync YAML configs into os.tmpdir() so Docker Desktop on macOS
  // doesn't block on removable-volume permissions when bind-mounting.
  const psConfigDir = path.join(tmpRoot, 'ps-config');
  fs.mkdirSync(psConfigDir, { recursive: true });
  fs.copyFileSync(
    path.join(__dirname, 'powersync-service.yaml'),
    path.join(psConfigDir, 'powersync-service.yaml'),
  );
  fs.copyFileSync(
    path.join(__dirname, 'sync-config.yaml'),
    path.join(psConfigDir, 'sync-config.yaml'),
  );
  const composeEnv = { PS_CONFIG_DIR: psConfigDir };
  const results = {
    meta: {
      timestamp: new Date().toISOString(),
      nodeVersion: process.version,
      platform: `${os.platform()} ${os.arch()}`,
      cpu: os.cpus()[0]?.model ?? 'unknown',
      cores: os.cpus().length,
      ramGb: Math.round(os.totalmem() / 1024 ** 3),
      rowCount: ROW_COUNT,
      warpSyncNapi: RELEASE_NAPI_PATH,
      warpSyncServer: RELEASE_SERVER_BIN,
    },
  };

  let jwksServer = null;
  let sql = null;
  let warpServerProc = null;
  const openWarpClients = new Set();
  const openPsDbs = new Set();

  const closeWarp = async (c) => {
    if (!c) return;
    openWarpClients.delete(c);
    try {
      await c.shutdown();
    } catch {}
  };

  const closePs = async (db) => {
    if (!db) return;
    openPsDbs.delete(db);
    try {
      await db.disconnect();
    } catch {}
    try {
      await db.close();
    } catch {}
  };

  try {
    console.log('=== Head-to-Head Benchmark: Raw Postgres 18 vs WarpSync vs PowerSync 1.29.1 ===');
    console.log(`Temp dir: ${tmpRoot}`);

    // 0. Start JWKS server for PowerSync JWT verification.
    const jwks = await startJwksServer();
    jwksServer = jwks.server;
    console.log(`[setup] JWKS server listening on 0.0.0.0:${JWKS_PORT}/sync/keys`);

    // 1. Clean any stale stack and bring up Postgres + PowerSync storage Postgres.
    try {
      runDockerCompose(['down', '-v', '--remove-orphans'], { env: composeEnv });
    } catch {}
    console.log('[setup] Starting Postgres 18 (main + PowerSync storage)...');
    runDockerCompose(['up', '-d', '--wait', 'postgres', 'storage'], { env: composeEnv });

    sql = postgres(PG_URL, { max: 8, onnotice: () => {} });
    const [{ server_version: pgVersion }] = await sql`SHOW server_version`;
    const [{ synchronous_commit: syncCommit }] = await sql`SHOW synchronous_commit`;
    const [{ wal_level: walLevel }] = await sql`SHOW wal_level`;
    results.meta.pgVersion = pgVersion;
    results.meta.synchronousCommit = syncCommit;
    results.meta.walLevel = walLevel;
    console.log(
      `[setup] Postgres ready: version=${pgVersion}, wal_level=${walLevel}, synchronous_commit=${syncCommit}`,
    );

    // 2. Create identical tables & seed 5,000 identical rows in each.
    console.log(`[setup] Creating schema and seeding ${ROW_COUNT} identical rows...`);
    await sql.unsafe(createTasksTableSql('tasks'));
    await sql.unsafe(createTasksTableSql('tasks_raw'));
    await sql.unsafe(createTasksTableSql('tasks_ws'));

    const seedRows = generateSeedRows(ROW_COUNT);
    await seedTable(sql, 'tasks', seedRows);
    await seedTable(sql, 'tasks_raw', seedRows);
    await seedTable(sql, 'tasks_ws', seedRows);

    const [{ total_bytes: pgTableBytes, table_only_bytes: pgHeapBytes, index_bytes: pgIndexBytes }] =
      await sql`
        SELECT
          pg_total_relation_size('tasks')::bigint AS total_bytes,
          pg_relation_size('tasks')::bigint AS table_only_bytes,
          pg_indexes_size('tasks')::bigint AS index_bytes
      `;
    results.meta.pgRelationBytes = {
      total: Number(pgTableBytes),
      heap: Number(pgHeapBytes),
      indexes: Number(pgIndexBytes),
    };

    // -----------------------------------------------------------------------
    // BENCHMARK 1A: Raw Postgres Write Baseline (BEFORE PowerSync slot active)
    // -----------------------------------------------------------------------
    console.log('\n[bench 1A] Raw Postgres write baseline (20 warmup + 200 timed ACID commits)...');
    const WRITE_WARMUP = 20;
    const WRITE_ITERS = 200;

    async function benchRawPgWrites(label) {
      const samples = [];
      for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
        const id = `task-${String(i % ROW_COUNT).padStart(5, '0')}`;
        const title = `Raw write ${label} #${i}`;
        const prio = i % 5;
        const ts = 1766000000000 + i;
        const t0 = nowNs();
        await sql`UPDATE tasks_raw SET title = ${title}, priority = ${prio}, updated_at = ${ts} WHERE id = ${id}`;
        const dtMs = nsToMs(nowNs() - t0);
        if (i >= WRITE_WARMUP) samples.push(dtMs);
      }
      return computeStats(samples);
    }

    const writeRawBeforeSlot = await benchRawPgWrites('baseline');
    console.log(
      `  Raw PG (no slot): p50=${fmt(writeRawBeforeSlot.p50, 3)}ms  p95=${fmt(writeRawBeforeSlot.p95, 3)}ms  p99=${fmt(writeRawBeforeSlot.p99, 3)}ms  mean=${fmt(writeRawBeforeSlot.mean, 3)}ms  (${fmt(1000 / writeRawBeforeSlot.mean, 1)} tx/s)`,
    );

    // 3. Create PowerSync publication & start PowerSync 1.29.1 + WarpSync release server.
    console.log('\n[setup] Creating PowerSync publication and starting PowerSync 1.29.1 + WarpSync...');
    await sql.unsafe(`CREATE PUBLICATION powersync FOR TABLE tasks;`);

    runDockerCompose(['up', '-d', 'powersync'], { env: composeEnv });

    const warpConfigPath = path.join(tmpRoot, 'warpsync-config.json');
    fs.writeFileSync(
      warpConfigPath,
      JSON.stringify(
        {
          bind_addr: `127.0.0.1:${WARPSYNC_PORT}`,
          database_url: PG_URL,
          jwt_secret: WS_JWT_SECRET,
          internal_secret: WS_INTERNAL_SECRET,
          auto_migrate: true,
          fallback_poll_ms: 5000,
          prefix_slices: {
            workspace: [
              {
                table: 'tasks',
                id_column: 'id',
                columns: [
                  'id',
                  'workspace_id',
                  'board_id',
                  'owner_id',
                  'title',
                  'status',
                  'priority',
                  'sort_order',
                  'done',
                  'meta',
                  'updated_at',
                ],
                slice_column: 'workspace_id',
              },
            ],
          },
        },
        null,
        2,
      ),
    );

    const warpStderr = [];
    warpServerProc = spawn(RELEASE_SERVER_BIN, ['--config', warpConfigPath], {
      env: { ...process.env, RUST_LOG: 'warn' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    warpServerProc.stdout.on('data', (chunk) => warpStderr.push(chunk.toString('utf8')));
    warpServerProc.stderr.on('data', (chunk) => warpStderr.push(chunk.toString('utf8')));

    await waitForHttpOk(`${WARPSYNC_HTTP_URL}/readyz`, 'warpsync-server', 20_000, () => {
      if (warpServerProc.exitCode !== null) {
        throw new Error(
          `warpsync-server exited (${warpServerProc.exitCode}):\n${warpStderr.join('')}`,
        );
      }
    });
    console.log(`[setup] warpsync-server ready on 127.0.0.1:${WARPSYNC_PORT}`);

    await waitForHttpOk(`${POWERSYNC_URL}/probes/liveness`, 'powersync-service', 45_000);
    console.log(`[setup] powersync-service ready on 127.0.0.1:${POWERSYNC_PORT}`);

    // Warmup sync for PowerSync (ensures service finished ingesting all 5,000 rows into storage DB)
    // and warmup snapshot for WarpSync + Raw PG (warms Postgres buffer pool equally).
    console.log('[setup] Running warmup initial syncs to verify 5,000-row readiness...');
    {
      const warmRows = await sql`
        SELECT id, workspace_id, board_id, owner_id, title, status, priority, sort_order, done, meta, updated_at
        FROM tasks WHERE workspace_id = ${WORKSPACE_ID}
      `;
      assert.equal(warmRows.length, ROW_COUNT);

      const wsToken = signHs256Jwt(WS_JWT_SECRET, {
        sub: 'bench-user',
        slices: [SLICE_ID],
        exp: Math.floor(Date.now() / 1000) + 3600,
      });
      const warmWsPath = path.join(tmpRoot, 'warm-ws.sqlite');
      const warmWs = await WarpSyncClient.connect({
        wsUrl: WARPSYNC_WS_URL,
        clientId: 'warm-ws',
        dbPath: warmWsPath,
        token: wsToken,
        slices: [SLICE_ID],
        schema: WARPSYNC_CLIENT_SCHEMA,
        connectTimeoutMs: 15_000,
      });
      openWarpClients.add(warmWs);
      await warmWs.waitSynced(30_000);
      const [{ cnt: wsCnt }] = await warmWs.query('SELECT COUNT(*) AS cnt FROM tasks');
      assert.equal(wsCnt, ROW_COUNT, `WarpSync warmup count mismatch: ${wsCnt}`);
      await closeWarp(warmWs);
      for (const sfx of ['', '-wal', '-shm']) fs.rmSync(warmWsPath + sfx, { force: true });

      // Wait until PowerSync delivers all 5,000 rows (initial logical replication into storage DB
      // may still be running right after container startup).
      const warmPsPath = path.join(tmpRoot, 'warm-ps.sqlite');
      const warmPs = openPowerSyncDb(warmPsPath);
      openPsDbs.add(warmPs);
      await warmPs.init();
      await warmPs.connect(makePowerSyncConnector(jwks.mintPowerSyncJwt));
      await warmPs.waitForFirstSync();
      const psReadyDeadline = Date.now() + 45_000;
      let psCnt = 0;
      while (Date.now() < psReadyDeadline) {
        const [{ cnt }] = await warmPs.getAll('SELECT COUNT(*) AS cnt FROM tasks');
        psCnt = Number(cnt);
        if (psCnt === ROW_COUNT) break;
        await sleep(200);
      }
      assert.equal(psCnt, ROW_COUNT, `PowerSync warmup count mismatch: ${psCnt}`);
      await closePs(warmPs);
      for (const sfx of ['', '-wal', '-shm']) fs.rmSync(warmPsPath + sfx, { force: true });
      console.log(`[setup] Warmup verified: all 3 systems hold ${ROW_COUNT} identical rows.`);
    }

    // -----------------------------------------------------------------------
    // BENCHMARK 2: Cold Initial Sync / Full Snapshot of 5,000 rows (3 trials)
    // -----------------------------------------------------------------------
    console.log('\n[bench 2] Cold Initial Sync / Full Snapshot of 5,000 rows (3 trials each)...');
    const COLD_TRIALS = 3;
    const coldPgSamples = [];
    const coldWsSamples = [];
    const coldPsTotalSamples = [];
    const coldPsSyncOnlySamples = [];
    const coldPsInitSamples = [];

    // 2A. Raw Postgres SELECT all 5,000 rows over loopback TCP.
    for (let t = 0; t < COLD_TRIALS; t++) {
      const t0 = nowNs();
      const rows = await sql`
        SELECT id, workspace_id, board_id, owner_id, title, status, priority, sort_order, done, meta, updated_at
        FROM tasks
        WHERE workspace_id = ${WORKSPACE_ID}
      `;
      const dtMs = nsToMs(nowNs() - t0);
      assert.equal(rows.length, ROW_COUNT);
      coldPgSamples.push(dtMs);
    }

    // 2B. WarpSync cold connect + waitSynced into fresh WAL SQLite file.
    let activeWsClient = null;
    let activeWsPath = null;
    const wsToken = signHs256Jwt(WS_JWT_SECRET, {
      sub: 'bench-user',
      slices: [SLICE_ID],
      exp: Math.floor(Date.now() / 1000) + 3600,
    });
    for (let t = 0; t < COLD_TRIALS; t++) {
      const dbPath = path.join(tmpRoot, `cold-ws-${t}.sqlite`);
      const t0 = nowNs();
      const client = await WarpSyncClient.connect({
        wsUrl: WARPSYNC_WS_URL,
        clientId: `cold-ws-${t}`,
        dbPath,
        token: wsToken,
        slices: [SLICE_ID],
        schema: WARPSYNC_CLIENT_SCHEMA,
        connectTimeoutMs: 15_000,
      });
      openWarpClients.add(client);
      await client.waitSynced(30_000);
      const dtMs = nsToMs(nowNs() - t0);
      const [{ cnt }] = await client.query('SELECT COUNT(*) AS cnt FROM tasks');
      assert.equal(cnt, ROW_COUNT, `WarpSync trial ${t} row count mismatch: ${cnt}`);
      coldWsSamples.push(dtMs);
      if (t < COLD_TRIALS - 1) {
        await closeWarp(client);
        for (const sfx of ['', '-wal', '-shm']) fs.rmSync(dbPath + sfx, { force: true });
      } else {
        activeWsClient = client;
        activeWsPath = dbPath;
      }
    }

    // 2C. PowerSync 1.29.1 cold init + connect + waitForFirstSync into fresh SQLite file.
    let activePsDb = null;
    let activePsPath = null;
    for (let t = 0; t < COLD_TRIALS; t++) {
      const dbPath = path.join(tmpRoot, `cold-ps-${t}.sqlite`);
      const t0 = nowNs();
      const psDb = openPowerSyncDb(dbPath);
      openPsDbs.add(psDb);
      await psDb.init();
      const tAfterInit = nowNs();
      await psDb.connect(makePowerSyncConnector(jwks.mintPowerSyncJwt));
      await psDb.waitForFirstSync();
      const tEnd = nowNs();
      const [{ cnt }] = await psDb.getAll('SELECT COUNT(*) AS cnt FROM tasks');
      assert.equal(Number(cnt), ROW_COUNT, `PowerSync trial ${t} row count mismatch: ${cnt}`);
      coldPsTotalSamples.push(nsToMs(tEnd - t0));
      coldPsInitSamples.push(nsToMs(tAfterInit - t0));
      coldPsSyncOnlySamples.push(nsToMs(tEnd - tAfterInit));
      if (t < COLD_TRIALS - 1) {
        await closePs(psDb);
        for (const sfx of ['', '-wal', '-shm']) fs.rmSync(dbPath + sfx, { force: true });
      } else {
        activePsDb = psDb;
        activePsPath = dbPath;
      }
    }

    // Measure disk size after WAL checkpoint on separate copies so active clients stay clean
    // (Actually let's run PRAGMA wal_checkpoint(TRUNCATE) on copies or after Bench 3, wait:
    //  let's measure disk size right after Bench 3 when we can cleanly checkpoint or clone —
    //  actually we can copy/measure on trial 2 right now? No, trial 2 is open. Let's measure
    //  disk size on a fresh closed checkpoint right after Bench 3 before any mutations!)
    // Actually we can measure disk size RIGHT NOW before any Bench 4/5 mutations by creating a
    // quick checkpoint after closing? Wait: keeping activeWsClient & activePsDb open avoids
    // re-syncing for Bench 3 & 4! Even better: we can checkpoint on a separate read/write handle
    // ONLY when closed, so let's run Bench 3 FIRST (read-only!), then checkpoint & measure disk
    // size on closed files? Wait: Bench 4 needs active clients too, and we can simply measure
    // disk size on trial 1 before deleting it! Wait — we already deleted trial 1. No problem:
    // we'll run Bench 3 (read-only on the exact 5,000 rows), then temporarily close both clients
    // to run PRAGMA wal_checkpoint(TRUNCATE) and measure exact on-disk size, OR even simpler:
    // reconnect fresh clients for Bench 4 (takes <1s)! That guarantees 100% accurate checkpointed
    // file size with zero open handles!

    results.coldInitialSync = {
      trials: COLD_TRIALS,
      rawPostgresMs: { samples: coldPgSamples, stats: computeStats(coldPgSamples) },
      warpSyncMs: { samples: coldWsSamples, stats: computeStats(coldWsSamples) },
      powerSyncTotalMs: { samples: coldPsTotalSamples, stats: computeStats(coldPsTotalSamples) },
      powerSyncInitMs: { samples: coldPsInitSamples, stats: computeStats(coldPsInitSamples) },
      powerSyncConnectAndSyncMs: {
        samples: coldPsSyncOnlySamples,
        stats: computeStats(coldPsSyncOnlySamples),
      },
    };
    console.log(
      `  Raw PG SELECT 5,000 rows:      p50=${fmt(results.coldInitialSync.rawPostgresMs.stats.p50)}ms  trials=[${coldPgSamples.map((v) => fmt(v, 1)).join(', ')}]`,
    );
    console.log(
      `  WarpSync cold sync (5,000):    p50=${fmt(results.coldInitialSync.warpSyncMs.stats.p50)}ms  trials=[${coldWsSamples.map((v) => fmt(v, 1)).join(', ')}]`,
    );
    console.log(
      `  PowerSync cold sync (5,000):   p50=${fmt(results.coldInitialSync.powerSyncTotalMs.stats.p50)}ms (init=${fmt(results.coldInitialSync.powerSyncInitMs.stats.p50)}ms + sync=${fmt(results.coldInitialSync.powerSyncConnectAndSyncMs.stats.p50)}ms)  trials=[${coldPsTotalSamples.map((v) => fmt(v, 1)).join(', ')}]`,
    );

    // -----------------------------------------------------------------------
    // BENCHMARK 3: Local Query Speed on 5,000 rows
    // -----------------------------------------------------------------------
    console.log('\n[bench 3] Local Query Speed on 5,000 rows...');
    const Q1_WARMUP = 50;
    const Q1_ITERS = 1000;
    const Q2_WARMUP = 25;
    const Q2_ITERS = 500;

    // Verify query plans & identical outputs across all 3 systems.
    const q1PgCheck = await sql`
      SELECT id, title, status, priority, sort_order, done
      FROM tasks
      WHERE workspace_id = ${WORKSPACE_ID} AND status = ${'in_progress'}
      ORDER BY sort_order ASC
      LIMIT 50
    `;
    const q1WsCheck = await activeWsClient.query(
      'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    const q1PsCheck = await activePsDb.getAll(
      'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    assert.equal(q1PgCheck.length, 50);
    assert.equal(q1WsCheck.length, 50);
    assert.equal(q1PsCheck.length, 50);
    assert.deepEqual(
      q1WsCheck.map((r) => r.id),
      q1PgCheck.map((r) => r.id),
      'WarpSync Q1 row IDs mismatch Postgres',
    );
    assert.deepEqual(
      q1PsCheck.map((r) => r.id),
      q1PgCheck.map((r) => r.id),
      'PowerSync Q1 row IDs mismatch Postgres',
    );

    const q2PgCheck = await sql`
      SELECT status, COUNT(*)::int AS cnt, SUM(priority)::int AS total_prio
      FROM tasks
      WHERE workspace_id = ${WORKSPACE_ID}
      GROUP BY status
      ORDER BY status ASC
    `;
    const q2WsCheck = await activeWsClient.query(
      'SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ?1 GROUP BY status ORDER BY status ASC',
      [WORKSPACE_ID],
    );
    const q2PsCheck = await activePsDb.getAll(
      'SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status ORDER BY status ASC',
      [WORKSPACE_ID],
    );
    assert.equal(q2PgCheck.length, 5);
    assert.deepEqual(
      q2WsCheck.map((r) => [r.status, Number(r.cnt), Number(r.total_prio)]),
      q2PgCheck.map((r) => [r.status, Number(r.cnt), Number(r.total_prio)]),
      'WarpSync Q2 aggregation mismatch Postgres',
    );
    assert.deepEqual(
      q2PsCheck.map((r) => [r.status, Number(r.cnt), Number(r.total_prio)]),
      q2PgCheck.map((r) => [r.status, Number(r.cnt), Number(r.total_prio)]),
      'PowerSync Q2 aggregation mismatch Postgres',
    );

    // Record EXPLAIN QUERY PLAN for both SQLite engines.
    const wsPlanQ1 = await activeWsClient.query(
      'EXPLAIN QUERY PLAN SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    const psPlanQ1 = await activePsDb.getAll(
      'EXPLAIN QUERY PLAN SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
      [WORKSPACE_ID, 'in_progress'],
    );
    const wsPlanQ2 = await activeWsClient.query(
      'EXPLAIN QUERY PLAN SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ?1 GROUP BY status',
      [WORKSPACE_ID],
    );
    const psPlanQ2 = await activePsDb.getAll(
      'EXPLAIN QUERY PLAN SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status',
      [WORKSPACE_ID],
    );

    async function benchQueryUs(warmup, iters, fn) {
      const samples = [];
      for (let i = 0; i < warmup + iters; i++) {
        const t0 = nowNs();
        await fn(i);
        const dtUs = nsToUs(nowNs() - t0);
        if (i >= warmup) samples.push(dtUs);
      }
      return computeStats(samples);
    }

    // Query 1: Indexed board column query (1,000 iterations)
    const q1Pg = await benchQueryUs(Q1_WARMUP, Q1_ITERS, async (i) => {
      const st = STATUSES[i % STATUSES.length];
      await sql`
        SELECT id, title, status, priority, sort_order, done
        FROM tasks
        WHERE workspace_id = ${WORKSPACE_ID} AND status = ${st}
        ORDER BY sort_order ASC
        LIMIT 50
      `;
    });
    const q1Ws = await benchQueryUs(Q1_WARMUP, Q1_ITERS, async (i) => {
      const st = STATUSES[i % STATUSES.length];
      await activeWsClient.query(
        'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY sort_order ASC LIMIT 50',
        [WORKSPACE_ID, st],
      );
    });
    const q1Ps = await benchQueryUs(Q1_WARMUP, Q1_ITERS, async (i) => {
      const st = STATUSES[i % STATUSES.length];
      await activePsDb.getAll(
        'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
        [WORKSPACE_ID, st],
      );
    });

    // Query 2: Aggregation across all 5,000 rows (500 iterations)
    const q2Pg = await benchQueryUs(Q2_WARMUP, Q2_ITERS, async () => {
      await sql`
        SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio
        FROM tasks
        WHERE workspace_id = ${WORKSPACE_ID}
        GROUP BY status
      `;
    });
    const q2Ws = await benchQueryUs(Q2_WARMUP, Q2_ITERS, async () => {
      await activeWsClient.query(
        'SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ?1 GROUP BY status',
        [WORKSPACE_ID],
      );
    });
    const q2Ps = await benchQueryUs(Q2_WARMUP, Q2_ITERS, async () => {
      await activePsDb.getAll(
        'SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status',
        [WORKSPACE_ID],
      );
    });

    // Close active clients so we can cleanly checkpoint SQLite files, measure exact on-disk size,
    // AND run an in-process better-sqlite3 direct-engine diagnostic (separating storage format
    // from SDK transport/worker overhead).
    await closeWarp(activeWsClient);
    activeWsClient = null;
    await closePs(activePsDb);
    activePsDb = null;

    const wsDisk = checkpointAndMeasureSqlite(activeWsPath);
    const psDisk = checkpointAndMeasureSqlite(activePsPath);
    results.diskSizeBytes = {
      postgresTotal: results.meta.pgRelationBytes.total,
      postgresHeap: results.meta.pgRelationBytes.heap,
      postgresIndexes: results.meta.pgRelationBytes.indexes,
      warpSync: wsDisk,
      powerSync: psDisk,
    };

    // Direct in-process better-sqlite3 diagnostic on the exact same checkpointed SQLite files.
    function benchDirectSqlite(filePath) {
      const db = new BetterSqlite3(filePath, { readonly: true });
      try {
        const stmt1 = db.prepare(
          'SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50',
        );
        const stmt2 = db.prepare(
          'SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status',
        );
        const s1 = [];
        for (let i = 0; i < Q1_WARMUP + Q1_ITERS; i++) {
          const st = STATUSES[i % STATUSES.length];
          const t0 = nowNs();
          stmt1.all(WORKSPACE_ID, st);
          const dt = nsToUs(nowNs() - t0);
          if (i >= Q1_WARMUP) s1.push(dt);
        }
        const s2 = [];
        for (let i = 0; i < Q2_WARMUP + Q2_ITERS; i++) {
          const t0 = nowNs();
          stmt2.all(WORKSPACE_ID);
          const dt = nsToUs(nowNs() - t0);
          if (i >= Q2_WARMUP) s2.push(dt);
        }
        return { q1Us: computeStats(s1), q2Us: computeStats(s2) };
      } finally {
        db.close();
      }
    }

    const directWs = benchDirectSqlite(activeWsPath);
    const directPs = benchDirectSqlite(activePsPath);

    results.localQueriesUs = {
      q1Iters: Q1_ITERS,
      q2Iters: Q2_ITERS,
      q1: { rawPostgres: q1Pg, warpSync: q1Ws, powerSync: q1Ps },
      q2: { rawPostgres: q2Pg, warpSync: q2Ws, powerSync: q2Ps },
      directSqliteDiagnostic: {
        q1: { warpSyncFile: directWs.q1Us, powerSyncFile: directPs.q1Us },
        q2: { warpSyncFile: directWs.q2Us, powerSyncFile: directPs.q2Us },
      },
      queryPlans: {
        warpSyncQ1: wsPlanQ1,
        powerSyncQ1: psPlanQ1,
        warpSyncQ2: wsPlanQ2,
        powerSyncQ2: psPlanQ2,
      },
    };

    console.log(
      `  Q1 (Indexed top-50):  RawPG p50=${fmt(q1Pg.p50, 1)}µs | WarpSync p50=${fmt(q1Ws.p50, 1)}µs | PowerSync p50=${fmt(q1Ps.p50, 1)}µs`,
    );
    console.log(
      `  Q2 (5k GROUP BY):     RawPG p50=${fmt(q2Pg.p50, 1)}µs | WarpSync p50=${fmt(q2Ws.p50, 1)}µs | PowerSync p50=${fmt(q2Ps.p50, 1)}µs`,
    );
    console.log(
      `  Direct SQLite diag:   Q1 WS=${fmt(directWs.q1Us.p50, 1)}µs vs PS=${fmt(directPs.q1Us.p50, 1)}µs | Q2 WS=${fmt(directWs.q2Us.p50, 1)}µs vs PS=${fmt(directPs.q2Us.p50, 1)}µs`,
    );
    console.log(
      `  Disk size (5,000 rows, checkpointed): WarpSync=${fmt(wsDisk.totalBytes / 1024, 1)} KiB | PowerSync=${fmt(psDisk.totalBytes / 1024, 1)} KiB | Postgres=${fmt(results.meta.pgRelationBytes.total / 1024, 1)} KiB`,
    );

    // -----------------------------------------------------------------------
    // BENCHMARK 4: End-to-End Live Replication Latency (5 warmup + 30 timed)
    // -----------------------------------------------------------------------
    console.log('\n[bench 4] End-to-End Live Replication Latency (5 warmup + 30 timed commits)...');
    const LIVE_WARMUP = 5;
    const LIVE_ITERS = 30;
    const LIVE_TARGET_ID = 'task-00000';

    // 4A. WarpSync live replication latency.
    const liveWsClient = await WarpSyncClient.connect({
      wsUrl: WARPSYNC_WS_URL,
      clientId: 'live-ws-client',
      dbPath: activeWsPath,
      token: wsToken,
      slices: [SLICE_ID],
      schema: WARPSYNC_CLIENT_SCHEMA,
      connectTimeoutMs: 15_000,
    });
    openWarpClients.add(liveWsClient);
    await liveWsClient.waitSynced(15_000);

    let wsWaiter = null;
    let wsInitialResolve = null;
    const wsInitialReady = new Promise((r) => (wsInitialResolve = r));
    const unsubLiveWs = await liveWsClient.subscribeQuery(
      'SELECT id, title, priority, updated_at FROM tasks WHERE id = ?1',
      [LIVE_TARGET_ID],
      (rows) => {
        if (wsInitialResolve && rows.length === 1) {
          const r = wsInitialResolve;
          wsInitialResolve = null;
          r(rows);
        }
        if (wsWaiter && rows.length === 1 && rows[0].title === wsWaiter.expectedTitle) {
          const w = wsWaiter;
          wsWaiter = null;
          clearTimeout(w.timer);
          w.resolve(nowNs());
        }
      },
      ['tasks'],
    );
    await wsInitialReady;

    const liveWsSamples = [];
    const liveWakeupPromises = [];
    for (let i = 0; i < LIVE_WARMUP + LIVE_ITERS; i++) {
      const expectedTitle = `WarpSync live rev #${i}`;
      const prio = i % 5;
      const ts = 1767000000000 + i;
      const reqId = `live-ws-${i}`;

      const callbackPromise = new Promise((resolve, reject) => {
        const timer = setTimeout(async () => {
          let diag = '';
          try {
            const m = await fetch(`${WARPSYNC_HTTP_URL}/metrics`).then((r) => r.text());
            const st = JSON.stringify(liveWsClient.status());
            const cur = await liveWsClient.cursor(SLICE_ID);
            const row = await liveWsClient.query(
              'SELECT id, title, priority, updated_at FROM tasks WHERE id = ?1',
              [LIVE_TARGET_ID],
            );
            const outbox = await sql`SELECT xid, slice, request_id, ops, pg_snapshot_xmin(pg_current_snapshot())::text::bigint AS xmin FROM sync_outbox ORDER BY xid DESC LIMIT 5`;
            diag = `\n  metrics=${m}\n  clientStatus=${st}\n  clientCursor=${cur}\n  sqliteRow=${JSON.stringify(row)}\n  outbox=${JSON.stringify(outbox)}\n  warpStderr=${warpStderr.join('')}`;
          } catch (e) {
            diag = `\n  diagErr=${e}`;
          }
          reject(new Error(`WarpSync live callback timeout on iter ${i}${diag}`));
        }, 5_000);
        wsWaiter = { expectedTitle, resolve, timer };
      });

      const ops = [
        {
          op: 'patch',
          table: 'tasks',
          id: LIVE_TARGET_ID,
          fields: { title: expectedTitle, priority: prio, updated_at: ts },
        },
      ];

      await sql.begin(async (tx) => {
        await tx`UPDATE tasks SET title = ${expectedTitle}, priority = ${prio}, updated_at = ${ts} WHERE id = ${LIVE_TARGET_ID}`;
        await tx`
          INSERT INTO sync_outbox (xid, slice, ops, request_id)
          VALUES (pg_current_xact_id()::text::bigint, ${SLICE_ID}, ${sql.json(ops)}, ${reqId})
        `;
      });
      // Measure strictly from Postgres COMMIT completion -> client JS callback firing.
      const tCommit = nowNs();
      liveWakeupPromises.push(
        fetch(`${WARPSYNC_HTTP_URL}/internal/wakeup`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${WS_INTERNAL_SECRET}` },
        }).then((r) => {
          assert.equal(r.status, 200);
        }),
      );
      const tCallback = await callbackPromise;
      const dtMs = nsToMs(tCallback - tCommit);
      if (i >= LIVE_WARMUP) liveWsSamples.push(dtMs);
    }
    await Promise.all(liveWakeupPromises);
    await unsubLiveWs();

    // 4B. PowerSync 1.29.1 live replication latency (with throttleMs: 0 for best-case latency!).
    const livePsDb = openPowerSyncDb(activePsPath);
    openPsDbs.add(livePsDb);
    await livePsDb.init();
    await livePsDb.connect(makePowerSyncConnector(jwks.mintPowerSyncJwt));
    await livePsDb.waitForFirstSync();

    const psWatchAbort = new AbortController();
    let psWaiter = null;
    let psInitialResolve = null;
    const psInitialReady = new Promise((r) => (psInitialResolve = r));
    livePsDb.watch(
      'SELECT id, title, priority, updated_at FROM tasks WHERE id = ?',
      [LIVE_TARGET_ID],
      {
        onResult: (res) => {
          const rows = res.rows?._array ?? [];
          if (psInitialResolve && rows.length === 1) {
            const r = psInitialResolve;
            psInitialResolve = null;
            r(rows);
          }
          if (psWaiter && rows.length === 1 && rows[0].title === psWaiter.expectedTitle) {
            const w = psWaiter;
            psWaiter = null;
            clearTimeout(w.timer);
            w.resolve(nowNs());
          }
        },
        onError: (err) => {
          if (!psWatchAbort.signal.aborted) {
            console.error('[powersync watch error]', err);
          }
        },
      },
      { signal: psWatchAbort.signal, throttleMs: 0 },
    );
    await psInitialReady;

    const livePsSamples = [];
    for (let i = 0; i < LIVE_WARMUP + LIVE_ITERS; i++) {
      const expectedTitle = `PowerSync live rev #${i}`;
      const prio = i % 5;
      const ts = 1768000000000 + i;

      const callbackPromise = new Promise((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`PowerSync live callback timeout on iter ${i}`)),
          15_000,
        );
        psWaiter = { expectedTitle, resolve, timer };
      });

      await sql`UPDATE tasks SET title = ${expectedTitle}, priority = ${prio}, updated_at = ${ts} WHERE id = ${LIVE_TARGET_ID}`;
      // Measure strictly from Postgres COMMIT completion -> PowerSync watch() callback firing.
      const tCommit = nowNs();
      const tCallback = await callbackPromise;
      const dtMs = nsToMs(tCallback - tCommit);
      if (i >= LIVE_WARMUP) livePsSamples.push(dtMs);
    }
    psWatchAbort.abort();
    await closePs(livePsDb);

    results.liveReplicationMs = {
      warmup: LIVE_WARMUP,
      iters: LIVE_ITERS,
      warpSync: computeStats(liveWsSamples),
      powerSyncThrottle0: computeStats(livePsSamples),
    };
    console.log(
      `  WarpSync live (COMMIT->callback):   p50=${fmt(results.liveReplicationMs.warpSync.p50)}ms  p95=${fmt(results.liveReplicationMs.warpSync.p95)}ms  p99=${fmt(results.liveReplicationMs.warpSync.p99)}ms  min=${fmt(results.liveReplicationMs.warpSync.min)}ms  max=${fmt(results.liveReplicationMs.warpSync.max)}ms`,
    );
    console.log(
      `  PowerSync live (COMMIT->callback):  p50=${fmt(results.liveReplicationMs.powerSyncThrottle0.p50)}ms  p95=${fmt(results.liveReplicationMs.powerSyncThrottle0.p95)}ms  p99=${fmt(results.liveReplicationMs.powerSyncThrottle0.p99)}ms  min=${fmt(results.liveReplicationMs.powerSyncThrottle0.min)}ms  max=${fmt(results.liveReplicationMs.powerSyncThrottle0.max)}ms`,
    );

    // -----------------------------------------------------------------------
    // BENCHMARK 5: Optimistic Local Write & Reconcile Latency (WarpSync)
    // -----------------------------------------------------------------------
    console.log('\n[bench 5] WarpSync Optimistic Local Write & Atomic Reconcile (5 warmup + 50 timed)...');
    const OPT_WARMUP = 5;
    const OPT_ITERS = 50;
    const OPT_TARGET_ID = 'task-00001';

    let optWaiter = null;
    let optInitialResolve = null;
    const optInitialReady = new Promise((r) => (optInitialResolve = r));
    const unsubOpt = await liveWsClient.subscribeQuery(
      'SELECT id, title, priority, updated_at FROM tasks WHERE id = ?1',
      [OPT_TARGET_ID],
      (rows) => {
        if (optInitialResolve && rows.length === 1) {
          const r = optInitialResolve;
          optInitialResolve = null;
          r(rows);
        }
        if (optWaiter && rows.length === 1 && rows[0].title === optWaiter.expectedTitle) {
          const w = optWaiter;
          optWaiter = null;
          clearTimeout(w.timer);
          w.resolve(nowNs());
        }
      },
      ['tasks'],
    );
    await optInitialReady;

    const optLocalSamples = [];
    const optReconcileSamples = [];
    const optWakeupPromises = [];

    for (let i = 0; i < OPT_WARMUP + OPT_ITERS; i++) {
      const reqId = `opt-req-${i}`;
      const optTitle = `Optimistic local #${i}`;
      const authTitle = `Authoritative settled #${i}`;
      const prio = i % 5;
      const ts = 1769000000000 + i;

      // Phase A: Optimistic local overlay write + reactive callback.
      const optCbPromise = new Promise((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`Optimistic callback timeout on iter ${i}`)),
          5_000,
        );
        optWaiter = { expectedTitle: optTitle, resolve, timer };
      });

      const tOpt0 = nowNs();
      await liveWsClient.mutateOptimistic(reqId, SLICE_ID, [
        patch('tasks', OPT_TARGET_ID, { title: optTitle, priority: prio, updated_at: ts }),
      ]);
      const tOptCb = await optCbPromise;
      const optMs = nsToMs(tOptCb - tOpt0);
      assert.equal(await liveWsClient.pendingCount(), 1, `expected pendingCount=1 on iter ${i}`);

      // Phase B: Authoritative PG commit (row + outbox + settled_requests) + wakeup -> atomic reconcile.
      const recCbPromise = new Promise((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`Reconcile callback timeout on iter ${i}`)),
          10_000,
        );
        optWaiter = { expectedTitle: authTitle, resolve, timer };
      });

      const ops = [
        {
          op: 'patch',
          table: 'tasks',
          id: OPT_TARGET_ID,
          fields: { title: authTitle, priority: prio, updated_at: ts + 1 },
        },
      ];

      await sql.begin(async (tx) => {
        await tx`UPDATE tasks SET title = ${authTitle}, priority = ${prio}, updated_at = ${ts + 1} WHERE id = ${OPT_TARGET_ID}`;
        await tx`
          INSERT INTO sync_outbox (xid, slice, ops, request_id)
          VALUES (pg_current_xact_id()::text::bigint, ${SLICE_ID}, ${sql.json(ops)}, ${reqId})
        `;
        await tx`
          INSERT INTO sync_settled_requests (slice, request_id, xid)
          VALUES (${SLICE_ID}, ${reqId}, pg_current_xact_id()::text::bigint)
        `;
      });
      const tCommit = nowNs();
      optWakeupPromises.push(
        fetch(`${WARPSYNC_HTTP_URL}/internal/wakeup`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${WS_INTERNAL_SECRET}` },
        }).then((r) => {
          assert.equal(r.status, 200);
        }),
      );
      const tRecCb = await recCbPromise;
      const recMs = nsToMs(tRecCb - tCommit);
      assert.equal(await liveWsClient.pendingCount(), 0, `expected pendingCount=0 on iter ${i}`);

      if (i >= OPT_WARMUP) {
        optLocalSamples.push(optMs);
        optReconcileSamples.push(recMs);
      }
    }
    await Promise.all(optWakeupPromises);
    await unsubOpt();
    await closeWarp(liveWsClient);

    results.optimisticWarpSyncMs = {
      warmup: OPT_WARMUP,
      iters: OPT_ITERS,
      optimisticWriteAndCallback: computeStats(optLocalSamples),
      authoritativeReconcile: computeStats(optReconcileSamples),
    };
    console.log(
      `  WarpSync optimistic write + callback:  p50=${fmt(results.optimisticWarpSyncMs.optimisticWriteAndCallback.p50, 3)}ms  p95=${fmt(results.optimisticWarpSyncMs.optimisticWriteAndCallback.p95, 3)}ms  p99=${fmt(results.optimisticWarpSyncMs.optimisticWriteAndCallback.p99, 3)}ms`,
    );
    console.log(
      `  WarpSync atomic request_id reconcile:  p50=${fmt(results.optimisticWarpSyncMs.authoritativeReconcile.p50, 3)}ms  p95=${fmt(results.optimisticWarpSyncMs.authoritativeReconcile.p95, 3)}ms  p99=${fmt(results.optimisticWarpSyncMs.authoritativeReconcile.p99, 3)}ms`,
    );

    // -----------------------------------------------------------------------
    // BENCHMARK 1B & 1C: Server Write Overhead (200 sequential ACID commits)
    // -----------------------------------------------------------------------
    console.log('\n[bench 1B/1C] Server Write Overhead (20 warmup + 200 timed ACID commits)...');
    await sleep(300);

    // 1A-check: Raw PG non-published table again right next to 1B/1C to verify zero drift.
    const writeRawAlongside = await benchRawPgWrites('alongside');

    // 1B: Postgres + PowerSync Publication (table in `CREATE PUBLICATION powersync`).
    const writePsSamples = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const title = `PowerSync pub write #${i}`;
      const prio = i % 5;
      const ts = 1770000000000 + i;
      const t0 = nowNs();
      await sql`UPDATE tasks SET title = ${title}, priority = ${prio}, updated_at = ${ts} WHERE id = ${id}`;
      const dtMs = nsToMs(nowNs() - t0);
      if (i >= WRITE_WARMUP) writePsSamples.push(dtMs);
    }
    const writePowerSyncPub = computeStats(writePsSamples);

    // 1C: Postgres + WarpSync Outbox (BEGIN; UPDATE + sync_outbox + sync_settled_requests; COMMIT; + non-blocking wakeup).
    const writeWsSamples = [];
    const writeWakeups = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const title = `WarpSync outbox write #${i}`;
      const prio = i % 5;
      const ts = 1771000000000 + i;
      const reqId = `bench-write-${i}`;
      const ops = [
        {
          op: 'patch',
          table: 'tasks',
          id,
          fields: { title, priority: prio, updated_at: ts },
        },
      ];

      const t0 = nowNs();
      await sql.begin(async (tx) => {
        await tx`UPDATE tasks_ws SET title = ${title}, priority = ${prio}, updated_at = ${ts} WHERE id = ${id}`;
        await tx`
          INSERT INTO sync_outbox (xid, slice, ops, request_id)
          VALUES (pg_current_xact_id()::text::bigint, ${'workspace:ws-write-bench'}, ${sql.json(ops)}, ${reqId})
        `;
        await tx`
          INSERT INTO sync_settled_requests (slice, request_id, xid)
          VALUES (${'workspace:ws-write-bench'}, ${reqId}, pg_current_xact_id()::text::bigint)
        `;
      });
      // Non-blocking wakeup signal to warpsync-server (fire-and-forget, just like API server path).
      writeWakeups.push(
        fetch(`${WARPSYNC_HTTP_URL}/internal/wakeup`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${WS_INTERNAL_SECRET}` },
        })
          .then((r) => r.text())
          .catch(() => {}),
      );
      const dtMs = nsToMs(nowNs() - t0);
      if (i >= WRITE_WARMUP) writeWsSamples.push(dtMs);
    }
    await Promise.all(writeWakeups);
    const writeWarpSyncOutbox = computeStats(writeWsSamples);

    // 1C-cte: Single-round-trip writable CTE (eliminates extra client<->PG TCP round-trips
    // inside BEGIN..COMMIT to isolate pure Postgres execution + WAL cost of outbox + settled_requests).
    const writeWsCteSamples = [];
    const writeCteWakeups = [];
    for (let i = 0; i < WRITE_WARMUP + WRITE_ITERS; i++) {
      const id = `task-${String((i % (ROW_COUNT - 10)) + 10).padStart(5, '0')}`;
      const title = `WarpSync CTE write #${i}`;
      const prio = i % 5;
      const ts = 1772000000000 + i;
      const reqId = `bench-write-cte-${i}`;
      const ops = [
        {
          op: 'patch',
          table: 'tasks',
          id,
          fields: { title, priority: prio, updated_at: ts },
        },
      ];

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
      writeCteWakeups.push(
        fetch(`${WARPSYNC_HTTP_URL}/internal/wakeup`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${WS_INTERNAL_SECRET}` },
        })
          .then((r) => r.text())
          .catch(() => {}),
      );
      const dtMs = nsToMs(nowNs() - t0);
      if (i >= WRITE_WARMUP) writeWsCteSamples.push(dtMs);
    }
    await Promise.all(writeCteWakeups);
    const writeWarpSyncCte = computeStats(writeWsCteSamples);

    results.serverWriteOverheadMs = {
      warmup: WRITE_WARMUP,
      iters: WRITE_ITERS,
      rawPostgresNoSlot: writeRawBeforeSlot,
      rawPostgresNonPublished: writeRawAlongside,
      postgresPowerSyncPublication: writePowerSyncPub,
      postgresWarpSyncOutbox: writeWarpSyncOutbox,
      postgresWarpSyncOutboxCte: writeWarpSyncCte,
    };

    const baseMean = writeRawBeforeSlot.mean;
    const baseP50 = writeRawBeforeSlot.p50;
    console.log(
      `  1A Raw PG (no slot):     p50=${fmt(writeRawBeforeSlot.p50, 3)}ms  p95=${fmt(writeRawBeforeSlot.p95, 3)}ms  p99=${fmt(writeRawBeforeSlot.p99, 3)}ms  mean=${fmt(writeRawBeforeSlot.mean, 3)}ms  (${fmt(1000 / writeRawBeforeSlot.mean, 1)} tx/s)`,
    );
    console.log(
      `  1A Raw PG (alongside):   p50=${fmt(writeRawAlongside.p50, 3)}ms  p95=${fmt(writeRawAlongside.p95, 3)}ms  p99=${fmt(writeRawAlongside.p99, 3)}ms  mean=${fmt(writeRawAlongside.mean, 3)}ms  (${fmt(1000 / writeRawAlongside.mean, 1)} tx/s)`,
    );
    console.log(
      `  1B PG + PowerSync pub:   p50=${fmt(writePowerSyncPub.p50, 3)}ms  p95=${fmt(writePowerSyncPub.p95, 3)}ms  p99=${fmt(writePowerSyncPub.p99, 3)}ms  mean=${fmt(writePowerSyncPub.mean, 3)}ms  (${fmt(1000 / writePowerSyncPub.mean, 1)} tx/s)  delta p50=${fmt((writePowerSyncPub.p50 - baseP50) * 1000, 1)}µs (${fmt(((writePowerSyncPub.p50 - baseP50) / baseP50) * 100, 1)}%)`,
    );
    console.log(
      `  1C PG + WS outbox (tx):  p50=${fmt(writeWarpSyncOutbox.p50, 3)}ms  p95=${fmt(writeWarpSyncOutbox.p95, 3)}ms  p99=${fmt(writeWarpSyncOutbox.p99, 3)}ms  mean=${fmt(writeWarpSyncOutbox.mean, 3)}ms  (${fmt(1000 / writeWarpSyncOutbox.mean, 1)} tx/s)  delta p50=${fmt((writeWarpSyncOutbox.p50 - baseP50) * 1000, 1)}µs (${fmt(((writeWarpSyncOutbox.p50 - baseP50) / baseP50) * 100, 1)}%)`,
    );
    console.log(
      `  1C PG + WS outbox (CTE): p50=${fmt(writeWarpSyncCte.p50, 3)}ms  p95=${fmt(writeWarpSyncCte.p95, 3)}ms  p99=${fmt(writeWarpSyncCte.p99, 3)}ms  mean=${fmt(writeWarpSyncCte.mean, 3)}ms  (${fmt(1000 / writeWarpSyncCte.mean, 1)} tx/s)  delta p50=${fmt((writeWarpSyncCte.p50 - baseP50) * 1000, 1)}µs (${fmt(((writeWarpSyncCte.p50 - baseP50) / baseP50) * 100, 1)}%)  delta mean=${fmt((writeWarpSyncCte.mean - baseMean) * 1000, 1)}µs (${fmt(((writeWarpSyncCte.mean - baseMean) / baseMean) * 100, 1)}%)`,
    );

    const outJsonPath = path.join(__dirname, 'last-results.json');
    fs.writeFileSync(outJsonPath, JSON.stringify(results, null, 2));
    console.log(`\n[done] Raw JSON results saved to ${outJsonPath}`);
  } finally {
    console.log('\n[cleanup] Closing clients, servers, and Docker Compose stack...');
    for (const c of [...openWarpClients]) await closeWarp(c);
    for (const db of [...openPsDbs]) await closePs(db);
    if (sql) {
      try {
        await sql.end({ timeout: 3 });
      } catch {}
    }
    if (warpServerProc) {
      await stopChild(warpServerProc);
    }
    if (jwksServer) {
      await new Promise((resolve) => jwksServer.close(() => resolve()));
    }
    try {
      runDockerCompose(['down', '-v', '--remove-orphans'], { env: composeEnv });
    } catch (err) {
      console.error('[cleanup] docker compose down failed:', err);
    }
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {}
    console.log('[cleanup] Complete.');
  }
}

main().catch((err) => {
  console.error('\n[BENCHMARK FAILED]', err);
  process.exitCode = 1;
});

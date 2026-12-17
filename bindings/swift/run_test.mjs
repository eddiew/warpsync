import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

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
    if (
      fs.existsSync(path.join(dir, 'initdb')) &&
      fs.existsSync(path.join(dir, 'pg_ctl')) &&
      fs.existsSync(path.join(dir, 'psql'))
    ) {
      return dir;
    }
  }
  throw new Error(
    `Could not locate Postgres binaries (initdb, pg_ctl, psql). Searched: ${candidates.join(', ')}`,
  );
}

function findTargetDir() {
  const candidates = [
    process.env.CARGO_TARGET_DIR ? path.join(process.env.CARGO_TARGET_DIR, 'debug') : null,
    process.env.CARGO_TARGET_DIR ? path.join(process.env.CARGO_TARGET_DIR, 'release') : null,
    path.join(REPO_ROOT, 'target/debug'),
    path.join(REPO_ROOT, 'target/release'),
  ].filter(Boolean);

  for (const dir of candidates) {
    if (fs.existsSync(path.join(dir, 'libwarpsync_uniffi.dylib'))) {
      return dir;
    }
  }
  throw new Error(
    `Could not locate libwarpsync_uniffi.dylib. Searched:\n  - ${candidates.join('\n  - ')}`,
  );
}

function findServerBinary(targetDir) {
  const candidates = [
    process.env.WARPSYNC_SERVER_BIN,
    path.join(targetDir, 'warpsync-server'),
    path.join(path.dirname(targetDir), 'release/warpsync-server'),
    path.join(REPO_ROOT, 'target/debug/warpsync-server'),
    path.join(REPO_ROOT, 'target/release/warpsync-server'),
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
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

function signHs256Jwt(secret, claims) {
  const header = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' })).toString('base64url');
  const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const signingInput = `${header}.${payload}`;
  const sig = crypto.createHmac('sha256', secret).update(signingInput).digest('base64url');
  return `${signingInput}.${sig}`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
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
      if (res.ok) return;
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

async function main() {
  const pgBinDir = findPostgresBinDir();
  const targetDir = findTargetDir();
  const serverBin = findServerBinary(targetDir);
  const swiftcBin = fs.existsSync('/usr/bin/swiftc') ? '/usr/bin/swiftc' : 'swiftc';

  const initdb = path.join(pgBinDir, 'initdb');
  const pgCtl = path.join(pgBinDir, 'pg_ctl');
  const psql = path.join(pgBinDir, 'psql');

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'warpsync-swift-e2e-'));
  const pgDataDir = path.join(tmpRoot, 'pgdata');
  const pgSockDir = path.join(tmpRoot, 'pgsock');
  const pgLogFile = path.join(tmpRoot, 'postgres.log');
  const configPath = path.join(tmpRoot, 'server-config.json');
  const sqlitePath = path.join(tmpRoot, 'swift-client.sqlite');
  const swiftBinary = path.join(tmpRoot, 'warpsync_swift_smoke');

  fs.mkdirSync(pgSockDir, { recursive: true });

  const pgPort = await getFreePort();
  const serverPort = await getFreePort();
  const dbUrl = `postgres://postgres@127.0.0.1:${pgPort}/postgres`;
  const jwtSecret = 'warpsync-swift-e2e-jwt-secret';
  const internalSecret = 'warpsync-swift-e2e-internal-secret';

  const runPsql = (sql) =>
    execFileSync(psql, [dbUrl, '-v', 'ON_ERROR_STOP=1', '-q', '-c', sql], {
      encoding: 'utf8',
    });

  let pgStarted = false;
  let serverProc = null;
  let swiftProc = null;

  try {
    console.log(`[swift-e2e] Compiling smoke_test.swift with ${swiftcBin}...`);
    execFileSync(
      swiftcBin,
      [
        '-import-objc-header',
        path.join(__dirname, 'warpsync_uniffiFFI.h'),
        '-L',
        targetDir,
        '-lwarpsync_uniffi',
        '-Xlinker',
        '-rpath',
        '-Xlinker',
        targetDir,
        '-o',
        swiftBinary,
        path.join(__dirname, 'warpsync_uniffi.swift'),
        path.join(__dirname, 'smoke_test.swift'),
      ],
      { stdio: 'inherit' },
    );
    console.log(`[swift-e2e] Compiled Swift smoke binary at ${swiftBinary}`);

    // 1. Start ephemeral Postgres 18 cluster.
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

    runPsql(`
      CREATE TABLE memberships (
        user_id TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        PRIMARY KEY (user_id, workspace_id)
      );
      INSERT INTO memberships (user_id, workspace_id) VALUES
        ('user-swift-e2e', 'ws1'),
        ('user-swift-e2e', 'ws2');

      CREATE TABLE tasks (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        title TEXT NOT NULL,
        done BOOLEAN NOT NULL DEFAULT false,
        priority INTEGER NOT NULL DEFAULT 0
      );
      INSERT INTO tasks (id, workspace_id, title, done, priority) VALUES
        ('t1', 'ws1', 'Design protocol', false, 1),
        ('t2', 'ws1', 'Build SQLite engine', true, 2),
        ('t3', 'ws1', 'Ship Swift bindings', false, 3),
        ('t-ws2', 'ws2', 'On-demand authorized task', false, 99);
    `);

    // 2. Start warpsync-server.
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
            columns: ['id', 'workspace_id', 'title', 'done', 'priority'],
            slice_column: 'workspace_id',
          },
        ],
      },
      slice_auth_sql: {
        workspace: 'SELECT 1 FROM memberships WHERE user_id = $1 AND workspace_id = $2',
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
    console.log(`[swift-e2e] warpsync-server ready on 127.0.0.1:${serverPort}`);

    // 3. Mint an identity-only HS256 JWT ({ sub, exp }) authorized via Postgres slice_auth_sql
    // and run the Swift smoke test binary.
    const nowSecs = Math.floor(Date.now() / 1000);
    const token = signHs256Jwt(jwtSecret, {
      sub: 'user-swift-e2e',
      exp: nowSecs + 300,
    });
    const wsUrl = `ws://127.0.0.1:${serverPort}/sync/ws`;

    let committed = false;
    let passedMarker = false;
    let stdoutBuf = '';
    const swiftStderr = [];

    const swiftExitCode = await new Promise((resolve, reject) => {
      swiftProc = spawn(swiftBinary, [wsUrl, token, sqlitePath], {
        stdio: ['ignore', 'pipe', 'pipe'],
      });

      const timeout = setTimeout(() => {
        reject(
          new Error(
            `Swift smoke test timed out.\nstdout:\n${stdoutBuf}\nstderr:\n${swiftStderr.join('')}`,
          ),
        );
      }, 30_000);
      timeout.unref();

      swiftProc.stderr.on('data', (chunk) => {
        const text = chunk.toString('utf8');
        swiftStderr.push(text);
        process.stderr.write(text);
      });

      swiftProc.stdout.on('data', async (chunk) => {
        const text = chunk.toString('utf8');
        stdoutBuf += text;
        for (const line of text.split(/\r?\n/)) {
          const trimmed = line.trim();
          if (!trimmed) continue;
          console.log(`[swift-e2e][swift] ${trimmed}`);

          if (trimmed === 'OPTIMISTIC_READY' && !committed) {
            committed = true;
            try {
              runPsql(`
                BEGIN;
                INSERT INTO tasks (id, workspace_id, title, done, priority)
                VALUES ('t-swift', 'ws1', 'Authoritative title from Postgres', false, 42);

                INSERT INTO sync_outbox (xid, slice, ops, request_id)
                VALUES (
                  pg_current_xact_id()::text::bigint,
                  'workspace:ws1',
                  '[{"op":"upsert","table":"tasks","id":"t-swift","row":{"id":"t-swift","workspace_id":"ws1","title":"Authoritative title from Postgres","done":false,"priority":42}}]'::jsonb,
                  'req-swift-1'
                );

                INSERT INTO sync_settled_requests (slice, request_id, xid)
                VALUES ('workspace:ws1', 'req-swift-1', pg_current_xact_id()::text::bigint);
                COMMIT;
              `);

              const res = await fetch(`http://127.0.0.1:${serverPort}/internal/wakeup`, {
                method: 'POST',
                headers: { Authorization: `Bearer ${internalSecret}` },
              });
              assert.equal(res.status, 200, `expected 200 from /internal/wakeup, got ${res.status}`);
              console.log('[swift-e2e] Committed authoritative Postgres tx and triggered wakeup');
            } catch (err) {
              clearTimeout(timeout);
              reject(err);
            }
          } else if (trimmed === 'SWIFT_SMOKE_PASS') {
            passedMarker = true;
          }
        }
      });

      swiftProc.once('error', (err) => {
        clearTimeout(timeout);
        reject(err);
      });

      swiftProc.once('exit', (code, signal) => {
        clearTimeout(timeout);
        if (signal) {
          reject(new Error(`Swift smoke binary killed by signal ${signal}`));
        } else {
          resolve(code);
        }
      });
    });

    assert.equal(swiftExitCode, 0, `expected Swift smoke exit code 0, got ${swiftExitCode}`);
    assert.equal(committed, true, 'expected OPTIMISTIC_READY handshake to run');
    assert.equal(passedMarker, true, 'expected SWIFT_SMOKE_PASS output');
    console.log('[swift-e2e] PASS — Swift 6.4 client synced, observed optimistic write, reconciled Postgres commit, and shut down cleanly');
  } finally {
    if (swiftProc) {
      await stopChild(swiftProc);
    }
    if (serverProc) {
      await stopChild(serverProc);
    }
    if (pgStarted) {
      try {
        execFileSync(pgCtl, ['-D', pgDataDir, '-m', 'fast', 'stop'], { stdio: 'pipe' });
      } catch {}
    }
    try {
      fs.rmSync(tmpRoot, { recursive: true, force: true });
    } catch {}
  }
}

main().catch((err) => {
  console.error('[swift-e2e] FAILED:', err);
  process.exitCode = 1;
});

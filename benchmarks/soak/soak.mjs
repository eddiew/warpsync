// Loads a running warpsync-server in cycles, each followed by a quiet spell with no clients.
// Memory that keeps rising from one quiet spell to the next is a leak.
//
// usage: node soak.mjs <server pid> (DATABASE_URL set, server on 127.0.0.1:4040)
import { createHmac } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import * as Y from 'yjs';

const PID = process.argv[2];
const CYCLES = Number(process.env.CYCLES ?? 4);
const LOAD_SECONDS = Number(process.env.LOAD_SECONDS ?? 20);
const QUIET_SECONDS = 8;
const WORKSPACES = 3000;
/** Workspaces from here up are never written, so resuming them should cost nothing. */
const FIRST_QUIET_WORKSPACE = 2000;
const CLIENTS = 30;
const SLICES_PER_CLIENT = 60;
const WRITERS = 8;
const TYPISTS = 6;
const SERVER_EDITED_DOCS = 5;
const SERVER = '127.0.0.1:4040';
const YJS_UPDATE = 0x12;

const db = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: WRITERS + 1 });
const totals = { writes: 0, resumes: 0, snapshots: 0, resyncs: 0, edits: 0, errors: 0 };
const resumeMs = [];
let nextDoc = 0;

const base64url = (value) => Buffer.from(value).toString('base64url');

function token(slices) {
  const exp = Math.floor(Date.now() / 1000) + 3600;
  const body = `${base64url('{"alg":"HS256","typ":"JWT"}')}.${base64url(JSON.stringify({ sub: 'soak', slices, exp }))}`;
  return `${body}.${createHmac('sha256', 'soak').update(body).digest('base64url')}`;
}

function report(error) {
  totals.errors += 1;
  if (totals.errors <= 5) console.error('error:', error);
}

/** Opens a socket, says hello, and passes every JSON frame to `onFrame`. */
async function connect(clientId, slices, onFrame) {
  const socket = new WebSocket(`ws://${SERVER}/sync/ws`);
  socket.binaryType = 'arraybuffer';
  const closed = new Promise((resolve) => socket.addEventListener('close', resolve));
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve);
    socket.addEventListener('error', () => reject(new Error('socket failed')));
  });
  socket.addEventListener('message', ({ data }) => {
    if (typeof data !== 'string') return;
    const frame = JSON.parse(data);
    if (frame.type === 'error' || frame.type === 'channel_error') report(data);
    onFrame(frame);
  });
  const send = (frame) => socket.send(JSON.stringify(frame));
  send({ type: 'hello', token: token(slices), client_id: clientId, protocol_version: 2 });
  return {
    socket,
    send,
    close: () => {
      socket.close();
      return closed;
    },
  };
}

/** Reconnects every few seconds, resuming each slice from its stored cursor. */
async function runClient(index, until) {
  const slices = Array.from({ length: SLICES_PER_CLIENT }, (_, n) => {
    const workspace =
      n % 2 ? (index * 31 + n) % FIRST_QUIET_WORKSPACE : FIRST_QUIET_WORKSPACE + ((index * 17 + n) % 1000);
    return `workspace:w${workspace}`;
  });
  const cursors = new Map();
  while (Date.now() < until) {
    const waiting = new Set(slices);
    const isResume = cursors.size > 0;
    const startedAt = performance.now();
    const client = await connect(`client-${index}`, slices, (frame) => {
      if (frame.type === 'tx') cursors.set(frame.slice, frame.cursor);
      if (frame.type === 'snapshot_end') {
        totals.snapshots += 1;
        cursors.set(frame.slice, frame.cursor);
      }
      if (frame.type === 'resync_required') totals.resyncs += 1;
      if (frame.type === 'caught_up') {
        cursors.set(frame.slice, Math.max(frame.cursor, cursors.get(frame.slice) ?? 0));
        if (waiting.delete(frame.slice) && waiting.size === 0 && isResume) {
          resumeMs.push(performance.now() - startedAt);
        }
      }
    });
    if (isResume) totals.resumes += 1;
    client.send({
      type: 'subscribe',
      slices: slices.map((slice) => ({ slice, cursor: cursors.get(slice) })),
    });
    await sleep(Math.min(2000 + Math.random() * 2000, Math.max(0, until - Date.now())));
    await client.close();
  }
}

async function runWriter(until) {
  while (Date.now() < until) {
    const task = Math.floor(Math.random() * 15000);
    if (task % WORKSPACES >= FIRST_QUIET_WORKSPACE) continue;
    const body = `${Math.random()}`.padEnd(300 + (task % 300), 'y');
    await db.query('UPDATE tasks SET body = $1 WHERE id = $2', [body, `t${task}`]);
    totals.writes += 1;
    await sleep(10);
  }
}

/** Opens a new document, types into it, closes it, and moves on. */
async function runTypist(index, until) {
  while (Date.now() < until) {
    const channel = `doc:${nextDoc++}`;
    let joined;
    const channelId = new Promise((resolve) => (joined = resolve));
    const client = await connect(`typist-${index}`, [channel], (frame) => {
      if (frame.type === 'channel_joined') joined(frame.channel_id);
    });
    client.send({ type: 'channel_join', channel });
    const id = await channelId;
    const doc = new Y.Doc();
    doc.on('update', (update) => {
      const frame = Buffer.alloc(5 + update.length);
      frame.writeUInt32LE(id, 0);
      frame.writeUInt8(YJS_UPDATE, 4);
      frame.set(update, 5);
      client.socket.send(frame);
      totals.edits += 1;
    });
    const text = doc.getText('body');
    for (let n = 0; n < 40; n += 1) {
      text.insert(text.length, 'word ');
      await sleep(25);
    }
    await client.close();
  }
}

/** Edits a document nobody has open, the way an app server does. */
async function runServerEdits(index, doc, until) {
  const text = doc.getText('body');
  while (Date.now() < until) {
    const before = Y.encodeStateVector(doc);
    text.insert(text.length, 'server edit ');
    const response = await fetch(`http://${SERVER}/internal/yjs/docs/doc:server-${index}/update`, {
      method: 'POST',
      headers: { authorization: 'Bearer soak' },
      body: Y.encodeStateAsUpdate(doc, before),
    });
    if (!response.ok) report(await response.text());
    await sleep(50);
  }
}

function serverUsage() {
  const status = readFileSync(`/proc/${PID}/status`, 'utf8');
  const fields = readFileSync(`/proc/${PID}/stat`, 'utf8').split(') ')[1].split(' ');
  return {
    rssMb: Number(status.match(/VmRSS:\s+(\d+)/)[1]) / 1024,
    cpuSeconds: (Number(fields[11]) + Number(fields[12])) / 100,
  };
}

const percentile = (values, p) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted.length ? sorted[Math.floor((sorted.length - 1) * p)].toFixed(1) : '-';
};

const serverDocs = Array.from({ length: SERVER_EDITED_DOCS }, () => new Y.Doc());
const rows = [];
for (let cycle = 1; cycle <= CYCLES; cycle += 1) {
  const until = Date.now() + LOAD_SECONDS * 1000;
  resumeMs.length = 0;
  const running = [
    ...Array.from({ length: CLIENTS }, (_, n) => runClient(n, until)),
    ...Array.from({ length: WRITERS }, () => runWriter(until)),
    ...Array.from({ length: TYPISTS }, (_, n) => runTypist(n, until)),
    ...serverDocs.map((doc, n) => runServerEdits(n, doc, until)),
  ];
  await Promise.all(running);
  const loaded = serverUsage();
  await sleep(QUIET_SECONDS * 1000);
  const quiet = serverUsage();
  const metrics = await (await fetch(`http://${SERVER}/metrics`)).json();
  rows.push({
    cycle,
    loadedMb: loaded.rssMb.toFixed(1),
    quietMb: quiet.rssMb.toFixed(1),
    cpuSeconds: quiet.cpuSeconds,
    ringEntries: metrics.ring_entries,
    ringMb: metrics.ring_bytes === undefined ? '-' : (metrics.ring_bytes / 1048576).toFixed(2),
    clients: metrics.connected_clients,
    evicted: metrics.slow_consumers_evicted_total,
    resumeP50: percentile(resumeMs, 0.5),
    resumeP95: percentile(resumeMs, 0.95),
  });
}
console.table(rows);
console.log('load:', JSON.stringify(totals));

const channels = await fetch(`http://${SERVER}/metrics/channels`);
console.log('channels:', channels.ok ? await channels.text() : channels.status);
const { rows: uncompacted } = await db.query(
  `SELECT relname, n_live_tup::int AS rows FROM pg_stat_user_tables ORDER BY relname`
);
console.log('tables:', JSON.stringify(Object.fromEntries(uncompacted.map((r) => [r.relname, r.rows]))));
const { rows: statements } = await db.query(
  `SELECT calls::int, round(total_exec_time::numeric) AS total_ms,
          left(regexp_replace(query, '\\s+', ' ', 'g'), 90) AS query
   FROM pg_stat_statements ORDER BY calls DESC LIMIT 14`
);
console.table(statements);
await db.end();
if (totals.errors > 0) process.exit(1);

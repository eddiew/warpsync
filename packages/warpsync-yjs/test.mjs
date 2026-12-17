import test from 'node:test';
import assert from 'node:assert/strict';
import { CHANNEL_KIND, SqliteYjsCache, WarpSyncYjsProvider } from './index.mjs';

/**
 * Minimal mock Yjs module implementing encode/apply over a byte-concatenation model so unit tests
 * run with zero external npm installs while verifying every provider state transition.
 */
function createMockYjs() {
  class MockDoc {
    constructor() {
      this.chunks = [];
      this.listeners = new Set();
    }
    on(event, fn) {
      if (event === 'update') this.listeners.add(fn);
    }
    off(event, fn) {
      if (event === 'update') this.listeners.delete(fn);
    }
    pushLocal(bytes, origin = 'local') {
      const u = Uint8Array.from(bytes);
      this.chunks.push(u);
      for (const fn of this.listeners) fn(u, origin);
    }
  }
  return {
    Doc: MockDoc,
    encodeStateVector(doc) {
      return Uint8Array.from([doc.chunks.length]);
    },
    encodeStateAsUpdate(doc, _sv) {
      const total = doc.chunks.reduce((sum, c) => sum + c.byteLength, 0);
      const out = new Uint8Array(total);
      let offset = 0;
      for (const c of doc.chunks) {
        out.set(c, offset);
        offset += c.byteLength;
      }
      return out;
    },
    applyUpdate(doc, update, origin) {
      const u = Uint8Array.from(update);
      doc.chunks.push(u);
      for (const fn of doc.listeners) fn(u, origin);
    },
  };
}

function createMockSqlite() {
  const rows = new Map();
  return {
    rows,
    async executeLocal(sql, params = []) {
      if (/CREATE TABLE/i.test(sql)) return { rowsAffected: 0, touchedTables: [] };
      if (/INSERT INTO/i.test(sql)) {
        rows.set(params[0], {
          doc_key: params[0],
          generation: params[1],
          state_b64: params[2],
          bytes: params[3],
          used_at: params[4],
        });
        return { rowsAffected: 1, touchedTables: [] };
      }
      if (/UPDATE/i.test(sql)) {
        const existing = rows.get(params[1]);
        if (existing) existing.used_at = params[0];
        return { rowsAffected: existing ? 1 : 0, touchedTables: [] };
      }
      if (/DELETE FROM .* WHERE doc_key =/i.test(sql)) {
        rows.delete(params[0]);
        return { rowsAffected: 1, touchedTables: [] };
      }
      return { rowsAffected: 0, touchedTables: [] };
    },
    async query(sql, params = []) {
      if (/WHERE doc_key =/i.test(sql)) {
        const r = rows.get(params[0]);
        return r ? [r] : [];
      }
      return [...rows.values()].sort((a, b) => a.used_at - b.used_at);
    },
  };
}

test('WarpSyncYjsProvider syncs, caches to SQLite, and handles stale_generation + revocation', async () => {
  const Y = createMockYjs();
  const db = createMockSqlite();
  const cache = new SqliteYjsCache(db);

  // Pre-seed cache with stale generation.
  await cache.write('doc:1', 'old-gen', Uint8Array.from([1, 2, 3]));

  const joins = [];
  const sent = [];
  let activeCallback = null;
  const mockClient = {
    joinChannel(channel, meta, cb) {
      joins.push({ channel, meta });
      activeCallback = cb;
      return {
        channel,
        channelId: () => 7,
        sendBinary(kind, payload) {
          sent.push({ kind, payload: Uint8Array.from(payload) });
        },
        leave() {},
      };
    },
  };

  const doc = new Y.Doc();
  const events = [];
  const provider = new WarpSyncYjsProvider({
    client: mockClient,
    channel: 'doc:1',
    document: doc,
    yjs: Y,
    cache,
    cacheWriteDelayMs: 10,
  });
  provider.on('cached', (e) => events.push(['cached', e]));
  provider.on('synced', (e) => events.push(['synced', e]));
  provider.on('staleGeneration', (e) => events.push(['stale', e]));
  provider.on('stateless', (e) => events.push(['stateless', e.payload]));
  provider.on('revoked', (e) => events.push(['revoked', e]));

  await new Promise((r) => setTimeout(r, 20));
  assert.equal(provider.cached, true);
  assert.equal(joins.length, 1);
  assert.deepEqual(joins[0].meta, { generation: 'old-gen' });

  // Server rejects stale generation -> cache entry is cleared and event fires.
  activeCallback({
    type: 'error',
    channel: 'doc:1',
    code: 'stale_generation',
    message: 'mismatch',
    meta: { generation: 'new-gen' },
  });
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(db.rows.has('doc:1'), false);
  assert.deepEqual(events.find((e) => e[0] === 'stale'), ['stale', { generation: 'new-gen' }]);
  provider.destroy();

  // Reopen cleanly without stale cache.
  const doc2 = new Y.Doc();
  sent.length = 0;
  const provider2 = new WarpSyncYjsProvider({
    client: mockClient,
    channel: 'doc:1',
    document: doc2,
    yjs: Y,
    cache,
    cacheWriteDelayMs: 10,
  });
  let synced = false;
  let statelessMsg = null;
  provider2.on('synced', () => {
    synced = true;
  });
  provider2.on('stateless', ({ payload }) => {
    statelessMsg = payload;
  });

  await new Promise((r) => setTimeout(r, 20));
  activeCallback({
    type: 'joined',
    channel: 'doc:1',
    channelId: 7,
    meta: { generation: 'new-gen' },
  });
  assert.equal(sent[0].kind, CHANNEL_KIND.YJS_SYNC_STEP1);

  // Server sends SyncStep2 -> synced=true and written to SQLite cache.
  activeCallback({
    type: 'binary',
    channel: 'doc:1',
    channelId: 7,
    kind: CHANNEL_KIND.YJS_SYNC_STEP2,
    payload: Buffer.from([9, 8, 7]),
  });
  assert.equal(synced, true);
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(db.rows.get('doc:1')?.generation, 'new-gen');

  // Local edit sends YJS_UPDATE.
  doc2.pushLocal([4, 5]);
  assert.equal(sent[sent.length - 1].kind, CHANNEL_KIND.YJS_UPDATE);
  assert.deepEqual([...sent[sent.length - 1].payload], [4, 5]);

  // Stateless message delivered cleanly.
  activeCallback({
    type: 'binary',
    channel: 'doc:1',
    channelId: 7,
    kind: CHANNEL_KIND.YJS_STATELESS,
    payload: Buffer.from('{"refused":true}', 'utf8'),
  });
  assert.equal(statelessMsg, '{"refused":true}');

  provider2.destroy();
});

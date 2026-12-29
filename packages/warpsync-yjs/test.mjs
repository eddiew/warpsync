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

test('WarpSyncYjsProvider defaults to native channel cache and skips flush on revoke', async () => {
  const Y = createMockYjs();
  const nativeStore = new Map();
  const writes = [];
  const removals = [];
  let activeCallback = null;

  const mockNativeClient = {
    joinChannel(channel, _meta, cb) {
      activeCallback = cb;
      return {
        channel,
        channelId: () => 42,
        sendBinary() {},
        leave() {},
      };
    },
    async readChannelCache(channel) {
      return nativeStore.get(channel) ?? null;
    },
    async writeChannelCache(channel, generation, state) {
      const copy = Uint8Array.from(state);
      writes.push({ channel, generation, state: copy });
      nativeStore.set(channel, { generation, state: copy });
    },
    async removeChannelCache(channel) {
      removals.push(channel);
      nativeStore.delete(channel);
    },
    async clearChannelCache() {
      nativeStore.clear();
    },
  };

  // Pre-seed native cache.
  nativeStore.set('doc:native', {
    generation: 'gen-1',
    state: Uint8Array.from([10, 20]),
  });

  // 1. Default provider auto-wires native channel cache without passing `cache`.
  const doc = new Y.Doc();
  let revokedCount = 0;
  const provider = new WarpSyncYjsProvider({
    client: mockNativeClient,
    channel: 'doc:native',
    document: doc,
    yjs: Y,
    cacheWriteDelayMs: 30,
  });
  provider.on('revoked', () => {
    revokedCount += 1;
  });

  await new Promise((r) => setTimeout(r, 15));
  assert.equal(provider.cached, true);
  assert.equal(provider.generation, 'gen-1');

  activeCallback({
    type: 'joined',
    channel: 'doc:native',
    channelId: 42,
    meta: { generation: 'gen-1' },
  });
  activeCallback({
    type: 'binary',
    channel: 'doc:native',
    channelId: 42,
    kind: CHANNEL_KIND.YJS_SYNC_STEP2,
    payload: Buffer.from([30]),
  });
  assert.equal(writes.length, 1);

  // Trigger a local edit (schedules debounced write), then revoke before timer fires!
  doc.pushLocal([40, 50]);
  activeCallback({
    type: 'revoked',
    channel: 'doc:native',
    channelId: 42,
    reason: 'permission_removed',
  });
  assert.equal(revokedCount, 1);
  assert.equal(provider.generation, null);

  // destroy() after revocation MUST NOT flush revoked data back into cache!
  const writesBeforeDestroy = writes.length;
  provider.destroy();
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(writes.length, writesBeforeDestroy);
  assert.equal(nativeStore.has('doc:native'), false);
  assert.deepEqual(removals, ['doc:native']);

  // 2. Explicit `cache: null` disables caching even when client has native cache methods.
  const doc2 = new Y.Doc();
  nativeStore.set('doc:disabled', { generation: 'g1', state: Uint8Array.from([1]) });
  const provider2 = new WarpSyncYjsProvider({
    client: mockNativeClient,
    channel: 'doc:disabled',
    document: doc2,
    yjs: Y,
    cache: null,
  });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(provider2.cached, false);
  provider2.destroy();

  // 3. SqliteYjsCache delegates to native cache unless custom tableName is given.
  const defaultCache = new SqliteYjsCache(mockNativeClient);
  await defaultCache.write('doc:via-helper', 'g9', Uint8Array.from([7, 8]));
  const got = await defaultCache.read('doc:via-helper');
  assert.equal(got.generation, 'g9');
  assert.deepEqual([...got.state], [7, 8]);
  await defaultCache.remove('doc:via-helper');
  assert.equal(await defaultCache.read('doc:via-helper'), null);

  const customDb = createMockSqlite();
  const customClient = { ...mockNativeClient, ...customDb };
  const customCache = new SqliteYjsCache(customClient, { tableName: 'custom_yjs_cache' });
  await customCache.write('doc:custom', 'g1', Uint8Array.from([9]));
  assert.equal(customDb.rows.has('doc:custom'), true);
  assert.equal(nativeStore.has('doc:custom'), false);
});

test('WarpSyncYjsProvider accepts additive seq in ChannelJoined meta without disturbing generation cache', async () => {
  const Y = createMockYjs();
  const nativeStore = new Map();
  let activeCallback = null;
  let lastJoinMeta = null;

  const mockNativeClient = {
    joinChannel(channel, meta, cb) {
      lastJoinMeta = meta;
      activeCallback = cb;
      return {
        channel,
        channelId: () => 99,
        sendBinary() {},
        leave() {},
      };
    },
    async readChannelCache(channel) {
      return nativeStore.get(channel) ?? null;
    },
    async writeChannelCache(channel, generation, state) {
      nativeStore.set(channel, { generation, state: Uint8Array.from(state) });
    },
    async removeChannelCache(channel) {
      nativeStore.delete(channel);
    },
  };

  // Pre-seed as if populated by Protocol v4 slice-bound background channel sync.
  nativeStore.set('doc:synced', {
    generation: 'gen-v4',
    state: Uint8Array.from([1, 2, 3]),
  });

  const doc = new Y.Doc();
  const provider = new WarpSyncYjsProvider({
    client: mockNativeClient,
    channel: 'doc:synced',
    document: doc,
    yjs: Y,
    cacheWriteDelayMs: 20,
  });

  await new Promise((r) => setTimeout(r, 15));
  assert.equal(provider.cached, true);
  assert.deepEqual(lastJoinMeta, { generation: 'gen-v4' });

  // Server sends Protocol v4 ChannelJoined with both `generation` and additive `seq`.
  activeCallback({
    type: 'joined',
    channel: 'doc:synced',
    channelId: 99,
    meta: { generation: 'gen-v4', seq: 17 },
  });
  assert.equal(provider.generation, 'gen-v4');

  provider.destroy();
});

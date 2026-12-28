'use strict';

/**
 * Standard WarpSync binary channel frame kind tags matching `warpsync-protocol::channel_frame_kind`.
 */
const CHANNEL_KIND = Object.freeze({
  EPHEMERAL_BROADCAST: 0x00,
  EPHEMERAL_DIRECT: 0x01,
  YJS_SYNC_STEP1: 0x10,
  YJS_SYNC_STEP2: 0x11,
  YJS_UPDATE: 0x12,
  YJS_AWARENESS: 0x13,
  YJS_STATELESS: 0x14,
});

const DEFAULT_CACHE_TABLE = '_warpsync_yjs_cache';
const DEFAULT_CACHE_WRITE_DELAY_MS = 1000;
const DEFAULT_MAX_CACHE_BYTES = 256 * 1024 * 1024;
const CACHE_ORIGIN = Symbol('warpsync-yjs-cache');

function toUint8Array(data) {
  if (data instanceof Uint8Array) return data;
  if (Buffer.isBuffer(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (typeof data === 'string') return Buffer.from(data, 'base64');
  return new Uint8Array(data);
}

function toBase64(bytes) {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64');
}

function validateTableName(name) {
  if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(name)) {
    throw new Error(`Invalid SQLite cache table name: ${name}`);
  }
  return name;
}

function hasNativeChannelCache(client) {
  return (
    client != null &&
    typeof client.readChannelCache === 'function' &&
    typeof client.writeChannelCache === 'function' &&
    typeof client.removeChannelCache === 'function'
  );
}

function createNativeChannelCacheAdapter(client) {
  return {
    async read(docKey) {
      const entry = await client.readChannelCache(docKey);
      if (!entry || typeof entry.generation !== 'string' || !entry.state) return null;
      return {
        generation: entry.generation,
        state: toUint8Array(entry.state),
      };
    },
    async write(docKey, generation, state) {
      await client.writeChannelCache(docKey, generation, toUint8Array(state));
    },
    async remove(docKey) {
      await client.removeChannelCache(docKey);
    },
  };
}

/**
 * Local SQLite persistence helper storing Yjs snapshots + generations inside WarpSync's
 * co-located local SQLite database (no IndexedDB, works identically on desktop and mobile).
 *
 * When `db` exposes WarpSync's native channel cache methods (`readChannelCache` /
 * `writeChannelCache` / `removeChannelCache`) and no custom `tableName` is provided, all
 * operations delegate directly to the native SQLite `__warpsync_channel_cache` table.
 */
class SqliteYjsCache {
  /**
   * @param {{ query?: Function, executeLocal?: Function, readChannelCache?: Function, writeChannelCache?: Function, removeChannelCache?: Function, clearChannelCache?: Function }} db
   * @param {{ tableName?: string, maxBytes?: number }} [options]
   */
  constructor(db, options = {}) {
    this._db = db;
    this._native =
      !options.tableName && hasNativeChannelCache(db)
        ? createNativeChannelCacheAdapter(db)
        : null;
    this._table = validateTableName(options.tableName ?? DEFAULT_CACHE_TABLE);
    this._maxBytes = options.maxBytes ?? DEFAULT_MAX_CACHE_BYTES;
    this._initPromise = null;
  }

  ensureTable() {
    if (this._native) {
      return Promise.resolve();
    }
    if (!this._initPromise) {
      this._initPromise = this._db.executeLocal(
        `CREATE TABLE IF NOT EXISTS "${this._table}" (
          doc_key TEXT PRIMARY KEY,
          generation TEXT NOT NULL,
          state_b64 TEXT NOT NULL,
          bytes INTEGER NOT NULL,
          used_at INTEGER NOT NULL
        )`,
        [],
      );
    }
    return this._initPromise;
  }

  /**
   * @param {string} docKey
   * @returns {Promise<{ generation: string, state: Uint8Array } | null>}
   */
  async read(docKey) {
    if (this._native) {
      return this._native.read(docKey);
    }
    await this.ensureTable();
    const rows = await this._db.query(
      `SELECT generation, state_b64 FROM "${this._table}" WHERE doc_key = ? LIMIT 1`,
      [docKey],
    );
    if (!rows || rows.length === 0) return null;
    const row = rows[0];
    if (typeof row.generation !== 'string' || typeof row.state_b64 !== 'string') return null;
    void this._db
      .executeLocal(`UPDATE "${this._table}" SET used_at = ? WHERE doc_key = ?`, [
        Date.now(),
        docKey,
      ])
      .catch(() => {});
    return {
      generation: row.generation,
      state: toUint8Array(row.state_b64),
    };
  }

  /**
   * @param {string} docKey
   * @param {string} generation
   * @param {Uint8Array} state
   */
  async write(docKey, generation, state) {
    if (this._native) {
      await this._native.write(docKey, generation, state);
      return;
    }
    await this.ensureTable();
    const stateB64 = toBase64(state);
    await this._db.executeLocal(
      `INSERT INTO "${this._table}" (doc_key, generation, state_b64, bytes, used_at)
       VALUES (?, ?, ?, ?, ?)
       ON CONFLICT(doc_key) DO UPDATE SET
         generation = excluded.generation,
         state_b64 = excluded.state_b64,
         bytes = excluded.bytes,
         used_at = excluded.used_at`,
      [docKey, generation, stateB64, state.byteLength, Date.now()],
    );
    await this._evictIfNeeded();
  }

  async remove(docKey) {
    if (this._native) {
      await this._native.remove(docKey);
      return;
    }
    await this.ensureTable();
    await this._db.executeLocal(`DELETE FROM "${this._table}" WHERE doc_key = ?`, [docKey]);
  }

  async clearPrefix(prefix) {
    if (this._native) {
      if (typeof this._db.clearChannelCache === 'function') {
        await this._db.clearChannelCache();
      }
      return;
    }
    await this.ensureTable();
    await this._db.executeLocal(`DELETE FROM "${this._table}" WHERE doc_key LIKE ?`, [
      `${prefix}%`,
    ]);
  }

  async _evictIfNeeded() {
    if (!Number.isFinite(this._maxBytes) || this._maxBytes <= 0) return;
    const rows = await this._db.query(
      `SELECT doc_key, bytes FROM "${this._table}" ORDER BY used_at ASC`,
      [],
    );
    let total = 0;
    for (const r of rows) total += Number(r.bytes) || 0;
    if (total <= this._maxBytes) return;
    for (const r of rows) {
      if (total <= this._maxBytes) break;
      await this._db.executeLocal(`DELETE FROM "${this._table}" WHERE doc_key = ?`, [r.doc_key]);
      total -= Number(r.bytes) || 0;
    }
  }
}

/**
 * Yjs document provider multiplexed over WarpSync's existing authenticated WebSocket channel
 * with optional local SQLite snapshot persistence.
 */
class WarpSyncYjsProvider {
  /**
   * @param {{
   *   client: { joinChannel: Function, query?: Function, executeLocal?: Function },
   *   channel: string,
   *   document: import('yjs').Doc,
   *   yjs: typeof import('yjs'),
   *   awareness?: { on: Function, off: Function, getLocalState: Function, clientID: number } | null,
   *   encodeAwarenessUpdate?: Function,
   *   applyAwarenessUpdate?: Function,
   *   cache?: SqliteYjsCache | null,
   *   cacheKey?: string,
   *   cacheWriteDelayMs?: number,
   * }} options
   */
  constructor(options) {
    if (!options || !options.client || !options.channel || !options.document || !options.yjs) {
      throw new TypeError('WarpSyncYjsProvider requires client, channel, document, and yjs');
    }
    this.client = options.client;
    this.channel = options.channel;
    this.document = options.document;
    this.Y = options.yjs;
    this.awareness = options.awareness ?? null;
    this._encodeAwarenessUpdate = options.encodeAwarenessUpdate ?? null;
    this._applyAwarenessUpdate = options.applyAwarenessUpdate ?? null;
    this._cache =
      options.cache === undefined
        ? hasNativeChannelCache(options.client)
          ? createNativeChannelCacheAdapter(options.client)
          : null
        : options.cache;
    this._cacheKey = options.cacheKey ?? options.channel;
    this._cacheWriteDelayMs = options.cacheWriteDelayMs ?? DEFAULT_CACHE_WRITE_DELAY_MS;

    this.synced = false;
    this.cached = false;
    this.connected = false;
    this.generation = null;

    this._handle = null;
    this._destroyed = false;
    this._revoked = false;
    this._cacheTimer = null;
    this._listeners = new Map();

    this._onDocUpdate = (update, origin) => {
      if (this._destroyed || this._revoked || origin === this || origin === CACHE_ORIGIN) return;
      this._scheduleCacheWrite();
      if (this._handle && this.connected) {
        try {
          this._handle.sendBinary(CHANNEL_KIND.YJS_UPDATE, Buffer.from(update));
        } catch {
          // Offline or reconnecting: the edit stays in Y.Doc / SQLite cache and will
          // reconcile automatically via SyncStep1/SyncStep2 upon rejoin.
        }
      }
    };

    this._onAwarenessUpdate = ({ added, updated, removed }, origin) => {
      if (this._destroyed || origin === this || !this.awareness || !this._encodeAwarenessUpdate) {
        return;
      }
      if (!this._handle || !this.connected) return;
      const changed = added.concat(updated).concat(removed);
      if (changed.length === 0) return;
      const encoded = this._encodeAwarenessUpdate(this.awareness, changed);
      try {
        this._handle.sendBinary(CHANNEL_KIND.YJS_AWARENESS, Buffer.from(encoded));
      } catch {
        // Ephemeral awareness; safe to drop while reconnecting.
      }
    };

    this.document.on('update', this._onDocUpdate);
    if (this.awareness) {
      this.awareness.on('update', this._onAwarenessUpdate);
    }

    void this._start();
  }

  on(event, fn) {
    let set = this._listeners.get(event);
    if (!set) {
      set = new Set();
      this._listeners.set(event, set);
    }
    set.add(fn);
    return () => this.off(event, fn);
  }

  off(event, fn) {
    const set = this._listeners.get(event);
    if (set) set.delete(fn);
  }

  _emit(event, payload) {
    const set = this._listeners.get(event);
    if (!set) return;
    for (const fn of set) fn(payload);
  }

  /**
   * Sends a stateless binary or UTF-8 string message on this document channel.
   * @param {string | Uint8Array | Buffer} payload
   */
  sendStateless(payload) {
    if (this._destroyed || !this._handle || !this.connected) return false;
    const buf = typeof payload === 'string' ? Buffer.from(payload, 'utf8') : Buffer.from(payload);
    try {
      this._handle.sendBinary(CHANNEL_KIND.YJS_STATELESS, buf);
      return true;
    } catch {
      return false;
    }
  }

  async _start() {
    if (this._cache) {
      try {
        const entry = await this._cache.read(this._cacheKey);
        if (this._destroyed) return;
        if (entry && entry.state.byteLength > 0) {
          this.Y.applyUpdate(this.document, entry.state, CACHE_ORIGIN);
          this.generation = entry.generation;
          this.cached = true;
          this._emit('cached', { generation: entry.generation });
        }
      } catch {
        // Cache read errors degrade cleanly to cold server sync.
      }
    }
    if (this._destroyed) return;
    this._attach(this.generation ? { generation: this.generation } : null);
  }

  _attach(meta) {
    if (this._destroyed) return;
    if (this._handle) {
      this._handle.leave();
      this._handle = null;
    }
    this._handle = this.client.joinChannel(this.channel, meta, (event) => {
      if (this._destroyed) return;
      this._onChannelEvent(event);
    });
  }

  _onChannelEvent(event) {
    switch (event.type) {
      case 'joined': {
        this.connected = true;
        this._revoked = false;
        if (event.meta && typeof event.meta.generation === 'string') {
          this.generation = event.meta.generation;
        }
        // Send client SyncStep1 (state vector) immediately so server returns only the diff.
        const sv = this.Y.encodeStateVector(this.document);
        try {
          this._handle.sendBinary(CHANNEL_KIND.YJS_SYNC_STEP1, Buffer.from(sv));
        } catch {
          // Will retry on next reconnect.
        }
        this._emit('status', { status: 'connected' });
        break;
      }
      case 'binary': {
        const payload = toUint8Array(event.payload);
        if (event.kind === CHANNEL_KIND.YJS_SYNC_STEP1) {
          // Server sent its state vector: reply with our missing diff (e.g. offline edits).
          const diff = this.Y.encodeStateAsUpdate(this.document, payload);
          if (diff.byteLength > 2) {
            try {
              this._handle.sendBinary(CHANNEL_KIND.YJS_SYNC_STEP2, Buffer.from(diff));
            } catch {
              // Ignored on transient disconnect.
            }
          }
        } else if (event.kind === CHANNEL_KIND.YJS_SYNC_STEP2) {
          if (payload.byteLength > 0) {
            this.Y.applyUpdate(this.document, payload, this);
          }
          if (!this.synced) {
            this.synced = true;
            this._emit('synced', { state: true });
          }
          this._writeCacheNow();
        } else if (event.kind === CHANNEL_KIND.YJS_UPDATE) {
          if (payload.byteLength > 0) {
            this.Y.applyUpdate(this.document, payload, this);
          }
          this._scheduleCacheWrite();
        } else if (event.kind === CHANNEL_KIND.YJS_AWARENESS) {
          if (this.awareness && this._applyAwarenessUpdate && payload.byteLength > 0) {
            this._applyAwarenessUpdate(this.awareness, payload, this);
          }
        } else if (event.kind === CHANNEL_KIND.YJS_STATELESS) {
          this._emit('stateless', {
            payload: Buffer.from(payload).toString('utf8'),
            bytes: payload,
          });
        }
        break;
      }
      case 'error': {
        this.connected = false;
        if (event.code === 'stale_generation') {
          // Server history generation changed: cancel pending writes, drop local cache, and notify
          // caller so it can recreate a fresh Y.Doc without merging divergent histories.
          this.generation = null;
          if (this._cacheTimer) {
            clearTimeout(this._cacheTimer);
            this._cacheTimer = null;
          }
          if (this._cache) {
            void this._cache.remove(this._cacheKey).catch(() => {});
          }
          this._emit('staleGeneration', {
            generation: event.meta && typeof event.meta.generation === 'string'
              ? event.meta.generation
              : null,
          });
          return;
        }
        if (event.code === 'forbidden' || event.code === 'unknown_channel') {
          this._revoked = true;
          this.generation = null;
          if (this._cacheTimer) {
            clearTimeout(this._cacheTimer);
            this._cacheTimer = null;
          }
          if (this._cache) {
            void this._cache.remove(this._cacheKey).catch(() => {});
          }
        }
        this._emit('error', {
          code: event.code,
          message: event.message,
          meta: event.meta,
        });
        break;
      }
      case 'revoked': {
        this.connected = false;
        this._revoked = true;
        this.generation = null;
        if (this._cacheTimer) {
          clearTimeout(this._cacheTimer);
          this._cacheTimer = null;
        }
        if (this._cache) {
          void this._cache.remove(this._cacheKey).catch(() => {});
        }
        this._emit('revoked', { reason: event.reason ?? 'revoked' });
        break;
      }
      case 'disconnected': {
        this.connected = false;
        this._emit('status', { status: 'disconnected' });
        break;
      }
    }
  }

  _scheduleCacheWrite() {
    if (!this._cache || !this.generation || this._destroyed || this._revoked || this._cacheTimer) {
      return;
    }
    this._cacheTimer = setTimeout(() => {
      this._cacheTimer = null;
      this._writeCacheNow();
    }, this._cacheWriteDelayMs);
    if (this._cacheTimer && typeof this._cacheTimer.unref === 'function') {
      this._cacheTimer.unref();
    }
  }

  _writeCacheNow() {
    if (
      !this._cache ||
      !this.generation ||
      this._destroyed ||
      this._revoked ||
      (!this.synced && !this.cached)
    ) {
      return;
    }
    const state = this.Y.encodeStateAsUpdate(this.document);
    void this._cache.write(this._cacheKey, this.generation, state).catch(() => {});
  }

  destroy() {
    if (this._destroyed) return;
    clearTimeout(this._cacheTimer);
    this._cacheTimer = null;
    if (!this._revoked) {
      this._writeCacheNow();
    }
    this._destroyed = true;
    this.connected = false;
    this.document.off('update', this._onDocUpdate);
    if (this.awareness) {
      this.awareness.off('update', this._onAwarenessUpdate);
    }
    if (this._handle) {
      this._handle.leave();
      this._handle = null;
    }
    this._listeners.clear();
  }
}

module.exports = {
  CHANNEL_KIND,
  CACHE_ORIGIN,
  SqliteYjsCache,
  WarpSyncYjsProvider,
};

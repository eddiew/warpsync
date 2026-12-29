'use strict';

const {
  NativeWarpSyncClient,
  NativeWriteTx,
  NativeReadTx,
  SliceSubscriptionHandle,
} = require('./loader.cjs');
const { randomUUID } = require('node:crypto');

/**
 * Normalizes a JS SQL parameter array so any `undefined` entries become `null`
 * before crossing the N-API boundary.
 * @param {unknown[] | null | undefined} params
 * @returns {unknown[] | null}
 */
function normalizeParams(params) {
  if (params == null) {
    return null;
  }
  if (!Array.isArray(params)) {
    throw new TypeError('SQL params must be an array, null, or undefined');
  }
  for (let i = 0; i < params.length; i++) {
    if (params[i] === undefined) {
      return params.map((v) => (v === undefined ? null : v));
    }
  }
  return params;
}

/**
 * Normalizes a batch of JS SQL parameter rows so any `undefined` entries become `null`.
 * @param {unknown[][]} paramRows
 * @returns {unknown[][]}
 */
function normalizeParamRows(paramRows) {
  if (!Array.isArray(paramRows)) {
    throw new TypeError('paramRows must be an array of parameter arrays');
  }
  return paramRows.map((row) => normalizeParams(row) ?? []);
}

/**
 * Helper constructing a full-row `upsert` RowOp.
 * @param {string} table
 * @param {string} id
 * @param {Record<string, unknown>} row
 */
function upsert(table, id, row) {
  return { op: 'upsert', table, id, row };
}

/**
 * Helper constructing a partial field-merge `patch` RowOp.
 * @param {string} table
 * @param {string} id
 * @param {Record<string, unknown>} fields
 */
function patch(table, id, fields) {
  return { op: 'patch', table, id, fields };
}

/**
 * Helper constructing a `delete` RowOp.
 * @param {string} table
 * @param {string} id
 */
function del(table, id) {
  return { op: 'delete', table, id };
}

/**
 * Interactive `BEGIN IMMEDIATE` write transaction handle returned by
 * `WarpSyncClient.beginWriteTx()`.
 *
 * Dropping without calling `commit()` automatically rolls back the transaction.
 */
class WriteTransactionHandle {
  /**
   * @param {import('./index.d.ts').NativeWriteTx} nativeTx
   */
  constructor(nativeTx) {
    this._native = nativeTx;
  }

  /**
   * Executes a SQL query inside this write transaction and returns raw SQLite scalar row objects.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  query(sql, params = null) {
    return this._native.query(sql, normalizeParams(params));
  }

  /**
   * Executes a SQL query inside this write transaction and returns `{ columnNames, rows }`
   * with raw SQLite scalars.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').RawQueryResult>}
   */
  queryRaw(sql, params = null) {
    return this._native.queryRaw(sql, normalizeParams(params));
  }

  /**
   * Executes a parameterized local SQL statement inside this transaction.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocal(sql, params = null) {
    return this._native.executeLocal(sql, normalizeParams(params));
  }

  /**
   * Executes a local SQL batch inside this transaction.
   * @param {string} sql
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocalBatch(sql) {
    return this._native.executeLocalBatch(sql);
  }

  /**
   * Executes a parameterized local SQL statement once per row in `paramRows` inside this transaction.
   * @param {string} sql
   * @param {unknown[][]} paramRows
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocalMany(sql, paramRows) {
    return this._native.executeLocalMany(sql, normalizeParamRows(paramRows));
  }

  /**
   * Executes a SQL statement without synced-table write denial inside this transaction.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeUnchecked(sql, params = null) {
    return this._native.executeUnchecked(sql, normalizeParams(params));
  }

  /**
   * Executes a parameterized SQL statement once per row in `paramRows` without synced-table
   * write denial inside this transaction.
   * @param {string} sql
   * @param {unknown[][]} paramRows
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeUncheckedMany(sql, paramRows) {
    return this._native.executeUncheckedMany(sql, normalizeParamRows(paramRows));
  }

  /**
   * Commits the write transaction and triggers reactive query/table notifications atomically.
   * @returns {Promise<void>}
   */
  commit() {
    return this._native.commit();
  }

  /**
   * Rolls back the write transaction cleanly without firing notifications.
   * @returns {Promise<void>}
   */
  rollback() {
    return this._native.rollback();
  }
}

/**
 * Interactive `BEGIN DEFERRED` read transaction handle returned by
 * `WarpSyncClient.beginReadTx()`.
 *
 * Provides a consistent read snapshot across multiple queries. Call `finish()` (or let it
 * be GC'd) to return the underlying connection to the read pool.
 */
class ReadTransactionHandle {
  /**
   * @param {import('./index.d.ts').NativeReadTx} nativeTx
   */
  constructor(nativeTx) {
    this._native = nativeTx;
  }

  /**
   * Executes a SQL query against this read snapshot and returns raw SQLite scalar row objects.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  query(sql, params = null) {
    return this._native.query(sql, normalizeParams(params));
  }

  /**
   * Executes a SQL query against this read snapshot and returns `{ columnNames, rows }`
   * with raw SQLite scalars.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').RawQueryResult>}
   */
  queryRaw(sql, params = null) {
    return this._native.queryRaw(sql, normalizeParams(params));
  }

  /**
   * Ends the read transaction and returns the connection to the read pool. Idempotent.
   * @returns {Promise<void>}
   */
  finish() {
    return this._native.finish();
  }
}

/**
 * High-level Node.js / Electron WarpSync client backed by native SQLite and a
 * reconnecting Rust WebSocket runtime.
 */
class WarpSyncClient {
  /**
   * @param {import('./index.d.ts').NativeWarpSyncClient} nativeClient
   */
  constructor(nativeClient) {
    this._native = nativeClient;
    this._hasDirectReader = nativeClient.hasDirectReader();
  }

  /**
   * Opens local SQLite and connects to the WarpSync server.
   * @param {import('./index.d.ts').ConnectOptions} options
   * @returns {Promise<WarpSyncClient>}
   */
  static async connect(options) {
    const nativeClient = await NativeWarpSyncClient.connect(options);
    return new WarpSyncClient(nativeClient);
  }

  /**
   * Opens an offline-first local SQLite database without starting a WebSocket sync session.
   * Call `connectSync()` later to attach live WebSocket sync.
   * @param {import('./index.d.ts').LocalOpenOptions} options
   * @returns {Promise<WarpSyncClient>}
   */
  static async openLocal(options) {
    const nativeClient = await NativeWarpSyncClient.openLocal(options);
    return new WarpSyncClient(nativeClient);
  }

  /**
   * Attaches (or replaces) the background WebSocket sync session against the open local SQLite DB.
   * @param {import('./index.d.ts').SyncSessionOptions} options
   * @returns {Promise<void>}
   */
  connectSync(options) {
    return this._native.connectSync(options);
  }

  /**
   * Stops ONLY the WebSocket sync session and transitions status to `Disconnected`, keeping
   * local SQLite reads, writes, transactions, and reactive subscriptions alive.
   * @returns {Promise<void>}
   */
  disconnectSync() {
    return this._native.disconnectSync();
  }

  /**
   * Replaces the authentication token and default slices used on subsequent reconnects/refreshes.
   * @param {string} token
   * @param {string[]} slices
   * @returns {Promise<void>}
   */
  updateToken(token, slices) {
    return this._native.updateToken(token, slices);
  }

  /**
   * Waits until the client is connected and every subscribed slice is synced.
   * @param {number} [timeoutMs]
   * @returns {Promise<void>}
   */
  waitSynced(timeoutMs) {
    return this._native.waitSynced(timeoutMs);
  }

  /**
   * Waits until `slice` has finished syncing on the current connection.
   * @param {string} slice
   * @param {number} [timeoutMs]
   * @returns {Promise<void>}
   */
  waitForSlice(slice, timeoutMs) {
    return this._native.waitForSlice(slice, timeoutMs ?? null);
  }

  /**
   * Waits until every request ID in `requestIds` has been observed as committed into local SQLite.
   * @param {string[]} requestIds
   * @param {number} [timeoutMs]
   * @returns {Promise<void>}
   */
  waitForRequests(requestIds, timeoutMs) {
    return this._native.waitForRequests(requestIds, timeoutMs ?? null);
  }

  /**
   * Returns `true` if `requestId` has recently been observed as committed into local SQLite.
   * @param {string} requestId
   * @returns {boolean}
   */
  isRequestSettled(requestId) {
    return this._native.isRequestSettled(requestId);
  }

  /**
   * Waits until every currently desired granted slice with `priority <= maxPriority` has synced.
   * @param {number} maxPriority
   * @param {number} [timeoutMs]
   * @returns {Promise<void>}
   */
  waitForPriority(maxPriority, timeoutMs) {
    return this._native.waitForPriority(maxPriority, timeoutMs ?? null);
  }

  /**
   * Acquires a ref-counted, priority/TTL-aware subscription handle for `slice`.
   * @param {string} slice
   * @param {import('./index.d.ts').SliceSubscribeOptions} [options]
   * @returns {Promise<import('./index.d.ts').SliceSubscriptionHandle>}
   */
  subscribeSlice(slice, options) {
    return this._native.subscribeSlice(slice, options ?? null);
  }

  /**
   * Explicitly unsubscribes and evicts `slice` from local SQLite state.
   * @param {string} slice
   * @returns {Promise<void>}
   */
  evictSlice(slice) {
    return this._native.evictSlice(slice);
  }

  /**
   * Executes a synchronous, zero-thread-hop SQL query directly against the local WAL
   * SQLite file, returning standard raw SQLite scalar row objects.
   * Requires a file-backed `dbPath` and open client.
   * @param {string} sql
   * @param {Array<string | number | boolean | null | undefined>} [params]
   * @returns {Array<Record<string, unknown>>}
   */
  querySync(sql, params = null) {
    return this._native.querySync(sql, normalizeParams(params));
  }

  /**
   * Executes a parameterized SQL query against local SQLite, returning raw SQLite scalar row objects.
   * Uses the direct WAL reader when available (zero thread hops), falling back
   * to the async SQLite read pool / actor for `:memory:` databases.
   * @param {string} sql
   * @param {Array<string | number | boolean | null | undefined>} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  async query(sql, params = null) {
    const normalized = normalizeParams(params);
    if (this._hasDirectReader) {
      return this._native.querySync(sql, normalized);
    }
    return this._native.query(sql, normalized);
  }

  /**
   * Executes a parameterized SQL query asynchronously on the WAL read pool (via `spawn_blocking`
   * for file-backed DBs, or the SQLite actor for `:memory:`), returning raw SQLite scalar row objects.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  queryAsync(sql, params = null) {
    return this._native.queryAsync(sql, normalizeParams(params));
  }

  /**
   * Executes a parameterized SQL query asynchronously on the WAL read pool (via `spawn_blocking`
   * for file-backed DBs, or the SQLite actor for `:memory:`), returning `{ columnNames, rows }`
   * with raw SQLite scalars.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').RawQueryResult>}
   */
  queryRaw(sql, params = null) {
    return this._native.queryRaw(sql, normalizeParams(params));
  }

  /**
   * Subscribes to a reactive SQL query. `onRows` fires immediately with initial
   * results and again whenever a watched table changes with a different result set.
   * Returns an async `unsubscribe()` function.
   *
   * @param {string} sql
   * @param {Array<string | number | boolean | null> | null | undefined} params
   * @param {(rows: Array<Record<string, unknown>>) => void} onRows
   * @param {string[]} [watchedTables]
   * @returns {Promise<() => Promise<boolean>>}
   */
  async subscribeQuery(sql, params, onRows, watchedTables) {
    let resolvedParams = params;
    let resolvedOnRows = onRows;
    let resolvedWatched = watchedTables;

    if (typeof params === 'function') {
      resolvedWatched = onRows;
      resolvedOnRows = params;
      resolvedParams = undefined;
    }

    if (typeof resolvedOnRows !== 'function') {
      throw new TypeError('subscribeQuery requires an onRows callback function');
    }

    const subId = await this._native.subscribeQuery(
      sql,
      normalizeParams(resolvedParams),
      resolvedWatched ?? null,
      resolvedOnRows,
    );

    let unsubscribed = false;
    return async () => {
      if (unsubscribed) {
        return false;
      }
      unsubscribed = true;
      return this._native.unsubscribeQuery(subId);
    };
  }

  /**
   * Subscribes to table-level change notifications. Invokes `callback(tables)` whenever any
   * matching local SQLite table changes (from snapshots, server deltas, optimistic mutations,
   * revocations, or `executeLocal` / `executeLocalBatch`).
   * Returns a synchronous idempotent `unsubscribe()` function.
   *
   * @param {string[] | null | undefined | ((tables: string[]) => void)} tables
   * @param {(tables: string[]) => void} [callback]
   * @returns {Promise<() => void>}
   */
  async subscribeTables(tables, callback) {
    let resolvedTables = tables;
    let resolvedCallback = callback;

    if (typeof tables === 'function') {
      resolvedCallback = tables;
      resolvedTables = null;
    }

    if (typeof resolvedCallback !== 'function') {
      throw new TypeError('subscribeTables requires a callback function');
    }

    let unsubscribed = false;
    const guardedCallback = (changedTables) => {
      if (!unsubscribed) {
        resolvedCallback(changedTables);
      }
    };

    const subId = await this._native.subscribeTables(
      resolvedTables ?? null,
      guardedCallback,
    );

    return () => {
      if (unsubscribed) {
        return;
      }
      unsubscribed = true;
      this._native.unsubscribeTables(subId);
    };
  }

  /**
   * Subscribes to push-based sync status changes without polling.
   * Returns a synchronous idempotent `unsubscribe()` function.
   *
   * @param {(status: import('./index.d.ts').SyncStatus) => void} callback
   * @returns {() => void}
   */
  subscribeStatus(callback) {
    if (typeof callback !== 'function') {
      throw new TypeError('subscribeStatus requires a callback function');
    }

    let unsubscribed = false;
    const subId = this._native.subscribeStatus((status) => {
      if (!unsubscribed) {
        callback(status);
      }
    });

    return () => {
      if (unsubscribed) {
        return;
      }
      unsubscribed = true;
      this._native.unsubscribeStatus(subId);
    };
  }

  /**
   * Joins a multiplexed binary channel on the existing WarpSync WebSocket.
   *
   * @param {string} channel
   * @param {Record<string, unknown> | null | undefined} meta
   * @param {(event: import('./index.d.ts').ChannelEvent) => void} callback
   * @returns {import('./index.d.ts').NativeChannelHandle}
   */
  joinChannel(channel, meta, callback) {
    if (typeof meta === 'function' && callback === undefined) {
      return this._native.joinChannel(channel, null, meta);
    }
    if (typeof callback !== 'function') {
      throw new TypeError('joinChannel requires a callback function');
    }
    return this._native.joinChannel(channel, meta ?? null, callback);
  }

  /**
   * Sends a binary payload on a currently joined channel by name.
   *
   * @param {string} channel
   * @param {number} kind
   * @param {Buffer | Uint8Array} payload
   */
  sendChannelBinary(channel, kind, payload) {
    const buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    this._native.sendChannelBinary(channel, kind, buf);
  }

  /**
   * Reads the cached binary state and generation for `channel` from local SQLite, touching
   * `used_at` for LRU retention when found.
   *
   * @param {string} channel
   * @returns {Promise<import('./index.d.ts').ChannelCacheEntry | null>}
   */
  readChannelCache(channel) {
    return this._native.readChannelCache(channel);
  }

  /**
   * Writes (upserts) a channel's cached generation and binary state into local SQLite,
   * enforcing the configured byte budget via LRU eviction.
   *
   * @param {string} channel
   * @param {string} generation
   * @param {Buffer | Uint8Array} state
   * @returns {Promise<void>}
   */
  writeChannelCache(channel, generation, state) {
    const buf = Buffer.isBuffer(state)
      ? state
      : state instanceof Uint8Array
        ? Buffer.from(state.buffer, state.byteOffset, state.byteLength)
        : Buffer.from(state);
    return this._native.writeChannelCache(channel, generation, buf);
  }

  /**
   * Removes the cached entry for `channel` from local SQLite, if present.
   *
   * @param {string} channel
   * @returns {Promise<void>}
   */
  removeChannelCache(channel) {
    return this._native.removeChannelCache(channel);
  }

  /**
   * Removes all entries from the SQLite channel disk cache.
   *
   * @returns {Promise<void>}
   */
  clearChannelCache() {
    return this._native.clearChannelCache();
  }

  /**
   * Requests background Yjs channel sync for `channels`, optionally tagging ownership under
   * `slice` so `SliceRevoked` or `evictSlice` atomically reclaims slice-exclusive cached channels.
   *
   * @param {string[]} channels
   * @param {string} [slice]
   * @returns {Promise<void>}
   */
  syncChannels(channels, slice) {
    return this._native.syncChannels(channels, slice ?? null);
  }

  /**
   * Executes a parameterized SQL statement against co-located local (non-synced) tables
   * with authorizer protection against writes to synced or `_sync_*` tables.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocal(sql, params = null) {
    return this._native.executeLocal(sql, normalizeParams(params));
  }

  /**
   * Executes a SQL batch against co-located local (non-synced) tables with authorizer
   * protection against writes to synced or `_sync_*` tables.
   * @param {string} sql
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocalBatch(sql) {
    return this._native.executeLocalBatch(sql);
  }

  /**
   * Executes a parameterized local SQL statement once per row in `paramRows` atomically with
   * authorizer protection against writes to synced or `_sync_*` tables.
   * @param {string} sql
   * @param {unknown[][]} paramRows
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocalMany(sql, paramRows) {
    return this._native.executeLocalMany(sql, normalizeParamRows(paramRows));
  }

  /**
   * Executes a SQL statement without synced-table write denial (explicit test/migration escape
   * hatch), still notifying reactive queries and table listeners.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeUnchecked(sql, params = null) {
    return this._native.executeUnchecked(sql, normalizeParams(params));
  }

  /**
   * Executes a parameterized SQL statement once per row in `paramRows` without synced-table
   * write denial (explicit test/migration escape hatch), still notifying reactive queries and
   * table listeners.
   * @param {string} sql
   * @param {unknown[][]} paramRows
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeUncheckedMany(sql, paramRows) {
    return this._native.executeUncheckedMany(sql, normalizeParamRows(paramRows));
  }

  /**
   * Begins an interactive `BEGIN IMMEDIATE` write transaction on the dedicated SQLite actor.
   * Dropping the returned handle without calling `commit()` automatically rolls back.
   * @returns {Promise<WriteTransactionHandle>}
   */
  async beginWriteTx() {
    const nativeTx = await this._native.beginWriteTx();
    return new WriteTransactionHandle(nativeTx);
  }

  /**
   * Begins an interactive `BEGIN DEFERRED` read transaction providing a consistent snapshot
   * across multiple queries (running on the WAL read pool for file-backed databases).
   * @returns {Promise<ReadTransactionHandle>}
   */
  async beginReadTx() {
    const nativeTx = await this._native.beginReadTx();
    return new ReadTransactionHandle(nativeTx);
  }

  /**
   * Applies `ops` to local SQLite at once, so queries show the edit, and queues the mutation
   * for the `onSend` handler. `payload` is whatever that handler needs to make the real write.
   * Resolves to the mutation's request ID (a new UUID unless `requestId` is given).
   * @param {import('./index.d.ts').MutateOptions} options
   * @returns {Promise<string>}
   */
  async mutate(options) {
    const { slice, ops, payload, requestId = randomUUID() } = options;
    await this._native.mutate(requestId, slice, ops, payload ?? null);
    return requestId;
  }

  /**
   * Same as `mutate` with no payload and a request ID chosen by the caller.
   * @param {string} requestId
   * @param {string} slice
   * @param {Array<import('./index.d.ts').RowOp>} ops
   * @returns {Promise<void>}
   */
  mutateOptimistic(requestId, slice, ops) {
    return this._native.mutateOptimistic(requestId, slice, ops);
  }

  /**
   * Registers the function that sends queued mutations to your server.
   *
   * It is called with one mutation at a time, oldest first, and only while the mutation's
   * slice is connected and caught up. Return nothing (or `'accepted'`) when the server took
   * the write, `'rejected'` to roll the local edit back, or `'retry'` to try again later.
   * A thrown error also means retry. Retries back off from half a second to thirty seconds.
   *
   * Only one handler can be registered at a time. Returns a function that removes it.
   * @param {import('./index.d.ts').SendHandler} handler
   * @param {import('./index.d.ts').OnSendOptions} [options]
   * @returns {() => void}
   */
  onSend(handler, options = {}) {
    if (typeof handler !== 'function') {
      throw new TypeError('onSend handler must be a function');
    }
    if (this._sendLoop) {
      throw new Error('onSend handler is already registered; remove it first');
    }
    const native = this._native;
    const onError =
      options.onError ??
      ((err) => console.error('[warpsync] onSend handler failed; will retry', err));
    const loop = { active: true };
    this._sendLoop = loop;

    (async () => {
      while (loop.active) {
        let mutation;
        try {
          mutation = await native.nextMutation();
        } catch {
          break; // The client is closed.
        }
        if (!mutation || !loop.active) {
          continue;
        }
        let outcome = 'retry';
        try {
          const result = await handler(mutation);
          outcome = result === 'rejected' || result === 'retry' ? result : 'accepted';
        } catch (err) {
          try {
            onError(err, mutation);
          } catch {
            // A failing error handler must not stop the queue.
          }
        }
        try {
          await native.completeMutation(mutation.request_id, outcome);
        } catch {
          break;
        }
      }
      if (this._sendLoop === loop) {
        this._sendLoop = null;
      }
    })();

    return () => {
      if (!loop.active) {
        return;
      }
      loop.active = false;
      if (this._sendLoop === loop) {
        this._sendLoop = null;
      }
      native.stopSending();
    };
  }

  /**
   * Every mutation that has not settled yet, oldest first.
   * @returns {Promise<Array<import('./index.d.ts').PendingMutation>>}
   */
  pendingMutations() {
    return this._native.pendingMutations();
  }

  /**
   * Permanently rolls back a rejected optimistic mutation and refreshes reactive queries.
   * @param {string} requestId
   * @returns {Promise<void>}
   */
  rejectMutation(requestId) {
    return this._native.rejectMutation(requestId);
  }

  /**
   * Dynamically updates desired slices on the live WebSocket session without reconnecting.
   * @param {string[]} slices
   * @returns {Promise<void>}
   */
  setSlices(slices) {
    return this._native.setSlices(slices);
  }

  /**
   * Applies an updated declarative SQLite schema and returns the diff report.
   * @param {import('./index.d.ts').SchemaDef} schema
   * @returns {Promise<import('./index.d.ts').SchemaDiffReport>}
   */
  applySchema(schema) {
    return this._native.applySchema(schema);
  }

  /**
   * Returns a snapshot of the current connection and sync status.
   * @returns {import('./index.d.ts').SyncStatus}
   */
  status() {
    return this._native.status();
  }

  /**
   * Returns the number of currently pending optimistic mutations in SQLite.
   * @returns {Promise<number>}
   */
  pendingCount() {
    return this._native.pendingCount();
  }

  /**
   * Returns the active slices currently recorded in local SQLite.
   * @returns {Promise<string[]>}
   */
  activeSlices() {
    return this._native.activeSlices();
  }

  /**
   * Returns the stored cursor for `slice`, or `null` if not yet synced.
   * @param {string} slice
   * @returns {Promise<number | null>}
   */
  cursor(slice) {
    return this._native.cursor(slice);
  }

  /**
   * Unsubscribes all active reactive queries and gracefully shuts down the client.
   * @returns {Promise<void>}
   */
  shutdown() {
    this._hasDirectReader = false;
    if (this._sendLoop) {
      this._sendLoop.active = false;
      this._sendLoop = null;
    }
    return this._native.shutdown();
  }
}

module.exports = {
  WarpSyncClient,
  NativeWarpSyncClient,
  NativeWriteTx,
  NativeReadTx,
  WriteTransactionHandle,
  ReadTransactionHandle,
  SliceSubscriptionHandle,
  upsert,
  patch,
  del,
};

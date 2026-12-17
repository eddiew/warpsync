'use strict';

const { NativeWarpSyncClient, SliceSubscriptionHandle } = require('./loader.cjs');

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
   * Opens local typed SQLite and connects to the WarpSync server.
   * @param {import('./index.d.ts').ConnectOptions} options
   * @returns {Promise<WarpSyncClient>}
   */
  static async connect(options) {
    const nativeClient = await NativeWarpSyncClient.connect(options);
    return new WarpSyncClient(nativeClient);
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
   * Executes a synchronous, zero-thread-hop typed SQL query directly against
   * the local WAL SQLite file. Requires a file-backed `dbPath` and open client.
   * @param {string} sql
   * @param {Array<string | number | boolean | null>} [params]
   * @returns {Array<Record<string, unknown>>}
   */
  querySync(sql, params = null) {
    return this._native.querySync(sql, params);
  }

  /**
   * Executes a typed parameterized SQL query against local SQLite.
   * Uses the direct WAL reader when available (zero thread hops), falling back
   * to the async SQLite actor for `:memory:` databases.
   * @param {string} sql
   * @param {Array<string | number | boolean | null>} [params]
   * @returns {Promise<Array<Record<string, unknown>>>}
   */
  async query(sql, params = null) {
    if (this._hasDirectReader) {
      return this._native.querySync(sql, params);
    }
    return this._native.query(sql, params);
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
      resolvedParams ?? null,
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
   * Executes a parameterized SQL statement against co-located local (non-synced) tables
   * with authorizer protection against writes to synced or `_sync_*` tables.
   * @param {string} sql
   * @param {unknown[]} [params]
   * @returns {Promise<import('./index.d.ts').LocalWriteResult>}
   */
  executeLocal(sql, params = null) {
    return this._native.executeLocal(sql, params);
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
   * Enqueues an optimistic mutation locally in SQLite and updates reactive queries immediately.
   * @param {string} requestId
   * @param {string} slice
   * @param {Array<import('./index.d.ts').RowOp>} ops
   * @returns {Promise<void>}
   */
  mutateOptimistic(requestId, slice, ops) {
    return this._native.mutateOptimistic(requestId, slice, ops);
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
    return this._native.shutdown();
  }
}

module.exports = {
  WarpSyncClient,
  NativeWarpSyncClient,
  SliceSubscriptionHandle,
  upsert,
  patch,
  del,
};

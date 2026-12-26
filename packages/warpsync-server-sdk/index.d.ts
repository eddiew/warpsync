export type RowMap = Record<string, unknown>;

export type RowOp =
  | {
      op: 'upsert';
      table: string;
      id: string;
      row: RowMap;
    }
  | {
      op: 'patch';
      table: string;
      id: string;
      fields: RowMap;
    }
  | {
      op: 'delete';
      table: string;
      id: string;
    };

export type QueryResultLike =
  | { rows: ReadonlyArray<Record<string, unknown>> }
  | ReadonlyArray<Record<string, unknown>>
  | Record<string, unknown>
  | null
  | undefined;

export type QueryFn = (
  sql: string,
  params?: ReadonlyArray<unknown>,
) => Promise<QueryResultLike> | QueryResultLike;

export interface QueryClientLike {
  query(sql: string, params?: any[]): PromiseLike<unknown> | unknown;
}

export interface PostgresJsClientLike {
  unsafe(sql: string, params?: any[]): PromiseLike<unknown> | unknown;
}

export interface DrizzleTxLike {
  readonly _: {
    readonly session: unknown;
  };
  execute(query: any): PromiseLike<unknown>;
}

export type Queryable = QueryFn | QueryClientLike | PostgresJsClientLike | DrizzleTxLike;

export interface WriteSyncOutboxOptions {
  slice: string;
  ops: ReadonlyArray<RowOp>;
  requestId?: string | null;
}

export interface RevokeSliceOptions {
  slice: string;
  clientId?: string | null;
  subject?: string | null;
}

export interface SignSliceJwtOptions {
  secret: string | Uint8Array;
  subject: string;
  slices: ReadonlyArray<string>;
  ttlSecs?: number;
  nowSecs?: number;
}

export interface InternalOkResponse {
  ok: boolean;
}

/**
 * Exact Postgres DDL for `sync_outbox`, `sync_outbox_meta`, `sync_settled_requests`, and
 * `sync_trigger_meta`.
 */
export declare const WARPSYNC_MIGRATION_SQL: string;

export declare const INSERT_OUTBOX_SQL: string;

export declare const INSERT_SETTLED_REQUEST_SQL: string;

export declare const SET_REQUEST_ID_SQL: string;

export declare const SUPPRESS_OUTBOX_SQL: string;

export declare function upsert(table: string, id: string, row: RowMap): RowOp;

export declare function patch(table: string, id: string, fields: RowMap): RowOp;

export declare function del(table: string, id: string): RowOp;

/**
 * Writes `ops` for `slice` into `sync_outbox` (and `sync_settled_requests` when `requestId` is
 * provided) inside the caller's active Postgres transaction, returning the transaction's `xid`.
 */
export declare function writeSyncOutbox(
  query: Queryable,
  options: WriteSyncOutboxOptions,
): Promise<bigint>;

/**
 * Buffers per-slice `RowOp`s during a Postgres transaction and flushes them atomically under one
 * Postgres `xid`.
 */
export declare class TxOutboxCollector {
  constructor(requestId?: string | null);
  setRequestId(requestId: string | null | undefined): this;
  push(slice: string, op: RowOp): this;
  extend(slice: string, ops: Iterable<RowOp>): this;
  isEmpty(): boolean;
  sliceCount(): number;
  opCount(): number;
  clear(): void;
  flush(query: Queryable): Promise<bigint | null>;
}

/**
 * Sets transaction-local `warpsync.request_id` (`SELECT set_config('warpsync.request_id', $1, true)`)
 * inside the caller's active Postgres transaction so WarpSync capture triggers attribute outbox
 * changes and `sync_settled_requests` rows to `requestId`.
 *
 * Uses `is_local = true` (`SET LOCAL`), so the setting automatically resets on `COMMIT` or
 * `ROLLBACK` and is safe with PgBouncer / PlanetScale transaction pooling.
 *
 * Passing `null`, `undefined`, or `''` clears `warpsync.request_id` for the current transaction.
 */
export declare function setRequestId(
  tx: Queryable,
  requestId: string | null | undefined,
): Promise<void>;

/**
 * Sets transaction-local `warpsync.request_id` (when `requestId` is a non-empty string) and runs
 * `fn(tx)` inside the caller's active `pg`, `postgres.js`, or Drizzle transaction.
 */
export declare function withRequestId<T extends Queryable, R>(
  tx: T,
  requestId: string | null | undefined,
  fn: (tx: T) => Promise<R> | R,
): Promise<R>;

/**
 * Sets transaction-local `warpsync.suppress_outbox = '1'`
 * (`SELECT set_config('warpsync.suppress_outbox', '1', true)`) inside the caller's active Postgres
 * transaction so WarpSync capture triggers skip writing outbox rows during bulk maintenance or
 * backfills.
 *
 * Uses `is_local = true` (`SET LOCAL`), so the setting automatically resets on `COMMIT` or
 * `ROLLBACK` and is safe with PgBouncer / PlanetScale transaction pooling.
 */
export declare function suppressOutbox(tx: Queryable): Promise<void>;

/**
 * Notifies a running `warpsync-server` (`POST /internal/wakeup`) to immediately tail new outbox rows.
 */
export declare function notifyWakeup(
  serverUrl: string,
  internalSecret?: string | null,
): Promise<InternalOkResponse>;

/**
 * Immediately revokes a slice on a running `warpsync-server` (`POST /internal/revoke`), for a
 * single `clientId`, a single authenticated `subject` (invalidating only that `(slice, subject)`
 * auth cache entry and leaving other users untouched), or for all connected clients when neither
 * is set.
 */
export declare function revokeSlice(
  serverUrl: string,
  options: RevokeSliceOptions,
  internalSecret?: string | null,
): Promise<InternalOkResponse>;

/**
 * Revokes all active sessions for an authenticated `subject` (`POST /internal/revoke` with
 * `{ subject }`): invalidates the subject's auth cache entries, detaches all channels/Yjs rooms,
 * revokes subscribed slices, sends `session_revoked`, and closes every live socket for that user.
 */
export declare function revokeSubject(
  serverUrl: string,
  subject: string,
  internalSecret?: string | null,
): Promise<InternalOkResponse>;

/**
 * Disconnects a single live connection (`POST /internal/revoke` with `{ client_id }`), detaching
 * its channels/Yjs rooms, revoking subscribed slices, sending `session_revoked`, and closing its
 * socket.
 */
export declare function disconnectClient(
  serverUrl: string,
  clientId: string,
  internalSecret?: string | null,
): Promise<InternalOkResponse>;

/**
 * Signs a stateless capability HS256 JWT (`{ sub, slices, exp }`) compatible with
 * `warpsync-server`'s `Hs256JwtAuth` using Node's built-in `node:crypto` (zero dependencies).
 */
export declare function signSliceJwt(options: SignSliceJwtOptions): string;

/**
 * Signs an identity-only HS256 JWT (`{ sub, exp }`, without a `slices` array) compatible with
 * `warpsync-server`'s `Hs256JwtAuth` and DB-backed `slice_auth_sql` authorization.
 *
 * This is the recommended default: `warpsync-server` checks `slice_auth_sql` on `subscribe`
 * (cached with a bounded TTL and invalidated immediately on `/internal/revoke`).
 */
export declare function signIdentityJwt(
  secret: string | Uint8Array,
  subject: string,
  ttlSeconds?: number,
): string;

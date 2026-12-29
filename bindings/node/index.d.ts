export type ColumnType = 'Text' | 'Integer' | 'Real' | 'Boolean' | 'Json' | 'Blob';

export interface ColumnDef {
  name: string;
  sourceName?: string | null;
  source_name?: string | null;
  col_type: ColumnType;
  nullable: boolean;
  default_sql?: string | null;
}

export interface IndexDef {
  name: string;
  columns: string[];
  unique: boolean;
}

export interface TableDef {
  name: string;
  columns: ColumnDef[];
  indexes?: IndexDef[];
}

export interface SchemaDef {
  tables: TableDef[];
}

export interface SchemaDiffReport {
  created_tables: string[];
  rebuilt_tables: string[];
  dropped_tables: string[];
  added_columns: [string, string][];
  created_indexes: string[];
  dropped_indexes: string[];
  resync_triggered: boolean;
}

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

export type ConnectionState =
  | 'Disconnected'
  | 'Connecting'
  | 'Connected'
  | 'Synced'
  | 'Reconnecting'
  | 'Error';

export interface SyncStatus {
  state: ConnectionState;
  connected: boolean;
  active_slices: string[];
  synced_slices: string[];
  pending_mutations: number;
  reconnect_attempts: number;
  last_error: string | null;
}

/** A local edit that has not settled yet. */
export interface PendingMutation<P = unknown> {
  request_id: string;
  slice: string;
  ops: RowOp[];
  /** What `mutate` was given, or `null`. */
  payload: P | null;
  created_at_ms: number;
  /** `true` once the server took the write. The edit stays until the change syncs back. */
  acked: boolean;
  /**
   * What the user saw when they made the edit: for each op, the old values of the fields it
   * changes (`null` if the row did not exist; the whole row for a delete). `null` if the
   * mutation was made before its slice had synced.
   */
  before: Array<RowMap | null> | null;
}

/** A mutation handed to the `onSend` handler. */
export interface OutgoingMutation<P = unknown> extends PendingMutation<P> {
  /**
   * The server's values for the same fields as `before`, as of now. Where they differ from
   * `before`, someone else changed the row since the user made the edit. `null` when an
   * earlier pending mutation touches the same row, so the server's copy is not yet known.
   */
  current: Array<RowMap | null> | null;
}

export type SendResult = 'accepted' | 'rejected' | 'retry';

export type SendHandler<P = unknown> = (
  mutation: OutgoingMutation<P>,
) => SendResult | void | Promise<SendResult | void>;

export interface OnSendOptions {
  /** Called when the handler throws. The mutation is retried. Defaults to `console.error`. */
  onError?: (error: unknown, mutation: OutgoingMutation) => void;
}

export interface MutateOptions {
  slice: string;
  ops: RowOp[];
  /** Whatever the `onSend` handler needs to make the real write. Must be JSON. */
  payload?: unknown;
  /** Defaults to a new UUID. Tag the server's transaction with it so the edit can settle. */
  requestId?: string;
}

export type SqlParam = string | number | boolean | null | undefined;

export interface ConnectOptions {
  wsUrl: string;
  clientId: string;
  dbPath?: string | null;
  token: string;
  slices: string[];
  schema: SchemaDef;
  sliceTables?: Record<string, string[]> | null;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  refreshBeforeExpiryMs?: number;
  pingIntervalMs?: number;
  pongTimeoutMs?: number;
  connectTimeoutMs?: number;
  channelCacheMaxBytes?: number;
  maxSyncedChannelBytes?: number;
}

export interface LocalOpenOptions {
  dbPath?: string | null;
  schema: SchemaDef;
  sliceTables?: Record<string, string[]> | null;
  readPoolSize?: number;
  channelCacheMaxBytes?: number;
}

export interface SyncSessionOptions {
  wsUrl: string;
  clientId: string;
  token: string;
  slices: string[];
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  refreshBeforeExpiryMs?: number;
  pingIntervalMs?: number;
  pongTimeoutMs?: number;
  connectTimeoutMs?: number;
  maxSyncedChannelBytes?: number;
}

export interface RawQueryResult {
  columnNames: string[];
  rows: unknown[][];
}

export type RawQueryResultJs = RawQueryResult;

export interface SliceSubscribeOptions {
  priority?: number;
  ttlMs?: number;
}

export declare class SliceSubscriptionHandle {
  readonly slice: string;
  unsubscribe(): Promise<void>;
  unsubscribeAndEvict(): Promise<void>;
}

export interface LocalWriteResult {
  rowsAffected: number;
  touchedTables: string[];
}

export interface ChannelCacheEntry {
  generation: string;
  state: Buffer;
}

export type UnsubscribeFn = () => Promise<boolean>;
export type TableUnsubscribeFn = () => void;

export declare class NativeWriteTx {
  query(sql: string, params?: unknown[] | null): Promise<RowMap[]>;
  queryRaw(sql: string, params?: unknown[] | null): Promise<RawQueryResult>;
  executeLocal(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  commit(): Promise<void>;
  rollback(): Promise<void>;
}

export declare class NativeReadTx {
  query(sql: string, params?: unknown[] | null): Promise<RowMap[]>;
  queryRaw(sql: string, params?: unknown[] | null): Promise<RawQueryResult>;
  finish(): Promise<void>;
}

export declare class WriteTransactionHandle {
  query<T extends RowMap = RowMap>(sql: string, params?: unknown[]): Promise<T[]>;
  queryRaw(sql: string, params?: unknown[]): Promise<RawQueryResult>;
  executeLocal(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  commit(): Promise<void>;
  rollback(): Promise<void>;
}

export declare class ReadTransactionHandle {
  query<T extends RowMap = RowMap>(sql: string, params?: unknown[]): Promise<T[]>;
  queryRaw(sql: string, params?: unknown[]): Promise<RawQueryResult>;
  finish(): Promise<void>;
}

export type ChannelEvent =
  | {
      type: 'joined';
      channel: string;
      channelId: number;
      meta?: Record<string, unknown>;
    }
  | {
      type: 'binary';
      channel: string;
      channelId: number;
      kind: number;
      payload: Buffer;
    }
  | {
      type: 'revoked';
      channel: string;
      channelId: number;
      reason?: string;
    }
  | {
      type: 'error';
      channel: string;
      code: string;
      message: string;
      meta?: Record<string, unknown>;
    }
  | {
      type: 'disconnected';
      channel: string;
    };

export declare class NativeChannelHandle {
  readonly channel: string;
  channelId(): number | null;
  sendBinary(kind: number, payload: Buffer): void;
  leave(): void;
}

export declare class NativeWarpSyncClient {
  static connect(options: ConnectOptions): Promise<NativeWarpSyncClient>;
  static openLocal(options: LocalOpenOptions): Promise<NativeWarpSyncClient>;
  connectSync(options: SyncSessionOptions): Promise<void>;
  disconnectSync(): Promise<void>;
  hasDirectReader(): boolean;
  updateToken(token: string, slices: string[]): Promise<void>;
  waitSynced(timeoutMs?: number | null): Promise<void>;
  waitForSlice(slice: string, timeoutMs?: number | null): Promise<void>;
  waitForRequests(requestIds: string[], timeoutMs?: number | null): Promise<void>;
  isRequestSettled(requestId: string): boolean;
  waitForPriority(maxPriority: number, timeoutMs?: number | null): Promise<void>;
  subscribeSlice(
    slice: string,
    options?: SliceSubscribeOptions | null,
  ): Promise<SliceSubscriptionHandle>;
  evictSlice(slice: string): Promise<void>;
  querySync(sql: string, params?: SqlParam[] | null): RowMap[];
  query(sql: string, params?: SqlParam[] | null): Promise<RowMap[]>;
  queryAsync(sql: string, params?: unknown[] | null): Promise<RowMap[]>;
  queryRaw(sql: string, params?: unknown[] | null): Promise<RawQueryResult>;
  subscribeQuery(
    sql: string,
    params: SqlParam[] | null | undefined,
    watchedTables: string[] | null | undefined,
    callback: (rows: RowMap[]) => void,
  ): Promise<number>;
  unsubscribeQuery(subscriptionId: number): Promise<boolean>;
  subscribeTables(
    tables: string[] | null | undefined,
    callback: (tables: string[]) => void,
  ): Promise<number>;
  unsubscribeTables(subscriptionId: number): boolean;
  subscribeStatus(callback: (status: SyncStatus) => void): number;
  unsubscribeStatus(subscriptionId: number): boolean;
  joinChannel(
    channel: string,
    meta: Record<string, unknown> | null | undefined,
    callback: (event: ChannelEvent) => void,
  ): NativeChannelHandle;
  sendChannelBinary(channel: string, kind: number, payload: Buffer): void;
  readChannelCache(channel: string): Promise<ChannelCacheEntry | null>;
  writeChannelCache(channel: string, generation: string, state: Buffer): Promise<void>;
  removeChannelCache(channel: string): Promise<void>;
  clearChannelCache(): Promise<void>;
  syncChannels(channels: string[], slice?: string | null): Promise<void>;
  executeLocal(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  beginWriteTx(): Promise<NativeWriteTx>;
  beginReadTx(): Promise<NativeReadTx>;
  mutateOptimistic(requestId: string, slice: string, ops: RowOp[]): Promise<void>;
  mutate(requestId: string, slice: string, ops: RowOp[], payload?: unknown): Promise<void>;
  pendingMutations(): Promise<PendingMutation[]>;
  nextMutation(): Promise<OutgoingMutation | null>;
  completeMutation(requestId: string, outcome: SendResult): Promise<void>;
  stopSending(): void;
  rejectMutation(requestId: string): Promise<void>;
  setSlices(slices: string[]): Promise<void>;
  applySchema(schema: SchemaDef): Promise<SchemaDiffReport>;
  status(): SyncStatus;
  pendingCount(): Promise<number>;
  activeSlices(): Promise<string[]>;
  cursor(slice: string): Promise<number | null>;
  shutdown(): Promise<void>;
}

export declare class WarpSyncClient {
  static connect(options: ConnectOptions): Promise<WarpSyncClient>;
  static openLocal(options: LocalOpenOptions): Promise<WarpSyncClient>;
  connectSync(options: SyncSessionOptions): Promise<void>;
  disconnectSync(): Promise<void>;
  updateToken(token: string, slices: string[]): Promise<void>;
  waitSynced(timeoutMs?: number): Promise<void>;
  waitForSlice(slice: string, timeoutMs?: number): Promise<void>;
  waitForRequests(requestIds: string[], timeoutMs?: number): Promise<void>;
  isRequestSettled(requestId: string): boolean;
  waitForPriority(maxPriority: number, timeoutMs?: number): Promise<void>;
  subscribeSlice(
    slice: string,
    options?: SliceSubscribeOptions,
  ): Promise<SliceSubscriptionHandle>;
  evictSlice(slice: string): Promise<void>;
  querySync<T = Record<string, unknown>>(sql: string, params?: SqlParam[]): T[];
  query<T extends RowMap = RowMap>(sql: string, params?: SqlParam[]): Promise<T[]>;
  queryAsync<T extends RowMap = RowMap>(sql: string, params?: unknown[]): Promise<T[]>;
  queryRaw(sql: string, params?: unknown[]): Promise<RawQueryResult>;
  subscribeQuery<T extends RowMap = RowMap>(
    sql: string,
    params: SqlParam[] | null | undefined,
    onRows: (rows: T[]) => void,
    watchedTables?: string[],
  ): Promise<UnsubscribeFn>;
  subscribeQuery<T extends RowMap = RowMap>(
    sql: string,
    onRows: (rows: T[]) => void,
    watchedTables?: string[],
  ): Promise<UnsubscribeFn>;
  subscribeTables(
    tables: string[] | null | undefined,
    callback: (tables: string[]) => void,
  ): Promise<TableUnsubscribeFn>;
  subscribeTables(callback: (tables: string[]) => void): Promise<TableUnsubscribeFn>;
  subscribeStatus(callback: (status: SyncStatus) => void): () => void;
  joinChannel(
    channel: string,
    meta: Record<string, unknown> | null | undefined,
    callback: (event: ChannelEvent) => void,
  ): NativeChannelHandle;
  joinChannel(
    channel: string,
    callback: (event: ChannelEvent) => void,
  ): NativeChannelHandle;
  sendChannelBinary(channel: string, kind: number, payload: Buffer | Uint8Array): void;
  readChannelCache(channel: string): Promise<ChannelCacheEntry | null>;
  writeChannelCache(
    channel: string,
    generation: string,
    state: Buffer | Uint8Array,
  ): Promise<void>;
  removeChannelCache(channel: string): Promise<void>;
  clearChannelCache(): Promise<void>;
  syncChannels(channels: string[], slice?: string | null): Promise<void>;
  executeLocal(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  beginWriteTx(): Promise<WriteTransactionHandle>;
  beginReadTx(): Promise<ReadTransactionHandle>;
  /**
   * Applies `ops` locally at once and queues the mutation for the `onSend` handler.
   * Resolves to its request ID.
   */
  mutate(options: MutateOptions): Promise<string>;
  /** Same as `mutate` with no payload and a request ID chosen by the caller. */
  mutateOptimistic(requestId: string, slice: string, ops: RowOp[]): Promise<void>;
  /**
   * Registers the function that sends queued mutations to your server. It gets one mutation
   * at a time, oldest first, and only while the mutation's slice is connected and caught up.
   * Return nothing or `'accepted'` when the server took the write, `'rejected'` to roll the
   * edit back, `'retry'` (or throw) to try again later. Returns a function that removes it.
   */
  onSend<P = unknown>(handler: SendHandler<P>, options?: OnSendOptions): () => void;
  /** Every mutation that has not settled yet, oldest first. */
  pendingMutations(): Promise<PendingMutation[]>;
  rejectMutation(requestId: string): Promise<void>;
  setSlices(slices: string[]): Promise<void>;
  applySchema(schema: SchemaDef): Promise<SchemaDiffReport>;
  status(): SyncStatus;
  pendingCount(): Promise<number>;
  activeSlices(): Promise<string[]>;
  cursor(slice: string): Promise<number | null>;
  shutdown(): Promise<void>;
}

export declare function upsert(table: string, id: string, row: RowMap): RowOp;
export declare function patch(table: string, id: string, fields: RowMap): RowOp;
export declare function del(table: string, id: string): RowOp;

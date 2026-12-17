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
}

export interface LocalOpenOptions {
  dbPath?: string | null;
  schema: SchemaDef;
  sliceTables?: Record<string, string[]> | null;
  readPoolSize?: number;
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
  executeLocal(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[] | null): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  beginWriteTx(): Promise<NativeWriteTx>;
  beginReadTx(): Promise<NativeReadTx>;
  mutateOptimistic(requestId: string, slice: string, ops: RowOp[]): Promise<void>;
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
  executeLocal(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeLocalBatch(sql: string): Promise<LocalWriteResult>;
  executeLocalMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  executeUnchecked(sql: string, params?: unknown[]): Promise<LocalWriteResult>;
  executeUncheckedMany(sql: string, paramRows: unknown[][]): Promise<LocalWriteResult>;
  beginWriteTx(): Promise<WriteTransactionHandle>;
  beginReadTx(): Promise<ReadTransactionHandle>;
  mutateOptimistic(requestId: string, slice: string, ops: RowOp[]): Promise<void>;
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

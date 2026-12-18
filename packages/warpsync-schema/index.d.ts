export type ColumnType = 'Text' | 'Integer' | 'Real' | 'Boolean' | 'Json' | 'Blob';

export interface ColumnDef {
  name: string;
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
  indexes: IndexDef[];
}

export interface SchemaDef {
  tables: TableDef[];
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

/**
 * Immutable column descriptor produced by `col.*()`.
 *
 * - `TRead` is the JavaScript type returned by SQLite `querySync` / `query` / `subscribeQuery`.
 * - `TWrite` is the JavaScript type accepted by optimistic `upsert` / `patch` (e.g. `boolean | 0 | 1`
 *   for SQLite `Boolean` columns, or typed objects for `Json` columns).
 * - `TNullable` tracks `.nullable()` vs `.notNull()`.
 * - `THasDefault` tracks `.default(sql)` so defaulted columns are optional on `upsert`.
 */
export interface ColumnBuilder<
  TRead,
  TWrite = TRead,
  TNullable extends boolean = false,
  THasDefault extends boolean = false,
> {
  readonly __warpsyncColumn: true;
  readonly colType: ColumnType;
  readonly isNullable: TNullable;
  readonly defaultSql: string | null;
  readonly sourceName: string | null;
  readonly columnExpr: string | null;
  /** Marks the column nullable in SQLite (`T | null`). */
  nullable(): ColumnBuilder<TRead, TWrite, true, THasDefault>;
  /** Marks the column NOT NULL in SQLite. */
  notNull(): ColumnBuilder<TRead, TWrite, false, THasDefault>;
  /** Sets the SQLite `DEFAULT` SQL literal (e.g. `'0'`, `"'todo'"`). */
  default(sql: string): ColumnBuilder<TRead, TWrite, TNullable, true>;
  /** Maps a different Postgres/wire column name (`source_name`) to this local SQLite column. */
  from(pgColumn: string): ColumnBuilder<TRead, TWrite, TNullable, THasDefault>;
  /** Projects this column in Postgres using a SQL expression (`column_expressions`). */
  expr(pgSql: string): ColumnBuilder<TRead, TWrite, TNullable, THasDefault>;
  /** Narrows the TypeScript read & write type (for example string literal unions). */
  ts<TNarrow>(): ColumnBuilder<TNarrow, TNarrow, TNullable, THasDefault>;
}

export type AnyColumnBuilder = ColumnBuilder<any, any, boolean, boolean>;

export declare const col: {
  text(): ColumnBuilder<string, string, false, false>;
  integer(): ColumnBuilder<number, number, false, false>;
  real(): ColumnBuilder<number, number, false, false>;
  /** Stored as SQLite integer `0 | 1` on read; accepts `boolean | 0 | 1` on write. */
  boolean(): ColumnBuilder<number, boolean | 0 | 1, false, false>;
  /** Stored as raw JSON text on SQLite read; accepts `T | string` on write. */
  json<T = unknown>(): ColumnBuilder<string, T | string, false, false>;
  blob(): ColumnBuilder<Uint8Array, Uint8Array | string, false, false>;
};

export interface TableIndexSpec<TColKeys extends string = string> {
  name: string;
  columns: ReadonlyArray<TColKeys | 'id'>;
  unique?: boolean;
}

export interface TableSpec<TCols extends Record<string, AnyColumnBuilder>> {
  /** Physical Postgres table name. */
  table: string;
  /** Logical wire and SQLite table name (defaults to `table`). */
  targetTable?: string;
  /** Single Postgres primary-key column (defaults to `'id'`). */
  idColumn?: string;
  /** Composite Postgres primary-key columns (mutually exclusive with `idColumn`). */
  idColumns?: ReadonlyArray<string>;
  /** Local SQLite columns keyed by local column name. */
  columns: TCols;
  /** Secondary SQLite indexes. */
  indexes?: ReadonlyArray<TableIndexSpec<Extract<keyof TCols, string>>>;
}

export interface DefinedTable<TCols extends Record<string, AnyColumnBuilder> = Record<string, AnyColumnBuilder>> {
  readonly __warpsyncTable: true;
  readonly table: string;
  readonly targetTable: string;
  readonly idColumns: ReadonlyArray<string>;
  readonly columns: Readonly<TCols>;
  readonly indexes: ReadonlyArray<IndexDef>;
}

export declare function defineTable<TCols extends Record<string, AnyColumnBuilder>>(
  spec: TableSpec<TCols>,
): DefinedTable<TCols>;

export interface DrizzleColumnOverride {
  colType?: ColumnType;
  nullable?: boolean;
  defaultSql?: string | null;
  from?: string;
  expr?: string;
}

export interface FromDrizzleTableOptions<
  TKey extends string = string,
  TPick extends TKey = TKey,
  TOmit extends TKey = never,
  TExtra extends Record<string, AnyColumnBuilder> = {},
> {
  targetTable?: string;
  idColumn?: string;
  idColumns?: ReadonlyArray<string>;
  pick?: ReadonlyArray<TPick>;
  omit?: ReadonlyArray<TOmit>;
  columns?: Partial<Record<TKey, AnyColumnBuilder | DrizzleColumnOverride>>;
  extraColumns?: TExtra;
  indexes?: ReadonlyArray<TableIndexSpec<string>>;
}

/**
 * Structurally matches a Drizzle `pgTable` without requiring `drizzle-orm` at runtime.
 */
export interface DrizzleTableLike<TSelect extends Record<string, any> = Record<string, any>> {
  readonly $inferSelect?: TSelect;
  readonly _?: {
    readonly name?: string;
    readonly columns?: Record<string, unknown>;
  };
  [key: string]: unknown;
}

type DrizzleValToColBuilder<V> = null extends V
  ? NonNullable<V> extends boolean
    ? ColumnBuilder<number, boolean | 0 | 1, true, false>
    : NonNullable<V> extends Date
      ? ColumnBuilder<number, number, true, false>
      : NonNullable<V> extends string | number | Uint8Array
        ? ColumnBuilder<NonNullable<V>, NonNullable<V>, true, false>
        : ColumnBuilder<string, NonNullable<V> | string, true, false>
  : V extends boolean
    ? ColumnBuilder<number, boolean | 0 | 1, false, false>
    : V extends Date
      ? ColumnBuilder<number, number, false, false>
      : V extends string | number | Uint8Array
        ? ColumnBuilder<V, V, false, false>
        : ColumnBuilder<string, V | string, false, false>;

type DrizzleSelectedCols<
  TSelect extends Record<string, any>,
  TPick extends Extract<keyof TSelect, string>,
  TOmit extends Extract<keyof TSelect, string>,
> = {
  [K in Exclude<TPick, TOmit>]: DrizzleValToColBuilder<TSelect[K]>;
};

export declare function fromDrizzleTable<
  TSelect extends Record<string, any> = Record<string, any>,
  TPick extends Extract<keyof TSelect, string> = Extract<keyof TSelect, string>,
  TOmit extends Extract<keyof TSelect, string> = never,
  TExtra extends Record<string, AnyColumnBuilder> = {},
>(
  drizzleTable: DrizzleTableLike<TSelect>,
  options?: FromDrizzleTableOptions<Extract<keyof TSelect, string>, TPick, TOmit, TExtra>,
): DefinedTable<
  string extends keyof TSelect
    ? Record<string, AnyColumnBuilder>
    : Simplify<DrizzleSelectedCols<TSelect, TPick, TOmit> & TExtra>
>;

export interface SliceTableEntry<TTableKey extends string = string> {
  table: TTableKey;
  sliceColumn?: string;
  sliceColumns?: ReadonlyArray<string>;
  filterSql?: string;
  staticSliceValue?: string;
}

export interface SliceSpec<TTableKey extends string = string> {
  /** Defaults to `'exact'` when the slice key contains `':'`, otherwise `'prefix'`. */
  kind?: 'prefix' | 'exact';
  /** Postgres SQL authorization check bound with `$1 = sub`, `$2..$N = suffix parts`. */
  authSql?: string;
  tables: ReadonlyArray<TTableKey | SliceTableEntry<TTableKey>>;
}

export interface ServerTableConfig {
  table: string;
  target_table?: string;
  id_column?: string;
  id_columns?: string[];
  columns: string[];
  slice_column?: string;
  slice_columns?: string[];
  filter_sql?: string;
  static_slice_value?: string;
  column_expressions?: Record<string, string>;
}

export interface ChannelsServerConfig {
  enabled: boolean;
  max_frame_bytes?: number;
  ephemeral_prefixes?: string[];
  auth_aliases?: Record<string, string>;
  inbound_webhook_url?: string;
  webhook_secret?: string;
  webhook_timeout_ms?: number;
}

export interface YjsServerConfig {
  enabled: boolean;
  prefixes: string[];
  auto_migrate?: boolean;
  flush_interval_ms?: number;
  flush_batch_bytes?: number;
  compact_after_updates?: number;
  compact_after_bytes?: number;
  idle_unload_secs?: number;
  seed_webhook_url?: string;
  mirror_webhook_url?: string;
  webhook_secret?: string;
  mirror_debounce_ms?: number;
  mirror_max_wait_ms?: number;
  webhook_timeout_ms?: number;
}

export interface ServerConfigOptions {
  bindAddr?: string;
  bind_addr?: string;
  databaseUrl?: string;
  database_url?: string;
  jwtSecret?: string;
  jwt_secret?: string;
  jwtPublicKeyPem?: string;
  jwt_public_key_pem?: string;
  internalSecret?: string;
  internal_secret?: string;
  autoMigrate?: boolean;
  auto_migrate?: boolean;
  autoManageTriggers?: boolean;
  auto_manage_triggers?: boolean;
  verifyTriggers?: boolean;
  verify_triggers?: boolean;
  listenNotify?: boolean;
  listen_notify?: boolean;
  notifyOnWrite?: boolean;
  notify_on_write?: boolean;
  ringCapacity?: number;
  ring_capacity?: number;
  snapshotChunkSize?: number;
  snapshot_chunk_size?: number;
  clientQueueCapacity?: number;
  client_queue_capacity?: number;
  fallbackPollMs?: number;
  fallback_poll_ms?: number;
  tailBatchLimit?: number;
  tail_batch_limit?: number;
  outboxRetentionSecs?: number;
  outbox_retention_secs?: number;
  settledRequestRetentionSecs?: number;
  settled_request_retention_secs?: number;
  pruneIntervalSecs?: number;
  prune_interval_secs?: number;
  authCacheTtlSecs?: number;
  auth_cache_ttl_secs?: number;
  authCacheMaxEntries?: number;
  auth_cache_max_entries?: number;
  channels?: ChannelsServerConfig;
  yjs?: YjsServerConfig;
}

export interface WarpSyncServerConfig {
  bind_addr: string;
  database_url?: string;
  jwt_secret?: string;
  jwt_public_key_pem?: string;
  internal_secret?: string;
  auto_migrate: boolean;
  auto_manage_triggers: boolean;
  verify_triggers: boolean;
  listen_notify: boolean;
  notify_on_write: boolean;
  ring_capacity?: number;
  snapshot_chunk_size?: number;
  client_queue_capacity?: number;
  fallback_poll_ms?: number;
  tail_batch_limit?: number;
  outbox_retention_secs?: number;
  settled_request_retention_secs?: number;
  prune_interval_secs?: number;
  auth_cache_ttl_secs?: number;
  auth_cache_max_entries?: number;
  prefix_slices?: Record<string, ServerTableConfig[]>;
  exact_slices?: Record<string, ServerTableConfig[]>;
  slice_auth_sql?: Record<string, string>;
  channels?: ChannelsServerConfig;
  yjs?: YjsServerConfig;
}

type ColumnReadType<C> = C extends ColumnBuilder<infer R, any, infer N, any>
  ? N extends true
    ? R | null
    : R
  : never;

type ColumnWriteType<C> = C extends ColumnBuilder<any, infer W, infer N, any>
  ? N extends true
    ? W | null
    : W
  : never;

type IsOptionalWriteColumn<C> = C extends ColumnBuilder<any, any, infer N, infer D>
  ? N extends true
    ? true
    : D extends true
      ? true
      : false
  : false;

type Simplify<T> = { [K in keyof T]: T[K] } & {};

/** Inferred SQLite row type for a single `DefinedTable`. */
export type InferTableRow<T> = T extends DefinedTable<infer TCols>
  ? Simplify<
      { id: string } & {
        [K in Exclude<keyof TCols, 'id'>]: ColumnReadType<TCols[K]>;
      }
    >
  : never;

/** Inferred optimistic `upsert` payload type for a single `DefinedTable`. */
export type InferTableWriteRow<T> = T extends DefinedTable<infer TCols>
  ? Simplify<
      {
        [K in Exclude<keyof TCols, 'id'> as IsOptionalWriteColumn<TCols[K]> extends false
          ? K
          : never]: ColumnWriteType<TCols[K]>;
      } & {
        [K in Exclude<keyof TCols, 'id'> as IsOptionalWriteColumn<TCols[K]> extends true
          ? K
          : never]?: ColumnWriteType<TCols[K]>;
      }
    >
  : never;

/** Inferred optimistic `patch` payload type for a single `DefinedTable`. */
export type InferTablePatchRow<T> = T extends DefinedTable<infer TCols>
  ? Simplify<{
      [K in Exclude<keyof TCols, 'id'>]?: ColumnWriteType<TCols[K]>;
    }>
  : never;

export interface WarpSyncDefinition<
  TTables extends Record<string, DefinedTable<any>>,
  TSlices extends Record<string, SliceSpec<Extract<keyof TTables, string>>>,
> {
  tables: TTables;
  slices: TSlices;
  /** Additional `slice_auth_sql` entries (for example `"*"` or alias rules for binary/Yjs channels). */
  extraAuthSql?: Record<string, string>;
}

export interface WarpSyncSchema<
  TTables extends Record<string, DefinedTable<any>>,
  TSlices extends Record<string, SliceSpec<Extract<keyof TTables, string>>>,
> {
  readonly tables: Readonly<TTables>;
  /** Client `SchemaDef` ready for `WarpSyncClient.connect({ schema, sliceTables })`. */
  readonly schema: SchemaDef;
  /** Client `sliceTables` map automatically derived from `slices` for surgical table rebuilds. */
  readonly sliceTables: Record<Extract<keyof TSlices, string>, string[]>;
  /**
   * Returns a narrowed `WarpSyncSchema` containing only `tableKeys` and the slices that reference
   * them (useful for focused integration tests).
   */
  subset<K extends Extract<keyof TTables, string>>(
    tableKeys: ReadonlyArray<K>,
  ): WarpSyncSchema<Pick<TTables, K>, Record<Extract<keyof TSlices, string>, SliceSpec<K>>>;
  /** Builds a validated slice ID (`sliceId('workspace', wsId)` -> `'workspace:ws1'`). */
  sliceId<K extends Extract<keyof TSlices, string>>(
    name: K,
    ...parts: K extends `${string}:${string}` ? [] : [string | number, ...(string | number)[]]
  ): K extends `${string}:${string}` ? K : `${K}:${string}`;
  /** Builds a type-checked optimistic `upsert` op (local SQLite column names). */
  upsert<K extends Extract<keyof TTables, string>>(
    table: K,
    id: string,
    row: InferTableWriteRow<TTables[K]>,
  ): RowOp;
  /** Builds a type-checked optimistic `patch` op (local SQLite column names). */
  patch<K extends Extract<keyof TTables, string>>(
    table: K,
    id: string,
    fields: InferTablePatchRow<TTables[K]>,
  ): RowOp;
  /** Builds a type-checked `delete` op. */
  del<K extends Extract<keyof TTables, string>>(table: K, id: string): RowOp;
  /** Builds a type-checked server outbox `upsert` op (wire/Postgres `source_name` keys). */
  wireUpsert<K extends Extract<keyof TTables, string>>(
    table: K,
    id: string,
    row: InferTableWriteRow<TTables[K]>,
  ): RowOp;
  /** Builds a type-checked server outbox `patch` op (wire/Postgres `source_name` keys). */
  wirePatch<K extends Extract<keyof TTables, string>>(
    table: K,
    id: string,
    fields: InferTablePatchRow<TTables[K]>,
  ): RowOp;
  /** Generates a complete `warpsync.json` object for `warpsync-server`. */
  toServerConfig(options?: ServerConfigOptions): WarpSyncServerConfig;
}

export declare function defineWarpSync<
  TTables extends Record<string, DefinedTable<any>>,
  TSlices extends Record<string, SliceSpec<Extract<keyof TTables, string>>>,
>(definition: WarpSyncDefinition<TTables, TSlices>): WarpSyncSchema<TTables, TSlices>;

/** Inferred SQLite read row type for table `K` in `TSchema`. */
export type InferRow<
  TSchema extends WarpSyncSchema<any, any>,
  K extends Extract<keyof TSchema['tables'], string>,
> = InferTableRow<TSchema['tables'][K]>;

/** Map of all table keys in `TSchema` to their inferred SQLite read row types. */
export type InferRows<TSchema extends WarpSyncSchema<any, any>> = {
  [K in Extract<keyof TSchema['tables'], string>]: InferTableRow<TSchema['tables'][K]>;
};

/** Inferred optimistic `upsert` payload type for table `K` in `TSchema`. */
export type InferWriteRow<
  TSchema extends WarpSyncSchema<any, any>,
  K extends Extract<keyof TSchema['tables'], string>,
> = InferTableWriteRow<TSchema['tables'][K]>;

/** Inferred optimistic `patch` payload type for table `K` in `TSchema`. */
export type InferPatchRow<
  TSchema extends WarpSyncSchema<any, any>,
  K extends Extract<keyof TSchema['tables'], string>,
> = InferTablePatchRow<TSchema['tables'][K]>;

/** Union of all defined slice keys in `TSchema`. */
export type InferSliceName<TSchema extends WarpSyncSchema<any, any>> = Extract<
  keyof TSchema['sliceTables'],
  string
>;

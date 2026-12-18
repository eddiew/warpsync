import type { RowMap, SchemaDef, WarpSyncSchema } from './index.js';

export interface CompiledKyselyQuery<O = unknown> {
  readonly sql: string;
  readonly parameters: ReadonlyArray<unknown>;
  readonly query: unknown;
  readonly __output?: O;
}

export interface CompilableKyselyQuery<O = unknown> {
  compile(): CompiledKyselyQuery<O>;
}

/** Extracts the row output type `O` from a Kysely query builder or `CompiledQuery<O>`. */
export type KyselyOutput<Q> =
  Q extends { execute(): Promise<Array<infer O>> }
    ? O
    : Q extends CompilableKyselyQuery<infer O>
      ? O
      : Q extends CompiledKyselyQuery<infer O>
        ? O
        : RowMap;

export interface WarpSyncQueryClientLike {
  querySync<T = RowMap>(sql: string, params?: any[]): T[];
  query<T extends RowMap = RowMap>(sql: string, params?: any[]): Promise<T[]>;
  queryAsync?<T extends RowMap = RowMap>(sql: string, params?: any[]): Promise<T[]>;
  subscribeQuery<T extends RowMap = RowMap>(
    sql: string,
    params: any[] | null | undefined,
    onRows: (rows: T[]) => void,
    watchedTables?: string[],
  ): Promise<() => Promise<boolean>>;
  executeLocal?(sql: string, params?: any[]): Promise<{ rowsAffected: number; touchedTables: string[] }>;
  beginWriteTx?(): Promise<{
    query(sql: string, params?: any[]): Promise<RowMap[]>;
    executeLocal(sql: string, params?: any[]): Promise<{ rowsAffected: number; touchedTables: string[] }>;
    commit(): Promise<void>;
    rollback(): Promise<void>;
  }>;
}

export interface KyselyQueryOptions {
  /** WarpSync schema (from `defineWarpSync`) used when `decode: true`. */
  sync?: WarpSyncSchema<any, any>;
  /** Raw `SchemaDef` alternative to `sync` when `decode: true`. */
  schema?: SchemaDef;
  /**
   * When `true`, decodes selected `Boolean` columns (`0`/`1` -> `boolean`) and `Json` columns
   * (JSON text -> parsed value), preserving `null`. Default `false` (zero-copy raw SQLite rows).
   */
  decode?: boolean;
}

export interface KyselySubscribeOptions extends KyselyQueryOptions {
  /** Override automatically extracted table names for reactive invalidation. */
  watchedTables?: string[];
}

export interface KyselySqliteConstructors {
  SqliteAdapter: new () => any;
  SqliteIntrospector: new (db: any) => any;
  SqliteQueryCompiler: new () => any;
}

export interface WarpSyncDialectOptions extends KyselyQueryOptions {
  /** Pass `{ SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler }` imported from `kysely`. */
  kysely: KyselySqliteConstructors;
}

export interface TypedWarpSyncQueryClient {
  /** Runs a compiled Kysely query synchronously against WarpSync's direct WAL SQLite reader. */
  querySync<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
    qb: Q,
  ): Array<KyselyOutput<Q>>;
  /** Runs a compiled Kysely query asynchronously via `client.query(...)`. */
  query<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
    qb: Q,
  ): Promise<Array<KyselyOutput<Q>>>;
  /** Runs a compiled Kysely query on WarpSync's concurrent read pool (`client.queryAsync`). */
  queryAsync<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
    qb: Q,
  ): Promise<Array<KyselyOutput<Q>>>;
  /**
   * Subscribes to a compiled Kysely query, automatically extracting `watchedTables` from its AST
   * (covering `FROM`, `JOIN`, subqueries, `UNION`, and `WITH` CTEs).
   */
  subscribe<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
    qb: Q,
    onRows: (rows: Array<KyselyOutput<Q>>) => void,
    options?: Pick<KyselySubscribeOptions, 'watchedTables' | 'decode'>,
  ): Promise<() => Promise<boolean>>;
}

export declare function extractWatchedTables(
  compiledOrQuery: CompilableKyselyQuery<any> | CompiledKyselyQuery<any> | unknown,
): string[];

export declare function createQueryDecoder(
  schemaOrSync: WarpSyncSchema<any, any> | SchemaDef,
  compiledOrQuery: CompilableKyselyQuery<any> | CompiledKyselyQuery<any> | unknown,
): ((rows: RowMap[]) => RowMap[]) | null;

export declare function querySync<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
  client: WarpSyncQueryClientLike,
  qb: Q,
  options?: KyselyQueryOptions,
): Array<KyselyOutput<Q>>;

export declare function query<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
  client: WarpSyncQueryClientLike,
  qb: Q,
  options?: KyselyQueryOptions,
): Promise<Array<KyselyOutput<Q>>>;

export declare function queryAsync<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
  client: WarpSyncQueryClientLike,
  qb: Q,
  options?: KyselyQueryOptions,
): Promise<Array<KyselyOutput<Q>>>;

export declare function subscribe<Q extends CompilableKyselyQuery<any> | CompiledKyselyQuery<any>>(
  client: WarpSyncQueryClientLike,
  qb: Q,
  onRows: (rows: Array<KyselyOutput<Q>>) => void,
  options?: KyselySubscribeOptions,
): Promise<() => Promise<boolean>>;

export declare function createQueryClient(
  client: WarpSyncQueryClientLike,
  options?: KyselyQueryOptions,
): TypedWarpSyncQueryClient;

export declare function createWarpSyncDialect(
  client: WarpSyncQueryClientLike,
  options: WarpSyncDialectOptions,
): {
  createAdapter(): any;
  createDriver(): any;
  createIntrospector(db: any): any;
  createQueryCompiler(): any;
};

import type * as Y from 'yjs';

export declare const CHANNEL_KIND: Readonly<{
  EPHEMERAL_BROADCAST: 0x00;
  EPHEMERAL_DIRECT: 0x01;
  YJS_SYNC_STEP1: 0x10;
  YJS_SYNC_STEP2: 0x11;
  YJS_UPDATE: 0x12;
  YJS_AWARENESS: 0x13;
  YJS_STATELESS: 0x14;
}>;

export declare const CACHE_ORIGIN: unique symbol;

export interface ChannelHandleLike {
  readonly channel: string;
  channelId(): number | null;
  sendBinary(kind: number, payload: Buffer | Uint8Array): void;
  leave(): void;
}

export interface ChannelClientLike {
  joinChannel(
    channel: string,
    meta: Record<string, unknown> | null | undefined,
    callback: (event: Record<string, unknown>) => void,
  ): ChannelHandleLike;
  query?(sql: string, params?: unknown[]): Promise<Record<string, unknown>[]>;
  executeLocal?(sql: string, params?: unknown[]): Promise<unknown>;
  readChannelCache?(channel: string): Promise<{ generation: string; state: Uint8Array } | null>;
  writeChannelCache?(channel: string, generation: string, state: Buffer | Uint8Array): Promise<void>;
  removeChannelCache?(channel: string): Promise<void>;
  clearChannelCache?(): Promise<void>;
}

export interface SqliteYjsCacheOptions {
  tableName?: string;
  maxBytes?: number;
}

export declare class SqliteYjsCache {
  constructor(
    db: {
      query?(sql: string, params?: unknown[]): Promise<Record<string, unknown>[]>;
      executeLocal?(sql: string, params?: unknown[]): Promise<unknown>;
      readChannelCache?(channel: string): Promise<{ generation: string; state: Uint8Array } | null>;
      writeChannelCache?(
        channel: string,
        generation: string,
        state: Buffer | Uint8Array,
      ): Promise<void>;
      removeChannelCache?(channel: string): Promise<void>;
      clearChannelCache?(): Promise<void>;
    },
    options?: SqliteYjsCacheOptions,
  );
  ensureTable(): Promise<unknown>;
  read(docKey: string): Promise<{ generation: string; state: Uint8Array } | null>;
  write(docKey: string, generation: string, state: Uint8Array): Promise<void>;
  remove(docKey: string): Promise<void>;
  clearPrefix(prefix: string): Promise<void>;
}

export interface WarpSyncYjsProviderOptions {
  client: ChannelClientLike;
  channel: string;
  document: Y.Doc;
  yjs: typeof Y;
  awareness?: {
    on(event: string, fn: (...args: unknown[]) => void): void;
    off(event: string, fn: (...args: unknown[]) => void): void;
    getLocalState(): Record<string, unknown> | null;
    clientID: number;
  } | null;
  encodeAwarenessUpdate?: (awareness: unknown, clients: number[]) => Uint8Array;
  applyAwarenessUpdate?: (awareness: unknown, update: Uint8Array, origin: unknown) => void;
  cache?: SqliteYjsCache | null;
  cacheKey?: string;
  cacheWriteDelayMs?: number;
}

export declare class WarpSyncYjsProvider {
  readonly client: ChannelClientLike;
  readonly channel: string;
  readonly document: Y.Doc;
  synced: boolean;
  cached: boolean;
  connected: boolean;
  generation: string | null;

  constructor(options: WarpSyncYjsProviderOptions);
  on(event: 'synced', fn: (payload: { state: boolean }) => void): () => void;
  on(event: 'cached', fn: (payload: { generation: string }) => void): () => void;
  on(event: 'status', fn: (payload: { status: 'connected' | 'disconnected' }) => void): () => void;
  on(event: 'stateless', fn: (payload: { payload: string; bytes: Uint8Array }) => void): () => void;
  on(event: 'staleGeneration', fn: (payload: { generation: string | null }) => void): () => void;
  on(event: 'revoked', fn: (payload: { reason: string }) => void): () => void;
  on(
    event: 'error',
    fn: (payload: { code: string; message: string; meta?: Record<string, unknown> }) => void,
  ): () => void;
  off(event: string, fn: (...args: unknown[]) => void): void;
  sendStateless(payload: string | Uint8Array | Buffer): boolean;
  destroy(): void;
}

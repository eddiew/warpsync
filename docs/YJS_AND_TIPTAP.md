# Yjs and TipTap Collaboration

WarpSync compiles a Rust `yrs` document engine (`warpsync-yjs`) directly into `warpsync-server`. Collaborative rich text runs over the same WebSocket, `slice_auth_sql` rules, and `/internal/revoke` endpoint as your relational SQLite tables—no separate Hocuspocus server or second auth path is needed.

On the server, updates apply in memory (`1.0 µs` p50), fan out zero-copy to peers, and flush to Postgres as append-only binary deltas with background snapshot compaction (`49.6×` less Postgres write I/O than full-blob rewrites). On the client, `@warpsync/yjs` pairs `WarpSyncYjsProvider` with `SqliteYjsCache` so documents open instantaneously from local SQLite and stay editable offline.

## 1. Enable Yjs on `warpsync-server`

Both `channels` and `yjs` features are enabled by default in `warpsync-server`. Turn them on in `warpsync.json`:

```json
{
  "auto_migrate": true,
  "slice_auth_sql": {
    "item": "SELECT 1 FROM items i JOIN workspace_members m ON m.workspace_id = i.workspace_id WHERE m.user_id = $1 AND i.id = $2"
  },
  "channels": {
    "enabled": true,
    "max_frame_bytes": 4194304,
    "auth_aliases": {
      "doc": "item",
      "canvas": "item"
    },
    "ephemeral_prefixes": ["presence"]
  },
  "yjs": {
    "enabled": true,
    "prefixes": ["doc", "canvas"],
    "auto_migrate": true,
    "flush_interval_ms": 300,
    "flush_batch_bytes": 65536,
    "compact_after_updates": 64,
    "compact_after_bytes": 262144,
    "idle_unload_secs": 30
  }
}
```

Key settings:

- **`channels.auth_aliases`:** Maps channel prefixes to existing `slice_auth_sql` prefixes. With `"doc": "item"`, joining `doc:<id>` runs the `item` auth rule against `<id>`. Calling `POST /internal/revoke` with `{"slice": "item:<id>"}` revokes both the relational slice and the live `doc:<id>` Yjs room.
- **`yjs.prefixes`:** Channel prefixes handled by `YjsModule` (must not overlap `channels.ephemeral_prefixes`).
- **Postgres tables:** When `auto_migrate: true` and `yjs.auto_migrate: true`, WarpSync creates two internal tables automatically: `warpsync.yjs_documents` (compacted snapshot + UUID `generation`) and `warpsync.yjs_updates` (append-only delta tail).
- **Flush and compaction:** Updates coalesce for `flush_interval_ms` (default `300 ms`) or `flush_batch_bytes` (`64 KiB`), merge via `merge_updates_v1`, and append in a single Postgres CTE. Compaction runs in the background after `compact_after_updates` (`64`), `compact_after_bytes` (`256 KiB`), or when a room stays empty for `idle_unload_secs` (`30 s`).
- **Environment overrides:** `WARPSYNC_CHANNELS_ENABLED`, `WARPSYNC_YJS_ENABLED`, `WARPSYNC_YJS_SEED_URL`, `WARPSYNC_YJS_MIRROR_URL`, `WARPSYNC_YJS_WEBHOOK_SECRET`, and `WARPSYNC_CHANNELS_INBOUND_URL`.

## 2. Install `@warpsync/yjs` on the Client

```bash
npm install yjs y-protocols \
  https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-yjs-v0.3.2.tgz
```

`@warpsync/yjs` works with any client implementing `joinChannel` (such as `@warpsync/node` or a mobile bridge wrapping `WarpSyncMobileClient`).

## 3. Wire TipTap, Awareness, and `SqliteYjsCache`

`SqliteYjsCache` stores cached Yjs snapshots and server `generation` IDs inside your existing WarpSync SQLite database (`_warpsync_yjs_cache` by default, with `256 MiB` LRU eviction). It uses `client.executeLocal` and `client.query`, so there is no IndexedDB and it works the same on desktop and mobile.

```ts
import * as Y from 'yjs';
import {
  Awareness,
  applyAwarenessUpdate,
  encodeAwarenessUpdate,
} from 'y-protocols/awareness';
import { Editor } from '@tiptap/core';
import StarterKit from '@tiptap/starter-kit';
import Collaboration from '@tiptap/extension-collaboration';
import CollaborationCursor from '@tiptap/extension-collaboration-cursor';
import { SqliteYjsCache, WarpSyncYjsProvider } from '@warpsync/yjs';
import type { WarpSyncClient } from '@warpsync/node';

// Create one shared cache instance per WarpSyncClient.
const yjsCache = new SqliteYjsCache(client, {
  tableName: '_warpsync_yjs_cache', // default
  maxBytes: 256 * 1024 * 1024,      // default: 256 MiB LRU
});

export function openCollaborativeDoc(
  client: WarpSyncClient,
  docId: string,
  user: { name: string; color: string },
  onRecreate: () => void,
  onRevoked: () => void,
) {
  const ydoc = new Y.Doc();
  const awareness = new Awareness(ydoc);

  const provider = new WarpSyncYjsProvider({
    client,
    channel: `doc:${docId}`,
    document: ydoc,
    yjs: Y,
    awareness,
    encodeAwarenessUpdate,
    applyAwarenessUpdate,
    cache: yjsCache,
    cacheWriteDelayMs: 1000, // default debounce for local SQLite cache writes
  });

  const editor = new Editor({
    extensions: [
      StarterKit.configure({ history: false }),
      Collaboration.configure({ document: ydoc }),
      CollaborationCursor.configure({
        provider,
        user,
      }),
    ],
  });

  function cleanup() {
    // Flushes the latest snapshot to SqliteYjsCache and leaves the channel.
    provider.destroy();
    editor.destroy();
    awareness.destroy();
    ydoc.destroy();
  }

  provider.on('cached', ({ generation }) => {
    // Local SQLite snapshot is already applied to ydoc (origin === CACHE_ORIGIN).
    // The editor can render immediately without waiting for the WebSocket.
    console.log('Loaded from SQLite cache', generation);
  });

  provider.on('synced', () => {
    // Server SyncStep2 has been applied; local and remote state are converged.
    console.log('Synced with server');
  });

  provider.on('status', ({ status }) => {
    // 'connected' | 'disconnected'
    console.log('Channel status:', status);
  });

  provider.on('staleGeneration', () => {
    // Server deleted or recreated the document with a new UUID generation.
    // The provider already removed the stale cache row. Destroy this Y.Doc
    // and reopen with a fresh Y.Doc so divergent histories never merge.
    cleanup();
    onRecreate();
  });

  provider.on('revoked', () => {
    // Access was revoked via /internal/revoke. Cache entry is already cleared.
    cleanup();
    onRevoked();
  });

  provider.on('stateless', ({ payload }) => {
    // Ephemeral server-to-peer or peer-to-peer message on this document channel.
    console.log('Stateless notice:', payload);
  });

  return {
    editor,
    provider,
    destroy: cleanup,
  };
}
```

Note on `StarterKit`: set `history: false` because `@tiptap/extension-collaboration` provides Yjs-aware undo/redo.

## 4. Instant Opens and Offline Editing

Here is what happens when a user opens and edits a document across offline and online transitions:

1. **Instant open:** `WarpSyncYjsProvider` reads `doc:<id>` from `SqliteYjsCache` first and applies it to `ydoc` with `CACHE_ORIGIN`, emitting `'cached'`. The editor renders immediately even with no network.
2. **Offline edits:** Typing updates `ydoc` locally. `provider` schedules a debounced snapshot write into `SqliteYjsCache` (`cacheWriteDelayMs`, default `1000 ms`) and flushes synchronously on `provider.destroy()`. Outbound binary sends while disconnected are safely skipped.
3. **Reconnect and merge:** When the WebSocket connects, the provider sends `ChannelJoin` with `{ generation }` (if cached).
   - If the server's generation matches, the server sends `ChannelJoined` plus its state vector (`YJS_SYNC_STEP1`). The client replies with only its missing offline edits (`YJS_SYNC_STEP2`), sends its own `YJS_SYNC_STEP1`, applies the server's diff, emits `'synced'`, and refreshes `SqliteYjsCache`.
   - If the server document was deleted and recreated, the server rejects the join with `stale_generation`. The provider clears the stale cache row and emits `'staleGeneration'` so your app reopens with a clean `Y.Doc`.

To clear cached snapshots on sign-out or workspace eviction, call `await yjsCache.remove('doc:123')` or `await yjsCache.clearPrefix('doc:')`.

## 5. Server-Side Document APIs and Webhooks

`warpsync-yjs` mounts four internal HTTP routes under `/internal` (all require `Authorization: Bearer <WARPSYNC_INTERNAL_SECRET>` when `WARPSYNC_INTERNAL_SECRET` is set):

| Endpoint | Purpose |
| --- | --- |
| `GET /internal/yjs/docs/{name}/state` | Returns the full Yjs v1 state (`application/octet-stream`) and `x-warpsync-generation` header. Reads directly from live RAM if the room is loaded, otherwise from Postgres (`404` if absent). |
| `POST /internal/yjs/docs/{name}/update?skip_mirror=true` | Applies raw Yjs v1 update bytes from your backend (for example an AI agent or API command), broadcasts live to connected peers, and persists the delta. Returns `{ "ok": true, "generation": "..." }`. |
| `POST /internal/yjs/docs/{name}/stateless` | Broadcasts a raw stateless payload to every peer currently open on `{name}`. Returns `{ "ok": true, "delivered": N }`. |
| `DELETE /internal/yjs/docs/{name}` | Revokes all active peers, unloads the room, and deletes the snapshot and delta tail from Postgres. |

### Optional Seed and Mirror Webhooks

If your application keeps a relational copy of document Markdown or titles (for search, previews, or API reads):

- **`yjs.seed_webhook_url`:** Called on a cold miss when a document does not exist in `warpsync.yjs_documents` yet (`POST { "document_name": "doc:123" }`). Return raw Yjs v1 state bytes (`200`), or `204`/`404` to start empty.
- **`yjs.mirror_webhook_url`:** Called on a quiet-period debounce (`mirror_debounce_ms`, default `5000 ms`, capped by `mirror_max_wait_ms`, default `15000 ms`) with `POST { "document_name", "generation", "seq" }`. Your backend fetches `GET /internal/yjs/docs/{name}/state` and updates its relational mirror without blocking live typing.
- **`yjs.webhook_secret`:** Sent as `Authorization: Bearer <secret>` to both webhooks.

## 6. Ephemeral Binary Channels

If you also need lightweight presence, typing indicators, or live streaming events without Yjs persistence, list prefixes under `channels.ephemeral_prefixes` and join them directly with `client.joinChannel`:

```ts
import { CHANNEL_KIND } from '@warpsync/yjs';

const handle = client.joinChannel('presence:ws1', (event) => {
  if (event.type === 'binary') {
    const msg = JSON.parse(event.payload.toString('utf8'));
    console.log('Presence update:', msg);
  }
});

handle.sendBinary(
  CHANNEL_KIND.EPHEMERAL_BROADCAST,
  Buffer.from(JSON.stringify({ userId: 'u1', view: 'board' })),
);
```

Set `channels.inbound_webhook_url` to forward client-sent ephemeral frames to your backend, and monitor live channel counts at `GET /metrics/channels`.

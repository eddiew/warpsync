# Yjs and TipTap

`warpsync-server` includes a `yrs`-backed Yjs engine (`warpsync-yjs`). Collaborative docs run over the same WebSocket, `slice_auth_sql` rules, and `/internal/revoke` endpoint as your synced SQLite tables.

Updates apply in memory on the server, fan out to peers, and flush to Postgres as append-only binary deltas with background compaction. On the client, `@warpsync/yjs` pairs `WarpSyncYjsProvider` with `SqliteYjsCache` for instant cached opens and offline editing.

## 1. Server Config

Enable `channels` and `yjs` in `warpsync.json` (both features are compiled in by default):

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

- **`channels.auth_aliases`:** Maps channel prefixes to `slice_auth_sql` rules. With `"doc": "item"`, joining `doc:<id>` checks the `item` rule, and revoking `item:<id>` revokes `doc:<id>` too.
- **Storage:** `auto_migrate` creates `warpsync.yjs_documents` (snapshot + UUID `generation`) and `warpsync.yjs_updates` (append-only deltas).
- **Flush & compaction:** Updates batch for `flush_interval_ms` (`300 ms`) or `flush_batch_bytes` (`64 KiB`), and compact after `compact_after_updates` (`64`), `compact_after_bytes` (`256 KiB`), or `idle_unload_secs` (`30 s`) after the last peer leaves.
- **Env overrides:** `WARPSYNC_CHANNELS_ENABLED`, `WARPSYNC_YJS_ENABLED`, `WARPSYNC_YJS_SEED_URL`, `WARPSYNC_YJS_MIRROR_URL`, `WARPSYNC_YJS_WEBHOOK_SECRET`, `WARPSYNC_CHANNELS_INBOUND_URL`.

## 2. Client Setup (`@warpsync/yjs` + TipTap)

```bash
npm install yjs y-protocols \
  https://github.com/eddiew/warpsync/releases/download/v0.3.2/warpsync-yjs-v0.3.2.tgz
```

`SqliteYjsCache` stores snapshots and generations in your existing WarpSync SQLite file (`_warpsync_yjs_cache`, `256 MiB` LRU by default) via `executeLocal`—no IndexedDB.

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

const yjsCache = new SqliteYjsCache(client);

export function openDoc(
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
  });

  const editor = new Editor({
    extensions: [
      StarterKit.configure({ history: false }),
      Collaboration.configure({ document: ydoc }),
      CollaborationCursor.configure({ provider, user }),
    ],
  });

  function cleanup() {
    provider.destroy(); // flushes final snapshot to SqliteYjsCache and leaves channel
    editor.destroy();
    awareness.destroy();
    ydoc.destroy();
  }

  provider.on('cached', () => console.log('Ready from local SQLite'));
  provider.on('synced', () => console.log('Synced with server'));
  provider.on('status', ({ status }) => console.log('Status:', status));
  provider.on('stateless', ({ payload }) => console.log('Notice:', payload));

  provider.on('staleGeneration', () => {
    // Document was deleted and recreated on the server; reopen with a fresh Y.Doc.
    cleanup();
    onRecreate();
  });

  provider.on('revoked', () => {
    cleanup();
    onRevoked();
  });

  return { editor, provider, destroy: cleanup };
}
```

Set `history: false` on `StarterKit` so `@tiptap/extension-collaboration` handles undo/redo.

## 3. Offline Editing

1. **Open:** `WarpSyncYjsProvider` loads `doc:<id>` from `SqliteYjsCache`, applies it with `CACHE_ORIGIN`, and emits `'cached'` before the socket connects.
2. **Edit offline:** Local edits update `ydoc` and write to `SqliteYjsCache` on a `1000 ms` debounce (`cacheWriteDelayMs`) and on `destroy()`.
3. **Reconnect:** The client joins with its cached `generation`. If it matches, `SyncStep1`/`SyncStep2` exchange only missing diffs and emit `'synced'`. If the server document was recreated, the server rejects with `stale_generation`, the cache entry is cleared, and `'staleGeneration'` fires.

Clear cached docs on sign-out with `yjsCache.remove('doc:123')` or `yjsCache.clearPrefix('doc:')`.

## 4. Server HTTP API and Webhooks

Protected by `Authorization: Bearer <WARPSYNC_INTERNAL_SECRET>`:

| Endpoint | Purpose |
| --- | --- |
| `GET /internal/yjs/docs/{name}/state` | Full Yjs v1 state (`application/octet-stream`) + `x-warpsync-generation` header (reads from live RAM if loaded, else Postgres). |
| `POST /internal/yjs/docs/{name}/update?skip_mirror=true` | Apply raw Yjs v1 update bytes from your backend, broadcast to peers, and persist. |
| `POST /internal/yjs/docs/{name}/stateless` | Broadcast a raw stateless message to peers open on `{name}`. |
| `DELETE /internal/yjs/docs/{name}` | Revoke peers, unload room, and delete from Postgres. |

Optional webhooks (sent with `Authorization: Bearer <yjs.webhook_secret>`):

- **`yjs.seed_webhook_url`:** Called on cold miss (`POST { "document_name" }`). Return raw Yjs v1 bytes (`200`) or `204`/`404` for an empty doc.
- **`yjs.mirror_webhook_url`:** Debounced (`mirror_debounce_ms: 5000`, `mirror_max_wait_ms: 15000`) with `POST { "document_name", "generation", "seq" }` so your backend can mirror text/titles to Postgres without blocking typing.

## 5. Ephemeral Channels

For presence or live events without persistence, add prefixes to `channels.ephemeral_prefixes`:

```ts
import { CHANNEL_KIND } from '@warpsync/yjs';

const handle = client.joinChannel('presence:ws1', (event) => {
  if (event.type === 'binary') {
    console.log(JSON.parse(event.payload.toString('utf8')));
  }
});

handle.sendBinary(
  CHANNEL_KIND.EPHEMERAL_BROADCAST,
  Buffer.from(JSON.stringify({ userId: 'u1', view: 'board' })),
);
```

Set `channels.inbound_webhook_url` to forward client frames to your backend. Channel stats live at `GET /metrics/channels`.

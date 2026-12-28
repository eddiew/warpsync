# Yjs and TipTap

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/yjs-offline-dark.svg">
    <img src="assets/yjs-offline-light.svg" alt="WarpSync Yjs and Offline Flow" width="100%">
  </picture>
</p>

## 1. Server Config

Enable `channels` and `yjs` in `warpsync.json`:

```json
{
  "auto_migrate": true,
  "slice_auth_sql": {
    "item": "SELECT 1 FROM items i JOIN workspace_members m ON m.workspace_id = i.workspace_id WHERE m.user_id = $1 AND i.id = $2"
  },
  "channels": {
    "enabled": true,
    "max_frame_bytes": 4194304,
    "auth_aliases": { "doc": "item", "canvas": "item" },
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

- `channels.auth_aliases` maps `doc:<id>` to `slice_auth_sql["item"]` and links it to `/internal/revoke` for `item:<id>`.
- `auto_migrate` creates `warpsync.yjs_documents` and `warpsync.yjs_updates`.
- Env overrides: `WARPSYNC_CHANNELS_ENABLED`, `WARPSYNC_YJS_ENABLED`, `WARPSYNC_YJS_SEED_URL`, `WARPSYNC_YJS_MIRROR_URL`, `WARPSYNC_YJS_WEBHOOK_SECRET`, `WARPSYNC_CHANNELS_INBOUND_URL`.

## 2. Client (`@warpsync/yjs` + TipTap)

```bash
npm install yjs y-protocols @warpsync/yjs
```

```ts
import * as Y from 'yjs';
import { Awareness, applyAwarenessUpdate, encodeAwarenessUpdate } from 'y-protocols/awareness';
import { Editor } from '@tiptap/core';
import StarterKit from '@tiptap/starter-kit';
import Collaboration from '@tiptap/extension-collaboration';
import CollaborationCursor from '@tiptap/extension-collaboration-cursor';
import { WarpSyncYjsProvider } from '@warpsync/yjs';
import type { WarpSyncClient } from '@warpsync/node';

export function openDoc(
  client: WarpSyncClient,
  docId: string,
  user: { name: string; color: string },
  onRecreate: () => void,
  onRevoked: () => void,
) {
  const ydoc = new Y.Doc();
  const awareness = new Awareness(ydoc);

  // Uses WarpSync's native SQLite channel cache (__warpsync_channel_cache, 128 MiB LRU default)
  // automatically when client exposes readChannelCache/writeChannelCache/removeChannelCache.
  // Pass `cache: null` to disable caching, or `new SqliteYjsCache(client, { tableName })` for a custom table.
  const provider = new WarpSyncYjsProvider({
    client,
    channel: `doc:${docId}`,
    document: ydoc,
    yjs: Y,
    awareness,
    encodeAwarenessUpdate,
    applyAwarenessUpdate,
  });

  const editor = new Editor({
    extensions: [
      StarterKit.configure({ history: false }),
      Collaboration.configure({ document: ydoc }),
      CollaborationCursor.configure({ provider, user }),
    ],
  });

  function cleanup() {
    provider.destroy(); // flushes final snapshot to the channel cache (skipped if revoked)
    editor.destroy();
    awareness.destroy();
    ydoc.destroy();
  }

  provider.on('cached', () => console.log('Ready from SQLite'));
  provider.on('synced', () => console.log('Synced'));
  provider.on('staleGeneration', () => { cleanup(); onRecreate(); });
  provider.on('revoked', () => { cleanup(); onRevoked(); });

  return { editor, provider, destroy: cleanup };
}
```

- **Native SQLite channel cache:** Desktop (N-API) and mobile (UniFFI) clients share the built-in `__warpsync_channel_cache` table (`readChannelCache` / `writeChannelCache` / `removeChannelCache` / `clearChannelCache`, configurable via `channelCacheMaxBytes`, default 128 MiB LRU). `WarpSyncYjsProvider` uses it automatically when available (`SqliteYjsCache` remains as a fallback for older clients or custom `tableName`).
- **Offline:** Opens from SQLite (`'cached'`), persists offline edits on a 1s debounce, and merges diffs via `SyncStep1`/`SyncStep2` on reconnect.
- **Revocation & reset:** Channel/slice revocations and terminal access errors (`forbidden`, `unknown_channel`) immediately delete the cached entry on disk and block stale flushes; `'staleGeneration'` clears the stale cache row so the client can resync cleanly. Clear everything on sign-out via `client.clearChannelCache()`.

## 3. Server HTTP API & Webhooks

Protected by `Authorization: Bearer <WARPSYNC_INTERNAL_SECRET>`:

| Endpoint | Purpose |
| --- | --- |
| `GET /internal/yjs/docs/{name}/state` | Raw Yjs v1 state + `x-warpsync-generation` header. |
| `POST /internal/yjs/docs/{name}/update?skip_mirror=true` | Apply raw Yjs v1 update from backend and broadcast live. |
| `POST /internal/yjs/docs/{name}/stateless` | Broadcast raw stateless message to open peers. |
| `DELETE /internal/yjs/docs/{name}` | Revoke peers, unload room, and delete from Postgres. |

Optional webhooks (`Authorization: Bearer <yjs.webhook_secret>`):

- `yjs.seed_webhook_url` — `POST { document_name }` on cold miss → raw Yjs v1 bytes (`200`) or `204`/`404`.
- `yjs.mirror_webhook_url` — debounced (`5s` / `15s` max) `POST { document_name, generation, seq }` to mirror text to Postgres.

## 4. Ephemeral Channels

```ts
import { CHANNEL_KIND } from '@warpsync/yjs';

const handle = client.joinChannel('presence:ws1', (event) => {
  if (event.type === 'binary') console.log(JSON.parse(event.payload.toString('utf8')));
});

handle.sendBinary(
  CHANNEL_KIND.EPHEMERAL_BROADCAST,
  Buffer.from(JSON.stringify({ userId: 'u1', view: 'board' })),
);
```

Set `channels.inbound_webhook_url` to forward frames to your backend. Stats: `GET /metrics/channels`.

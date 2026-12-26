# Slices and Auth

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/slices-lifecycle-dark.svg">
    <img src="assets/slices-lifecycle-light.svg" alt="WarpSync Slice Lifecycle" width="100%">
  </picture>
</p>

## 1. Slice Config (`warpsync.json`)

You can write `warpsync.json` directly as below, or generate both `warpsync.json` and the matching client `SchemaDef` + `sliceTables` from a single typed definition with [`@warpsync/schema`](../packages/warpsync-schema).

```json
{
  "prefix_slices": {
    "workspace": [
      {
        "table": "tasks",
        "id_column": "id",
        "columns": ["id", "workspace_id", "title", "done"],
        "slice_column": "workspace_id",
        "filter_sql": "deleted_at IS NULL"
      },
      {
        "table": "items",
        "id_column": "id",
        "columns": ["id", "workspace_id", "title", "preview"],
        "slice_column": "workspace_id",
        "column_expressions": {
          "preview": "substring(\"body\", 1, 500)"
        }
      }
    ],
    "item": [
      {
        "table": "items",
        "target_table": "item_contents",
        "id_column": "id",
        "columns": ["id", "body"],
        "slice_column": "id"
      }
    ],
    "thread_month": [
      {
        "table": "thread_reads",
        "id_columns": ["thread_id", "user_id"],
        "columns": ["thread_id", "user_id", "month", "read_at"],
        "slice_columns": ["thread_id", "month"]
      }
    ],
    "catalog": [
      {
        "table": "catalog_items",
        "id_column": "id",
        "columns": ["id", "name"],
        "slice_columns": [],
        "static_slice_value": "global"
      }
    ]
  },
  "exact_slices": {
    "releases:all": [
      {
        "table": "releases",
        "id_column": "id",
        "columns": ["id", "version"]
      }
    ]
  }
}
```

- **Moves & filters:** Updating `slice_column` emits `delete` on the old slice and `upsert` on the new one. Entering/leaving `filter_sql` emits `upsert`/`delete`.
- **Vertical splits:** `target_table` + `column_expressions` project one Postgres table into lightweight list rows and heavier on-demand rows. Pass matching `sliceTables` on the client so table rebuilds only resync affected slices.

## 2. Identity JWT + `slice_auth_sql` (Recommended)

```ts
import { signIdentityJwt } from '@warpsync/server-sdk';

const token = signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
```

```json
{
  "auth_cache_ttl_secs": 30,
  "auth_cache_max_entries": 100000,
  "slice_auth_sql": {
    "catalog:global": "SELECT true",
    "workspace": "SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2",
    "item": "SELECT 1 FROM items i JOIN workspace_members m ON m.workspace_id = i.workspace_id WHERE m.user_id = $1 AND i.id = $2",
    "thread_month": "SELECT 1 FROM thread_members WHERE user_id = $1 AND thread_id = $2 AND $3 <> ''"
  }
}
```

- **Lookup:** exact key (`contains ':'`) → prefix key → `"*"`. Unmatched fails closed.
- **Params (bound as `TEXT`):** `$1` = JWT `sub`. Max `$2` binds the full suffix after the first `:`. Max `$N` (`N >= 3`) splits the suffix on `:` into `N - 1` parts (mismatches fail closed). Cast explicitly for UUID/int columns (`$1::uuid`).
- **Signing:** HS256 (`WARPSYNC_JWT_SECRET`) or RS256 (`WARPSYNC_JWT_PUBLIC_KEY_PEM`; takes precedence). Zero expiry leeway.

## 3. Capability JWTs (Alternative)

Omit `slice_auth_sql` and embed allowed slices in the token:

```ts
import { signSliceJwt } from '@warpsync/server-sdk';

const token = signSliceJwt({
  secret: process.env.WARPSYNC_JWT_SECRET!,
  subject: userId,
  slices: [`workspace:${workspaceId}`, `user:${userId}`],
  ttlSecs: 3600,
});
```

Refresh slices via `client.updateToken(newToken, newSlices)`.

## 4. Subscriptions, Warm Cache, and Eviction

```ts
const handle = await client.subscribeSlice('item:doc-42', {
  priority: 1,       // Lower syncs first (0 is highest)
  ttlMs: 5 * 60_000, // Optional grace period before eviction
});

await client.waitForSlice('item:doc-42', 10_000);
await client.waitForPriority(0, 10_000);

await handle.unsubscribe();         // Keep rows + cursor warm (or start ttlMs timer)
await handle.unsubscribeAndEvict(); // Evict immediately when refcount hits 0
await client.evictSlice('item:doc-42');
```

Rows still owned by another active slice are preserved on eviction.

## 5. Immediate Revocation (`/internal/revoke`)

```ts
import { disconnectClient, revokeSlice, revokeSubject } from '@warpsync/server-sdk';

// Revoke one user's access to a shared slice (other users stay connected and cached).
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: 'workspace:ws1', subject: userId },
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Revoke a slice for everyone (or pass clientId: 'desktop-1' for one connection).
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: 'workspace:ws1' },
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Disconnect every live session for a user and clear all of their cached auth entries.
await revokeSubject(
  process.env.WARPSYNC_SERVER_URL!,
  userId,
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Disconnect a single connection by clientId.
await disconnectClient(
  process.env.WARPSYNC_SERVER_URL!,
  'desktop-1',
  process.env.WARPSYNC_INTERNAL_SECRET,
);
```

- `{ "slice": "…" }` / `{ "slice": "…", "client_id": "…" }`: invalidates `slice` in the auth cache, sends `SliceRevoked` (wiping the slice's local rows, cursor, and pending ops), and sends `ChannelRevoked` to matching binary/Yjs channels (including `channels.auth_aliases`).
- `{ "slice": "…", "subject": "…" }`: invalidates only `(slice, subject)` in the auth cache and revokes `slice` and matching binary/Yjs channels only on that user's live connections, leaving teammates uninterrupted.
- `{ "subject": "…" }` / `{ "client_id": "…" }`: detaches all binary/Yjs channels, revokes subscribed slices, sends `Error { code: "session_revoked" }`, and closes every matching WebSocket (also clearing the subject's auth cache when `subject` is given).

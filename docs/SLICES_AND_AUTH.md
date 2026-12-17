# Slices and Auth

A **slice** (`SliceId`) is the unit of both sync and access control. Every slice uses the same cursor, snapshot, delta, and revocation path.

## 1. Defining Slices

Configure slices in `warpsync.json` under `prefix_slices` and `exact_slices`.

### Prefix Slices

Maps `<prefix>:<entity_id>` to rows where `slice_column = entity_id`:

```json
{
  "prefix_slices": {
    "workspace": [
      {
        "table": "tasks",
        "id_column": "id",
        "columns": ["id", "workspace_id", "title", "done", "updated_at"],
        "slice_column": "workspace_id",
        "filter_sql": "deleted_at IS NULL"
      }
    ]
  }
}
```

- Changing `workspace_id` from `ws1` to `ws2` emits `delete` on `workspace:ws1` and `upsert` on `workspace:ws2` in the same transaction.
- Entering or leaving `filter_sql` emits `upsert` or `delete` automatically.

### Composite Slices and Keys

Use `slice_columns` and `id_columns` for multi-column slices (such as `thread_month:<thread_id>:<month>`):

```json
{
  "prefix_slices": {
    "thread_month": [
      {
        "table": "thread_reads",
        "id_columns": ["thread_id", "user_id"],
        "columns": ["thread_id", "user_id", "month", "read_at"],
        "slice_columns": ["thread_id", "month"]
      }
    ]
  }
}
```

### Shared and Exact Slices

For global tables, set `slice_columns: []` with `static_slice_value`, or use `exact_slices`:

```json
{
  "prefix_slices": {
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

### Vertical Splits and Column Projection

Use `target_table` and `column_expressions` to sync lightweight rows in one slice and full bodies on demand in another:

```json
{
  "prefix_slices": {
    "workspace": [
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
    ]
  }
}
```

Pass matching `sliceTables` on the client (`{ workspace: ['items'], item: ['item_contents'] }`) so a breaking schema change on one table only resyncs the slices that own it.

## 2. Identity JWT + `slice_auth_sql` (Recommended)

Mint short-lived identity-only JWTs (`{ sub, exp }`):

```ts
import { signIdentityJwt } from '@warpsync/server-sdk';

const token = signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
```

On `Subscribe` (or `ChannelJoin`), `warpsync-server` evaluates `slice_auth_sql` against Postgres and caches the result:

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

Rules:

- **Lookup order:** exact slice key (contains `:`) → prefix key (before first `:`) → fallback `"*"`. No match fails closed (`false`).
- **Query form:** wrapped in `SELECT EXISTS (<sql>)` and prepared once per pooled connection. Semicolons and SQL comments are rejected at startup.
- **Parameters (bound as `TEXT`):** `$1` is JWT `sub`. If the highest placeholder is `$2`, `$2` is the full suffix after the first `:`. If `$N` (`N >= 3`), the suffix splits on `:` into `N - 1` parts; segment mismatches fail closed. Cast explicitly for non-text columns (e.g. `$1::uuid`).
- **Cache:** controlled by `auth_cache_ttl_secs` (default `30`, `WARPSYNC_AUTH_CACHE_TTL_SECS`) and `auth_cache_max_entries` (default `100000`, `WARPSYNC_AUTH_CACHE_MAX_ENTRIES`). Set either to `0` to disable.
- **HS256 vs RS256:** set `WARPSYNC_JWT_SECRET` for HS256 or `WARPSYNC_JWT_PUBLIC_KEY_PEM` for RS256 (RS256 wins if both are set). Expiry uses zero leeway; expired sockets receive `token_expired` and close.

## 3. Capability JWTs (Alternative)

To avoid DB auth queries on subscribe, omit `slice_auth_sql` and embed allowed slices in the JWT:

```ts
import { signSliceJwt } from '@warpsync/server-sdk';

const token = signSliceJwt({
  secret: process.env.WARPSYNC_JWT_SECRET!,
  subject: userId,
  slices: [`workspace:${workspaceId}`, `user:${userId}`],
  ttlSecs: 3600,
});
```

Adding a new slice requires minting a new token and calling `client.updateToken(token, slices)`. You can also mix both: slices in the JWT are granted on `Hello`, and other slices fall back to `slice_auth_sql`.

## 4. Subscriptions: Warm Unsubscribe vs Eviction

Initial slices in `connect({ slices })` or `setSlices(...)` stay active until replaced. For on-demand slices, use ref-counted `subscribeSlice`:

```ts
const handle = await client.subscribeSlice('item:doc-42', {
  priority: 1,       // Lower syncs first (0 is highest)
  ttlMs: 5 * 60_000, // Optional grace period before eviction
});

await client.waitForSlice('item:doc-42', 10_000);
```

Use `waitForPriority(0, timeoutMs)` to unblock startup as soon as `priority: 0` slices sync.

| Call | Stops live updates | Keeps local rows & cursor | Use when |
| --- | --- | --- | --- |
| `handle.unsubscribe()` (no `ttlMs`) | When refcount hits 0 | **Yes** | Closing a view; reopening catches up from cursor. |
| `handle.unsubscribe()` (with `ttlMs`) | After `ttlMs` | Evicted after `ttlMs` | Detail views with automatic disk cleanup. |
| `handle.unsubscribeAndEvict()` | Immediately (at refcount 0) | **No** | Reclaim disk right away. |
| `client.evictSlice(slice)` | Immediately | **No** | Sign-out or leaving a workspace. |

Rows still owned by another active slice are kept when evicting a slice.

## 5. Revocation (`/internal/revoke`)

After removing access in Postgres, call `POST /internal/revoke` (bearer-protected by `WARPSYNC_INTERNAL_SECRET`):

```ts
import { revokeSlice } from '@warpsync/server-sdk';

await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: 'workspace:ws1' }, // Optional: clientId: 'desktop-1'
  process.env.WARPSYNC_INTERNAL_SECRET,
);
```

This immediately:

1. Clears cached `slice_auth_sql` entries for that slice.
2. Sends `SliceRevoked` to matching clients, which drop that slice's rows, cursor, and pending optimistic ops (preserving rows owned by other active slices).
3. Sends `ChannelRevoked` to any matching binary or Yjs channels (directly or via `channels.auth_aliases`) and drops their `SqliteYjsCache` entries.

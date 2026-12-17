# Slices and Authorization

Every sync boundary and access-control check in WarpSync is a **slice** (`SliceId`). There is no separate "shape" or "on-demand" protocol—every slice uses the same cursor, snapshot, delta, and revocation path.

## 1. Slice Design Patterns

Configure slices under `prefix_slices` and `exact_slices` in `warpsync.json`.

### Per-Entity Prefix Slices

The most common pattern maps `<prefix>:<entity_id>` to rows matching a single foreign key:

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

Subscribing to `workspace:ws1` syncs rows where `workspace_id = 'ws1' AND deleted_at IS NULL`.

- **Moving a row between slices:** If `workspace_id` changes from `ws1` to `ws2`, the capture trigger emits `delete` on `workspace:ws1` and `upsert` on `workspace:ws2` in the same Postgres transaction.
- **Filter transitions:** If `deleted_at` changes from `NULL` to a timestamp, the trigger emits `delete` on `workspace:ws1`. Clearing `deleted_at` emits `upsert`.

### Composite Slices and Composite Keys

Use `slice_columns` and `id_columns` for time-partitioned or join-table slices (such as `thread_month:<thread_id>:<month>`):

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

The slice `thread_month:t1:2026-12` matches `thread_id = 't1' AND month = '2026-12'`.

### Shared and Exact Slices

For global lookup data, either omit `slice_columns` (or set `slice_columns: []`) with `static_slice_value` under `prefix_slices`, or define a literal slice name under `exact_slices`:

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

### Vertical Splits and Wire Projection

Use `target_table` and `column_expressions` to split wide Postgres tables into lightweight metadata slices and heavier on-demand detail slices without duplicating Postgres tables:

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

Here `workspace:<ws_id>` syncs small `items` rows (with a truncated 500-character preview), while `item:<item_id>` syncs the full body into a separate local SQLite table named `item_contents` only when the user opens that item.

### Client `sliceTables` Ownership

Pass `sliceTables` on the client (`WarpSyncClient.connect` or `openLocal`) so schema migrations that rebuild one table only reset cursors for slices owning that table:

```ts
sliceTables: {
  workspace: ['items', 'tasks'],
  item: ['item_contents'],
}
```

Keys may be slice prefixes (before `:`) or exact slice IDs.

## 2. Authorization: Identity JWT + `slice_auth_sql` (Recommended)

In the default setup, your API server issues short-lived **identity-only JWTs** carrying only `{ sub, exp }` (no slice list):

```ts
import { signIdentityJwt } from '@warpsync/server-sdk';

// HS256 identity-only JWT (default TTL: 900s)
const token = signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);
```

When a client sends `Subscribe` (or `ChannelJoin`), `warpsync-server` checks `slice_auth_sql` against Postgres and caches the boolean result in a bounded in-memory TTL cache.

### Writing `slice_auth_sql` Rules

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

How rules resolve and bind parameters:

1. **Resolution order:** Exact slice key (any key containing `:`, such as `"catalog:global"`) → prefix key (segment before the first `:`, such as `"workspace"`) → fallback key `"*"`. If no rule matches, authorization **fails closed** (`false`).
2. **Wrapping:** Each rule is compiled as `SELECT EXISTS (<your SQL>)` and prepared once per pooled connection. Semicolons and SQL comments (`--`, `/*`) are rejected at startup.
3. **Parameter binding (all bound as `TEXT`):**
   - `$1` is always the JWT `sub`.
   - If the highest placeholder is `$2`, `$2` receives the entire slice suffix after the first `:`.
   - If the highest placeholder is `$N` (`N >= 3`), the suffix after the first `:` is split on `:` into `N - 1` parts (`$2`, `$3`, ..., `$N`). If the slice has fewer or more segments, authorization **fails closed** without querying Postgres.
   - Cast placeholders explicitly when your Postgres columns are UUID or integer types (for example `user_id = $1::uuid AND workspace_id = $2::uuid`).
4. **Caching:** Decisions are cached for `auth_cache_ttl_secs` (default `30`, env `WARPSYNC_AUTH_CACHE_TTL_SECS`) up to `auth_cache_max_entries` (default `100000`, env `WARPSYNC_AUTH_CACHE_MAX_ENTRIES`). Setting either to `0` disables caching. Revocation invalidates matching cache entries immediately.

### RS256 vs HS256

- **HS256:** Set `WARPSYNC_JWT_SECRET` (or `jwt_secret`). Sign tokens with `signIdentityJwt` or `signSliceJwt`.
- **RS256:** Set `WARPSYNC_JWT_PUBLIC_KEY_PEM` (or `jwt_public_key_pem`, `\n` escapes supported) and sign `{ sub, exp }` with your auth service's RSA private key. If both HS256 and RS256 are configured, **RS256 takes precedence**.
- Expiry is enforced with **zero leeway**. When `exp` passes, `warpsync-server` sends `token_expired` and closes the socket so the client refreshes and reconnects.

## 3. Stateless Capability JWTs (Alternative)

If you prefer not to run SQL auth checks in `warpsync-server`, omit `slice_auth_sql` and embed the allowed slice list directly in the JWT:

```ts
import { signSliceJwt } from '@warpsync/server-sdk';

const token = signSliceJwt({
  secret: process.env.WARPSYNC_JWT_SECRET!,
  subject: userId,
  slices: [`workspace:${workspaceId}`, `user:${userId}`],
  ttlSecs: 3600,
});
```

Trade-offs:

- **Pros:** Zero Postgres auth queries on subscribe.
- **Cons:** Granting a new slice requires minting a fresh token and calling `client.updateToken(newToken, newSlices)` (or reconnecting), and large slice counts bloat the JWT.

You can also combine both: slices present in the JWT are granted immediately on `Hello`, while any additional slice requested in `Subscribe` is checked via `slice_auth_sql`.

## 4. Client Subscription Lifecycle

WarpSync separates **stopping live network delivery** from **deleting local SQLite data**.

### Pinned Slices vs Dynamic `subscribeSlice`

- Slices passed in `connect({ slices })` or `setSlices([...])` stay active until replaced.
- Dynamic slices use `subscribeSlice(slice, options?)`, which returns a **ref-counted** `SliceSubscriptionHandle`. Multiple UI views can subscribe to the same slice; WarpSync only unsubscribes from the server when the last handle releases it.

```ts
const handle = await client.subscribeSlice('item:doc-42', {
  priority: 1,      // Lower number syncs first (0 is highest)
  ttlMs: 5 * 60_000, // Optional grace period before unsubscribing & evicting
});

await client.waitForSlice('item:doc-42', 10_000);
```

Use `waitForPriority(0, timeoutMs)` on startup to unblock the UI as soon as critical `priority: 0` slices finish syncing while lower-priority slices stream in the background.

### Warm Unsubscribe vs `evictSlice`

| Action | Stops live server updates? | Keeps local SQLite rows & cursor? | When to use |
| --- | --- | --- | --- |
| `handle.unsubscribe()` (no `ttlMs`) | Yes (when refcount hits 0) | **Yes** | User closes a tab or navigates away; reopening catches up incrementally from the saved cursor. |
| `handle.unsubscribe()` (with `ttlMs`) | After `ttlMs` grace window | Evicted after `ttlMs` | Short-lived detail views where you want instant back-navigation, then automatic disk cleanup. |
| `handle.unsubscribeAndEvict()` | Immediately (when refcount hits 0) | **No** (wipes rows & cursor) | Immediate disk reclamation without waiting for any TTL timer. |
| `client.evictSlice(slice)` | Immediately | **No** (wipes rows, cursor, pending ops) | Sign-out, workspace leave, or explicit cache purge. |

If a row belongs to two active slices (for example a shared contact referenced by two workspaces), evicting one slice preserves the row as long as the other slice still owns it. This invariant is formally proved in [lean/WarpSync/Theorems.lean](../lean/WarpSync/Theorems.lean).

## 5. Immediate Revocation (`/internal/revoke`)

When a user loses access to a workspace, project, or document, call `POST /internal/revoke` right after updating Postgres permissions:

```ts
import { revokeSlice } from '@warpsync/server-sdk';

// Revoke for all connected clients currently on workspace:ws1:
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: 'workspace:ws1' },
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Or target a single client connection:
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: 'workspace:ws1', clientId: 'desktop-1' },
  process.env.WARPSYNC_INTERNAL_SECRET,
);
```

What happens immediately on `POST /internal/revoke`:

1. **Auth cache invalidated:** `warpsync-server` drops all cached `slice_auth_sql` entries for that slice in `O(1)`. Any immediate re-subscribe hits Postgres and sees the revoked permission.
2. **Relational sync revoked:** Matching clients receive `ServerFrame::SliceRevoked`. Each client drops local SQLite rows for that slice (keeping rows owned by other active slices), clears the slice cursor, and removes pending optimistic mutations for that slice.
3. **Binary and Yjs channels revoked:** Any active binary or Yjs channel matching that slice—directly or via `channels.auth_aliases` (for example `doc:123` aliased to `item:123`)—receives `ChannelRevoked` and its local `SqliteYjsCache` entry is removed.

Always set `WARPSYNC_INTERNAL_SECRET` in production and keep `/internal/*` on private networking.

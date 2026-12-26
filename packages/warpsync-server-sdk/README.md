# `@warpsync/server-sdk`

Zero-dependency Node.js/TypeScript SDK for integrating Postgres servers with WarpSync. Works with `pg`, `postgres.js`, Drizzle ORM, and plain `(sql, params) => Promise` executors.

## Recommended Setup

1. **Auth:** Issue identity-only JWTs (`{ sub, exp }`) with `signIdentityJwt`. `warpsync-server` checks per-prefix `slice_auth_sql` queries against Postgres on `subscribe`, caches decisions for a bounded TTL, and clears the cache immediately on `revokeSlice`.
2. **Capture:** Let `warpsync-server` manage Postgres statement-level capture triggers (`auto_manage_triggers: true`), and wrap your command transactions in `withRequestId` so optimistic writes reconcile automatically.

## Auth and Control Plane

### Identity-only JWT (recommended)

```ts
import {
  disconnectClient,
  revokeSlice,
  revokeSubject,
  signIdentityJwt,
} from '@warpsync/server-sdk';

// Sign an identity-only token ({ sub, exp }; default TTL is 900s).
const token = signIdentityJwt(process.env.WARPSYNC_JWT_SECRET!, userId, 900);

// Revoke a slice for one user only (keeps other users' subscriptions, Yjs rooms, and auth cache warm).
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: `workspace:${workspaceId}`, subject: userId },
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Revoke a slice for all connected clients (or a single clientId).
await revokeSlice(
  process.env.WARPSYNC_SERVER_URL!,
  { slice: `workspace:${workspaceId}` },
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Disconnect all live sessions for a user (sign-out, suspension, token compromise).
await revokeSubject(
  process.env.WARPSYNC_SERVER_URL!,
  userId,
  process.env.WARPSYNC_INTERNAL_SECRET,
);

// Disconnect a single device/connection by client_id.
await disconnectClient(
  process.env.WARPSYNC_SERVER_URL!,
  clientId,
  process.env.WARPSYNC_INTERNAL_SECRET,
);
```

### Capability JWT (stateless alternative)

If you prefer minting the allowed slice list into the JWT instead of using `slice_auth_sql`, use `signSliceJwt`:

```ts
import { notifyWakeup, signSliceJwt } from '@warpsync/server-sdk';

const token = signSliceJwt({
  secret: process.env.WARPSYNC_JWT_SECRET!,
  subject: userId,
  slices: [`workspace:${workspaceId}`, `user:${userId}`],
  ttlSecs: 3600,
});

// Optional: nudge warpsync-server immediately after a commit when LISTEN/NOTIFY is disabled.
await notifyWakeup(process.env.WARPSYNC_SERVER_URL!, process.env.WARPSYNC_INTERNAL_SECRET);
```

## Managed Postgres Capture Triggers

All trigger helpers use `set_config(..., true)` (transaction-local `SET LOCAL`). Postgres resets them automatically on `COMMIT` and `ROLLBACK`, so they are safe with PgBouncer, PlanetScale, and other transaction poolers.

### Wrap a transaction with `withRequestId`

```ts
import { withRequestId } from '@warpsync/server-sdk';

// Drizzle (node-postgres or postgres.js)
const created = await db.transaction((tx) =>
  withRequestId(tx, cmd.requestId, async (tx) => {
    const [task] = await tx.insert(tasks).values({ id, title }).returning();
    return task;
  }),
);

// postgres.js
const created = await sql.begin((tx) =>
  withRequestId(tx, cmd.requestId, async (tx) => {
    const [task] = await tx`INSERT INTO tasks (id, title) VALUES (${id}, ${title}) RETURNING *`;
    return task;
  }),
);

// pg
await client.query('BEGIN');
try {
  await withRequestId(client, cmd.requestId, async (tx) => {
    await tx.query('INSERT INTO tasks (id, title) VALUES ($1, $2)', [id, title]);
  });
  await client.query('COMMIT');
} catch (err) {
  await client.query('ROLLBACK');
  throw err;
}
```

If `requestId` is `null`, `undefined`, or `''`, `withRequestId` skips `set_config` and runs `fn(tx)` directly.

### Set `requestId` directly with `setRequestId`

```ts
import { setRequestId } from '@warpsync/server-sdk';

await sql.begin(async (tx) => {
  await setRequestId(tx, cmd.requestId);
  await tx`UPDATE tasks SET done = true WHERE id = ${id}`;
});
```

Passing `null`, `undefined`, or `''` clears `warpsync.request_id` for the rest of the transaction.

### Suppress triggers during bulk maintenance with `suppressOutbox`

```ts
import { suppressOutbox } from '@warpsync/server-sdk';

await db.transaction(async (tx) => {
  await suppressOutbox(tx);
  await tx.execute(sql`UPDATE tasks SET archived = true WHERE updated_at < now() - interval '1 year'`);
});
```

## Explicit Outbox Mode (Alternative)

If you write outbox operations manually instead of using managed Postgres triggers, use `writeSyncOutbox` or `TxOutboxCollector` with `upsert`, `patch`, and `del`.

```ts
import {
  TxOutboxCollector,
  WARPSYNC_MIGRATION_SQL,
  upsert,
  patch,
  writeSyncOutbox,
} from '@warpsync/server-sdk';

// Run once during migrations:
await pool.query(WARPSYNC_MIGRATION_SQL);

// Single-slice write inside an active transaction:
await sql.begin(async (tx) => {
  await tx`INSERT INTO tasks (id, title) VALUES (${id}, ${title})`;
  await writeSyncOutbox(tx, {
    slice: `workspace:${workspaceId}`,
    ops: [upsert('tasks', id, { id, title })],
    requestId: cmd.requestId,
  });
});

// Multi-slice write inside an active transaction:
await db.transaction(async (tx) => {
  const outbox = new TxOutboxCollector(cmd.requestId);
  outbox.push(`workspace:${workspaceId}`, patch('tasks', id, { done: true }));
  await outbox.flush(tx);
});
```

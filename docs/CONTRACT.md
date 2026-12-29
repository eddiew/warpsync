# WarpSync Contract

A local-first, database-agnostic sync engine in Rust verified with deterministic chaos simulation and Postgres/SQLite MVCC tests.

## 1. Boundaries

**Inside WarpSync:**
- Server-to-client replication of committed relational state into local typed SQLite tables.
- Consistent server snapshots for initial sync and catch-up past log retention.
- Live WebSocket delta fan-out with per-slice cursors.
- Declarative local SQLite schema management (typed tables, optional column `source_name` aliasing, no JSON blobs).
- Authorizer-guarded co-located local/FTS5 writes (`execute_local`) and batched table change notifications (`subscribe_tables`).
- Reactive local query subscriptions over SQLite.
- Built-in Zero-style optimistic overlay and mutation lifecycle with atomic `request_id` reconciliation.

**Outside WarpSync:**
- **Command execution, business validation, and write authorization:** Clients submit named commands to the application server, which validates and commits them to the database.
- **Collaborative rich text:** Yjs / Hocuspocus.
- **Large blobs and cold archives:** Object storage (R2/S3) and local file caches.
- **Ephemeral high-frequency streaming:** Live in-progress token or tool deltas over WebSocket.

## 2. Core Primitives

- **Slice (`SliceId`):** The single uniform sync and authorization unit (for example `workspace:<id>`, `space:<id>`, `user:<id>`, or `catalog:global`). There is no separate "on-demand" slice type; every slice uses the same protocol and storage path. Moving a row emits `delete` on the old slice and `upsert` on the new slice. Losing access emits `SliceRevoked`.
- **Per-Slice Cursors:** Opaque monotonic `(slice_id, cursor)` pairs. Clients work unchanged across single-node Postgres, sharded Postgres, or an in-memory per-workspace engine.
- **Atomic Transactions:** Server transactions (`tx_id`) apply atomically to local SQLite and optionally carry a `request_id` for optimistic reconciliation.

## 3. Wire Protocol

All frames flow over `/sync/ws` as tagged JSON (`"type"` field, `snake_case`):

**Client → Server:**
- `Hello { token, client_id, protocol_version }` — the server accepts `1` to `4`. It leaves `CaughtUp` out for version `1`, `SnapshotPart` out for `1` and `2`, and client-driven background channel sync (`ChannelSyncCheck` / `ChannelSyncDigests` / `ChannelSyncPull` / `ChannelSyncBinaryFrame`) out for `1` to `3`. For any other version it answers `Error { code: "unsupported_protocol" }`.
- `Subscribe { slices: [{ slice, cursor?, snapshot_position?, priority? }] }` — requests live sync (and catch-up or snapshot) for one or more slices. `snapshot_position` continues an interrupted snapshot after the last part the client stored. Lower `priority` syncs first (`0` is highest). No per-slice `grant_token` is passed on the wire.
- `Unsubscribe { slices }` — stops live delivery for the listed slices.
- `ChannelSyncCheck { request_id, channels }` (protocol v4+) — requests compact `(generation, seq, bytes)` digests for up to `channel_sync_max_check_channels` (default `64`) channels. The server authorizes every channel fail-closed via the same path as `ChannelJoin`, returning unauthorized or non-Yjs channels uniformly in `denied` and omitting authorized docs with no stored row yet.
- `ChannelSyncPull { request_id, channel, generation?, since_seq? }` (protocol v4+) — requests a delta (when `generation` matches and `since_seq >= compacted_seq`) or full Yjs snapshot for an authorized channel into the local channel disk cache.

**Server → Client:**
- `Ready { slices_granted, expires_at_ms }`
- `SnapshotBegin { slice, cursor, resumed? }` / `SnapshotChunk { slice, table, rows }` / `SnapshotEnd { slice, cursor, settled_request_ids? }` — with `resumed`, the rows continue the parts the client stored. Otherwise the snapshot starts over, even in the middle of another.
- `SnapshotPart { slice, position }` — everything sent so far for this snapshot is complete up to `position`. Only snapshots larger than `snapshot_part_bytes` have parts. Parts are read at different moments and all carry the first one's cursor, so the slice is consistent once the changes after that cursor have been applied. The client keeps parts apart from its tables until `SnapshotEnd`.
- `Tx { slice, cursor, tx_id, request_id?, ops }`
- `CaughtUp { slice, cursor }` — sent once per subscribe, after the snapshot or the backlog of missed `Tx` frames: everything the server had for `slice` when the client subscribed has now been sent. Only then does the client count the slice as synced. Later frames for `slice` are live.
- `ChannelSyncDigests { request_id, channels: [{ channel, generation, seq, bytes }], denied? }` (protocol v4+) — reply to `ChannelSyncCheck`. Clients wipe `denied` channels from local SQLite, inspect cached `(generation, seq)` for `channels` in a single read-only pass (0 write transactions on warm steady-state checks), and pull only missing or stale channels (at most 1 check and 1 pull in flight at a time).
- Binary frame `[0u32 LE][0x20][request_id: u32 LE][seq: i64 LE][flags: u8][channel_len: u16 LE][channel][generation_len: u16 LE][generation][payload]` (protocol v4+) — zero-copy response to `ChannelSyncPull` carrying raw Yjs v1 delta or full-snapshot bytes (`flags & 0x01` = full snapshot; empty delta payload for up-to-date responses). Check and pull errors use `ChannelError` with `meta.request_id`.
- `SliceRevoked { slice }` — access lost; the client drops local rows, cursor, pending optimistic ops, and slice-owned cached channels (via `__warpsync_channel_slices`, keeping any row or channel still owned by another active slice).
- `ResyncRequired { slice }` — client cursor fell behind outbox retention; the client requests a fresh snapshot.
- `Error { code, message }`

## 4. Subscription & Local Cache Semantics

Clients expose two subscription commands (`subscribe` and `unsubscribe`) plus explicit local cache reclamation (`evictSlice` or an optional `ttl`):

- **`subscribe(slice, opts?)`:** Adds `slice` to the active set and syncs from its stored cursor (or fetches a snapshot if none exists).
- **`unsubscribe(slice)`:** Stops live updates from the server but keeps local rows and the slice cursor on disk, so re-subscribing later catches up incrementally.
- **`evictSlice(slice)` / optional `ttl`:** Explicitly deletes local rows (not owned by another slice) and clears the stored cursor to reclaim disk space.

## 5. Authorization

- **Default (recommended):** Clients present an **identity-only JWT (`{ sub, exp }`)** in `Hello`. On `Subscribe`, `warpsync-server` runs the configured per-prefix or exact `slice_auth_sql` check (`SELECT EXISTS (...)`) against Postgres and caches the decision in a bounded TTL auth cache (`auth_cache_ttl_secs`, `auth_cache_max_entries`).
- **Immediate revocation:** Calling `POST /internal/revoke` supports `{ "slice" }` (all clients), `{ "slice", "client_id" }` (one client), `{ "slice", "subject" }` (one user across all their connections, invalidating only `(slice, subject)` in the auth cache), `{ "subject" }` (invalidate the user's auth cache, detach channels, revoke subscribed slices, send `Error { code: "session_revoked" }`, and close all of their sockets), and `{ "client_id" }` (disconnect one connection).
- **Stateless capability JWTs:** Tokens carrying `{ sub, slices, exp }` are also supported when you prefer granting the allowed slice list at token-mint time without DB auth queries.

## 6. Storage Adapter & Postgres Capture

All server database access sits behind the DB-agnostic `ChangeSource` / `AsyncChangeSource` trait:
- `read_changes(slice, after_cursor, limit)` → committed transactions strictly after `after_cursor`, or `CursorExpired`
- `read_snapshot(slice)` → `(cursor, rows)` from a consistent point-in-time read
- `read_snapshot_part(slice, position?)` → one part of a large snapshot and the position of the next. Without its own implementation, a source sends every snapshot whole
- `tail_committed(after_watermark, limit)` → newly committed transactions for live WebSocket fan-out

### Postgres Capture & ACID Guarantees

- **Managed statement-level triggers (default for Postgres):** `apply_capture_triggers` installs versioned, hash-tracked statement-level triggers on synced tables (checked at startup with `verify_capture_triggers`, tracked in `sync_trigger_meta`). Triggers capture inserts, updates, deletes, slice moves (`delete` old slice + `upsert` new slice), and `filter_sql` predicate transitions automatically into `sync_outbox(xid, slice, ops, request_id)` and `sync_settled_requests(slice, request_id, xid)`.
- **PgBouncer-safe request attribution:** Application transactions tag optimistic writes with `SET LOCAL warpsync.request_id` (`withRequestId` / `setRequestId` in `@warpsync/server-sdk`), and can mute triggers during bulk backfills with `SET LOCAL warpsync.suppress_outbox = '1'` (`suppressOutbox`).
- **Wakeups:** Triggers call `pg_notify('warpsync_wakeup', '')` when `notify_on_write` is enabled, waking `LISTEN warpsync_wakeup` on `warpsync-server`. High-concurrency write clusters can disable `notify_on_write` and rely on `POST /internal/wakeup` or the fallback poll.
- **Explicit writes:** Non-Postgres backends or services that prefer manual outbox writes can call `write_tx` (`writeSyncOutbox` / `TxOutboxCollector`) inside their transaction.
- **Commit-order safety (`write_seq` + `published_seq`):** Capture triggers record a monotonic `write_seq` per statement (updated on conflict), and outbox publication assigns monotonic `published_seq` cursors to MVCC-visible `published_seq IS NULL` rows ordered by `MAX(write_seq)`. Out-of-order commits are never skipped, same-row concurrent updates always replay in Postgres's true commit order, and long-running open transactions never head-of-line block unrelated commits.

## 7. Table & Column Projection

WarpSync splits projection cleanly between server and client so each side does one job:

- **Server projection (`TableConfig`):** Runs in Postgres during snapshots and capture triggers before bytes hit the wire.
  - `table`: physical Postgres table name.
  - `target_table` (optional): logical table name emitted on the wire (defaults to `table`). Use it both for table renames and vertical splits (for example projecting `items` into `items` metadata and `itemContents` payloads).
  - `columns`: list of columns to emit.
  - `column_expressions` (optional): per-column SQL expressions keyed by column name (for example truncating a preview column with `substring("body", 1, 500)`).
- **Client projection (`TableDef` / `ColumnDef`):** Runs when writing rows into local SQLite.
  - `TableDef.name`: local SQLite table name, matching the server's effective `target_table` 1:1.
  - `ColumnDef.source_name` (optional): maps a wire column name to a different local SQLite column name (for example `snake_case` → `camelCase`).
  - `ColumnDef.col_type`: typed SQLite storage (`Text`, `Integer`, `Real`, `Boolean`, `Json`, `Blob`), with automatic ISO-8601 `timestamptz` → epoch-millisecond coercion for `Real` and `Integer` columns.

## 8. Local SQLite Client

- **Raw typed tables:** Synced rows live directly in declared typed SQLite tables (`TEXT`, `INTEGER`, `REAL`, `BOOLEAN`, `JSON_TEXT`, `BLOB`) with secondary indexes. `apply_schema_sliced` migrates schemas safely without losing unaffected slices.
- **Column aliasing:** Columns accept an optional `source_name` so local SQLite column names can differ from wire names while table names match the server's `target_table` 1:1.
- **Co-located local tables & FTS5:** `execute_local` runs caller SQL inside the same SQLite database behind a SQLite authorizer that blocks direct writes to synced tables, `_sync_*` metadata, and `__warpsync_*` internal tables (plus `idx_sync_*` / `idx_warpsync_*` reserved indexes) while allowing local tables, caches, and FTS5 indexes.
- **Native channel disk cache & client-driven Yjs channel sync:** Binary channel snapshots (such as Yjs document states) are stored in `__warpsync_channel_cache` (with `seq` tracking) and optional multi-slice ownership in `__warpsync_channel_slices`, under a configurable LRU byte budget (`channel_cache_max_bytes`, default 128 MiB; `0` disables caching) and `PRAGMA secure_delete = FAST`. Protocol v4 clients call `sync_channels(channels, slice?)` to check digests and pull missing/stale Yjs docs into SQLite off the WebSocket loop, merge via `yrs` (preserving offline edits across both delta and full-snapshot pulls), skip unchanged docs with 0 write transactions on warm checks, wipe denied channels immediately, and atomically purge slice-owned channels on `SliceRevoked`, `evict_slice`, or terminal access errors.
- **Reactive updates:** Applications can watch specific queries or subscribe to batched dirty-table notifications via `subscribe_tables`.

## 9. Optimistic Overlay (Zero-Style)

1. The client stores `request_id`, `slice`, and local ops in `_sync_pending`, backs up overwritten base rows in `_sync_base_backup`, and overlays them directly on the typed tables.
2. When the committed server transaction carrying `request_id` arrives (or a snapshot lists `request_id` in `settled_request_ids`), the client applies authoritative rows, removes `_sync_pending[request_id]`, and rebases remaining in-flight mutations in one atomic SQLite transaction.
3. On permanent server rejection, the client removes `_sync_pending[request_id]` and rolls back its overlay cleanly.

### Send Queue

Every pending mutation is also an item in a durable send queue. `_sync_pending` keeps, with each mutation, an optional application `payload`, the values the user saw for the fields each op changes (`before`), and whether the application's server has accepted it.

- **Pull, then report.** The application takes the next mutation (`next_mutation`; `onSend` in Node), sends it to its own API, and reports `Accepted`, `Rejected` or `Retry` (`complete_mutation`). The sync server never sees writes.
- **Only caught-up slices.** A mutation is handed out only while its slice is connected and has received `CaughtUp` on this connection, so the application sends it knowing the latest server state. With it comes `current`: the server's values for the same fields as `before`, or nothing when an earlier pending mutation touches the same row.
- **In order, one at a time.** Mutations come out oldest first, and the next waits for the report on the previous. A slice that is not caught up is skipped, so it never blocks other slices.
- **At least once.** `Accepted` is recorded durably and the mutation is not handed out again; it stays overlaid until step 2 above settles it. `Rejected` runs step 3. `Retry` hands it out again after a delay that doubles from 0.5 s to 30 s. A mutation handed out but never reported on, because the process died, is handed out again, so the application's API should treat a repeated `request_id` as already done.
- **Conflicts are the application's call.** WarpSync supplies `before` and `current`; the application's API decides, for example with a compare-and-set `UPDATE ... WHERE col = $before`.

## 10. Verification

- **Deterministic Simulation Testing (`crates/warpsync-sim`):** Seeded fuzzer driving both `ClientEngine` and disk-backed `SqliteClientStore` across out-of-order commits, WebSocket drops, frame duplicates, outbox truncation, shared-row slice moves, slice revocations, explicit evictions, disk restarts, and optimistic collisions/rejections.
- **Real Postgres MVCC & E2E Tests (`crates/warpsync-postgres`, `crates/warpsync-server`):** Concurrent multi-connection Postgres 18 tests exercising same-row `READ COMMITTED` contention, `REPEATABLE READ` snapshots, capture triggers, pruning, and async `Subscribe` vs. `/internal/revoke` races.

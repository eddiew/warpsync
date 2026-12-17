# WarpSync Benchmarks

Head-to-head measurements comparing **WarpSync `v0.3.2`**, **PowerSync `1.31.1` (raw typed SQLite tables and default JSON views)**, and **Raw Postgres 18** (with simulated ~5 ms client↔server network RTT, plus loopback), alongside WarpSync's standalone Rust micro-benchmarks (`warpsync-bench`).

## Environment

- **Machine:** Apple M1 Pro (10 cores, 32 GiB RAM), macOS (`darwin arm64`)
- **Database:** PostgreSQL 18 (`synchronous_commit = on`, `wal_level = logical`) in Docker
- **WarpSync:** `warpsync-server v0.3.2` (`linux-arm64` in Docker, same Compose bridge network as PowerSync) + `@warpsync/node v0.3.2` (`darwin-arm64` N-API with direct WAL SQLite reader)
- **PowerSync:** `journeyapps/powersync-service:1.31.1` + Postgres 18 bucket storage + `@powersync/node 1.4.1` (`better-sqlite3`, `throttleMs: 0` on live `watch()`). Tested in both **raw typed SQLite table mode** (`Schema.withRawTables` with identical `CREATE TABLE tasks` and composite indexes) and **default view mode**.
- **Network simulation:** Local TCP proxy injecting ~5 ms client↔server RTT (measured `SELECT 1` p50: `5.7–6.6 ms`, min `5.3 ms`) between the client process and Postgres / WarpSync / PowerSync. Local SQLite reads on WarpSync and PowerSync incur 0 ms network latency.
- **Node:** v24.3.0
- **Workload:** Realistic `tasks` table (11 columns including `JSONB` `meta`, `BOOLEAN` `done`, `BIGINT` `updated_at`, `DOUBLE PRECISION` `sort_order`) with 2 composite secondary indexes: `(workspace_id, status, sort_order)` and `(workspace_id, owner_id, status)`. Results in Sections 1–3 are the **median of 3 full benchmark runs**.

---

## 1. End-to-End Live Replication Latency (`PG COMMIT → Reactive JS Callback`)

5 warmup + 30 sequential ACID commits on Postgres 18 (`watch()` with `throttleMs: 0` on PowerSync raw tables, `subscribeQuery()` on WarpSync).

| Engine | ~5 ms client↔server RTT (p50) | Loopback 0 ms (p50) |
| --- | ---: | ---: |
| **WarpSync `v0.3.2`** (`NOTIFY → WS → SQLite`) | **3.10 ms** | **0.55 ms** |
| **PowerSync `1.31.1`** (raw tables, `WAL → stream → SQLite`) | 18.53 ms | 15.27 ms |
| **Raw Postgres 18** | — *(no client live sync)* | — |

**Takeaway:** Over a ~5 ms client↔server link, WarpSync delivers committed changes **6.0× faster** than PowerSync raw tables (`3.10 ms` vs `18.53 ms`). On loopback, pure engine latency is **0.55 ms** vs **15.27 ms** (**27.8× faster**).

---

## 2. Cold Initial Sync & Client Disk Size (5,000 rows, 3 trials per run)

5,000 identical rows in `tasks` for one workspace, streamed over the ~5 ms link and persisted into a fresh local SQLite database with both composite indexes. Client disk size is the full checkpointed `.sqlite` file (`PRAGMA wal_checkpoint(TRUNCATE)`), including all sync metadata tables (`_sync_slice_rows`, `_sync_cursors`, etc. on WarpSync; `ps_oplog`, `ps_buckets`, etc. on PowerSync).

| Engine | Cold Sync ~5 ms RTT (p50) | Cold Sync Loopback (p50) | Client Disk Size (5k rows) |
| --- | ---: | ---: | ---: |
| **WarpSync `v0.3.2`** (`connect` + `waitSynced` → typed SQLite) | **80.2 ms** | **66.4 ms** | **1,980 KiB** *(1.10× PG table)* |
| **PowerSync `1.31.1` (raw tables)** (`init` + `connect` + `waitForFirstSync`) | 273.7 ms | 275.1 ms *(154 ms sync-only)* | 4,512 KiB *(2.28× WarpSync)* |
| **PowerSync `1.31.1` (default views)** (`init` + `connect` + `waitForFirstSync`) | — | 261.9 ms | 5,388 KiB *(2.72× WarpSync)* |
| **Raw Postgres 18** *(server reference)* | — *(no local sync; raw `SELECT *` into RAM: 19.5 ms / 14.5 ms loopback)* | — | 1,808 KiB *(server `pg_total_relation_size`)* |

**Takeaway:**
- **Cold sync:** WarpSync hydrates and indexes 5,000 rows into local SQLite **3.4×–4.1× faster** than PowerSync raw tables (`80.2 ms` vs `273.7 ms`). Raw Postgres has no local sync; a plain `SELECT *` into memory takes `19.5 ms` over the 5 ms link as a wire-transfer floor.
- **Client disk size:** WarpSync's entire client SQLite file (`1,980 KiB`, including `_sync_slice_rows` and sync metadata) is `1.10×` the raw Postgres table (`1,808 KiB`) and **2.28× smaller** than PowerSync raw tables (`4,512 KiB`), because SQLite packs rows tighter than Postgres's 24-byte MVCC tuple header while PowerSync still stores `ps_oplog` and `ps_buckets` alongside raw tables.

---

## 2b. Server Footprint: Disk Size & Sync Server RAM (5,000 rows + 30 live writes, median of 3 runs)

Measured on the same Docker Compose stack after syncing 5,000 rows and committing 30 live updates. Server disk size sums `pg_total_relation_size` across all non-catalog tables (`tasks` + WarpSync outbox/meta tables in `bench`, and `powersync.*` bucket tables in `powersync_storage`). RAM is Docker cgroup working set (`docker stats`).

| Stack | Total Server Disk (PG + sync) | Sync Disk Overhead | Sync Server RAM (excl. app PG) |
| --- | ---: | ---: | ---: |
| **Postgres only** (`tasks` + 2 indexes) | 1,808 KiB | — | — *(app PG: 54.5 MiB)* |
| **PG + WarpSync `v0.3.2`** (`tasks` + outbox/meta) | **1,920 KiB** *(1.06× PG)* | **+112 KiB** | **6.5 MiB** *(Rust server)* |
| **PG + PowerSync `1.31.1`** (`tasks` + bucket DB) | 8,512 KiB *(4.71× PG)* | +6,704 KiB | 389 MiB *(320.5 MiB service + 68.5 MiB bucket DB)* |

**Takeaway:**
- **Server disk:** Both WarpSync (`1,920 KiB`) and PowerSync (`8,512 KiB`) totals include the `1,808 KiB` Postgres `tasks` table. WarpSync adds only `+112 KiB` (+6%) in steady state because it never stores a second copy of your slices on the server — cold sync reads your Postgres tables directly, and `sync_outbox` holds only recent unpruned deltas (`48 KiB` for 30 writes + `64 KiB` metadata). PowerSync permanently duplicates the synced dataset into `powersync.current_data` (`3,336 KiB`) and `powersync.bucket_data` (`3,008 KiB`) plus metadata (`360 KiB`), for **4.4× more total server disk**. (During a write burst, WarpSync's `sync_outbox` temporarily holds deltas up to its configured retention window before pruning.)
- **Sync server RAM:** WarpSync's Rust binary uses **6.5 MiB** vs **389 MiB** for PowerSync (`320.5 MiB` sync service + `68.5 MiB` bucket-storage Postgres) — **60× less RAM** (49× comparing the sync service container alone).

---

## 3. Query Latency on 5,000 rows

- **Q1 (Indexed top-50 board column, 1,000 iters local / 80 iters 5 ms RTT):** `SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50`
- **Q2 (5,000-row aggregation, 500 iters local / 80 iters 5 ms RTT):** `SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status`

Both WarpSync and PowerSync raw tables use the exact same SQLite query plan (`SEARCH tasks USING INDEX idx_tasks_ws_status_sort`).

| Engine | Q1 p50 | Q2 p50 |
| --- | ---: | ---: |
| **WarpSync `v0.3.2`** (`@warpsync/node` direct WAL N-API, local) | **62.6 µs** | **943 µs** |
| **PowerSync `1.31.1` (raw tables)** (`@powersync/node 1.4.1`, local) | 138.6 µs | 1,123 µs |
| **PowerSync `1.31.1` (default views)** (`@powersync/node 1.4.1`, local) | 192.0 µs | 4,117 µs |
| **Raw Postgres 18** (~5 ms client↔server RTT) | 6,027 µs (6.03 ms) | 7,792 µs (7.79 ms) |
| **Raw Postgres 18** (loopback TCP, 0 ms) | 574.5 µs | 1,386 µs |
| *Direct `better-sqlite3` diagnostic* — WarpSync file | *34.0 µs* | *846 µs* |
| *Direct `better-sqlite3` diagnostic* — PowerSync raw-table file | *31.7 µs* | *852 µs* |
| *Direct `better-sqlite3` diagnostic* — PowerSync default-view file | *76.9 µs* | *3,576 µs* |

**Takeaway:**
- **Local-first vs cloud Postgres (~5 ms RTT):** WarpSync runs Q1 **96× faster** (`62.6 µs` vs `6.03 ms`) and Q2 **8.3× faster** (`0.94 ms` vs `7.79 ms`).
- **Apples-to-apples vs PowerSync raw tables:** Direct SQLite execution is virtually identical (`34 µs` vs `32 µs` on Q1, `846 µs` vs `852 µs` on Q2). Through each Node SDK, WarpSync's direct WAL N-API reader is **2.2× faster** on Q1 (`62.6 µs` vs `138.6 µs`) and **1.2× faster** on Q2 (`943 µs` vs `1,123 µs`). PowerSync raw tables improve PowerSync's own Q2 aggregation by **3.7×** over default JSON views (`1.12 ms` vs `4.12 ms`).

---

## 4. Server Write Overhead vs Raw Postgres (200 sequential ACID commits, `synchronous_commit = on`)

This measures the exact Postgres write cost of maintaining WarpSync's transactional outbox compared to Raw Postgres and PowerSync's logical replication publication.

| Write Path | p50 | p95 | p99 | Throughput | Delta vs Raw PG (no slot) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **1A. Raw Postgres 18** (no replication slot) | 0.469 ms | 0.817 ms | 0.996 ms | 1,890 tx/s | baseline |
| **1A'. Raw Postgres 18** (alongside active stack) | 0.668 ms | 1.655 ms | 3.150 ms | 1,194 tx/s | +0.199 ms |
| **1B. Postgres + PowerSync publication** (`wal_level=logical`) | 0.617 ms | 1.467 ms | 2.908 ms | 1,293 tx/s | +0.149 ms (+32%) |
| **1C. Postgres + WarpSync outbox (single writable CTE)** | **0.927 ms** | **1.384 ms** | **2.070 ms** | **1,008 tx/s** | **+0.459 ms (+98%)** |
| **1C'. Postgres + WarpSync outbox (3-stmt `BEGIN..COMMIT`)** | 2.411 ms | 4.663 ms | 5.739 ms | 372 tx/s | +1.943 ms (+415%) |

**Candid trade-off:**
- PowerSync decodes Postgres WAL asynchronously off the commit path, so its synchronous Postgres write overhead is near zero — in exchange for requiring logical replication slots, a separate bucket-storage database (MongoDB or Postgres), 2.28× larger client storage (even in raw-table mode), and `15.3–18.5 ms` live latency.
- WarpSync writes `sync_outbox` + `sync_settled_requests` synchronously inside the application transaction, adding **`~0.26–0.46 ms`** per commit when batched into a single writable CTE (`0.927 ms` vs `0.469–0.668 ms` Raw PG). Batching into a single writable CTE saves `~1.5 ms` per commit compared to 3 separate round-trip statements inside `BEGIN..COMMIT`.

---

## 5. Built-in Zero-Style Optimistic Overlay (WarpSync, 50 timed cycles)

| Operation | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Local `mutateOptimistic` → reactive JS callback (`v0.3.2`) | **0.083 ms** | 0.150 ms | **0.226 ms** |
| Server PG commit → WebSocket → atomic `request_id` reconcile | **1.186 ms** | 2.037 ms | **2.257 ms** |

PowerSync does not include a built-in optimistic overlay; applications must maintain a separate client-side overlay (or local CRUD triggers on raw tables) on top of synced data.

---

## 6. Optimization Progression (Profiled with macOS `sample`, 100% Safe Rust)

### Profiled Round 3 Wins (Node N-API + Cold Sync Pipeline)
CPU sampling with `/usr/bin/sample` identified three exact bottlenecks outside SQLite:
1. **Server double JSON round-trip:** Postgres `to_jsonb(sub)` JSON bytes were parsed into `serde_json::Value` → `BTreeMap` → cloned into chunks → re-serialized back to JSON. Streaming `to_jsonb(sub)::text` verbatim into `OutboundFrame::RawJson` eliminated ~150k allocations per 5k-row snapshot.
2. **Client `#[serde(tag = "type")]` buffering:** `serde::__private::de::ContentVisitor` double-buffered every 500-row `SnapshotChunk`. Leading-`"type"` dispatch (`deserialize_server_frame`) + batched `SnapshotChunk` actor handoff removed `Content` buffering and per-chunk actor stalls.
3. **N-API query hops & double JSON AST:** Opening a lock-free WAL read-only `rusqlite::Connection` directly in `warpsync-napi` and constructing V8 objects directly from `ValueRef` (with pre-allocated V8 `JsString` property keys) cut `client.query()` in half.

| Benchmark | Pre-Profile | Post-Profile | Speedup |
| --- | ---: | ---: | ---: |
| `@warpsync/node` Q1 indexed top-50 (p50) | 135.5 µs | **65.2 µs** | **2.08x faster** |
| Cold initial sync (5,000 rows, p50) | 72.44 ms | **51.43 ms** | **1.41x faster (-29%)** |
| `@warpsync/node` Q2 5k `GROUP BY` (p50) | 969.5 µs | **904.8 µs** | **-6.7%** |
| Optimistic write → JS callback (p99) | 6.82 ms | **0.373 ms** | **18.3x tighter p99** |

### Rust Core Micro-Benchmarks (`cargo run --release -p warpsync-bench`)

| Benchmark | Phase 4 Baseline | After Round 1 (`prepare_cached` + `Arc<str>`) | After Round 2 (raw-cell diff, cold bulk, single-RTT CTEs) | Total Gain |
| --- | ---: | ---: | ---: | ---: |
| Cold snapshot ingest (10,000 typed rows → WAL SQLite) | 77.41 ms (129k rows/s) | 42.76 ms (234k rows/s) | **30.12 ms (332,048 rows/s)** | **2.57x faster** |
| Live delta apply + 10 reactive SQL queries (1,000 Txs) | 265.89 ms, p50 263 µs (3,761 tx/s) | 216.54 ms, p50 220 µs (4,618 tx/s) | **188.06 ms, p50 183 µs (5,317 tx/s)** | **1.41x faster** |
| Optimistic mutate (10k WAL DB) | p50 82.6 µs (9,332 ops/s) | p50 69.5 µs (10,763 ops/s) | **p50 63.8 µs (12,234 ops/s)** | **1.31x throughput** |
| Atomic reconcile (10k WAL DB) | p50 98.9 µs, p99 1,941 µs (7,892 ops/s) | p50 83.0 µs (9,189 ops/s) | **p50 29.8 µs, p99 174 µs (22,342 ops/s)** | **3.3x p50 / 11x p99** |
| Reject rollback (10k WAL DB) | p50 78.6 µs (10,894 ops/s) | p50 67.9 µs (13,446 ops/s) | **p50 58.0 µs (13,248 ops/s)** | **1.35x p50** |
| E2E PG 18.6 commit → WS → WAL SQLite → Sub | p50 1.01 ms (891 tx/s) | p50 0.94 ms | **p50 0.59 ms, p99 1.49 ms (1,303 tx/s)** | **1.71x faster** |
| 1,000-client `Arc<str>` zero-copy broadcast fan-out | — | 0.94 ms for 10,000 frames (~10.6M frames/s) | 0.94 ms (~10.6M frames/s) | `Arc::ptr_eq` verified |

---

## 7. Multiplexed Binary Channels & Yjs Rooms (`cargo run --release -p warpsync-bench -- --channels`)

Measured in release mode on the same PostgreSQL 18.6 / Apple M1 Pro setup, with zero regression on the relational SQL benchmarks above:

| Benchmark | p50 | p95 | p99 | Throughput / I/O |
| --- | ---: | ---: | ---: | ---: |
| Ephemeral zero-copy fan-out (100 peers, 128 B) | **2.3 µs** | 2.8 µs | 2.8 µs | 419k bcast/s (**41.5M deliveries/s**) |
| Ephemeral zero-copy fan-out (1,000 peers, 128 B) | **17.1 µs** | 19.5 µs | 19.6 µs | 59.8k bcast/s (**59.8M deliveries/s**) |
| `YjsModule` live typing (55 KiB `yrs::Doc`, 10 peers) | **1.0 µs** | 1.4 µs | 1.6 µs | **921k updates/s** |
| `YjsModule` `SyncStep1` warm diff (10 updates behind) | **5.2 µs** | 5.7 µs | 6.0 µs | 191k syncs/s |
| `YjsModule` `SyncStep1` cold full snapshot (55 KiB) | **51.0 µs** | 54.8 µs | 56.0 µs | 19.3k syncs/s |
| E2E WebSocket ephemeral relay (`Client A → Server → Client B`) | **57.3 µs** | 130.8 µs | 142.5 µs | 13.3k msg/s (min 40.3 µs) |
| E2E WebSocket Yjs update RTT (`Client A → Server → Client B`) | **60.9 µs** | 78.2 µs | 97.7 µs | 16.1k updates/s (burst: **428k upd/s**) |
| Postgres 18 Yjs flush: full-blob rewrite (522 KiB × 200) | 1.56 ms | 1.71 ms | 1.93 ms | 317.9 ms total, **98.04 MiB written** |
| Postgres 18 Yjs flush: WarpSync append-only CTE + 4 compactions | **138.5 µs** | 196.8 µs | 447.4 µs | 38.5 ms total, **1.98 MiB written (49.6x less I/O)** |

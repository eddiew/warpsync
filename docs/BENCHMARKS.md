# WarpSync Benchmarks

Real head-to-head measurements comparing **Raw Postgres 18**, **WarpSync**, and **PowerSync 1.29.1**, plus WarpSync's standalone Rust micro-benchmarks (`warpsync-bench`).

## Environment

- **Machine:** Apple M1 Pro (10 cores, 32 GiB RAM), macOS (`darwin arm64`)
- **Database:** PostgreSQL 18.6 (`synchronous_commit = on`, `wal_level = logical`)
- **WarpSync:** Release binaries (`warpsync-server` + `@warpsync/node` N-API v2 `libwarpsync_napi.dylib`) with zero-parse raw JSON snapshot streaming, zero-`Content` wire deserialization, direct WAL read-only SQLite N-API queries, and `prepare_cached`
- **PowerSync:** `journeyapps/powersync-service:1.29.1` + Postgres 18 bucket storage + `@powersync/node` 1.0.1 (`better-sqlite3`, `throttleMs: 0` on live watch)
- **Node:** v24.3.0
- **Workload:** Realistic `tasks` table (11 columns including `JSONB` `meta`, `BOOLEAN` `done`, `BIGINT` `updated_at`, `DOUBLE PRECISION` `sort_order`) with 2 composite secondary indexes: `(workspace_id, status, sort_order)` and `(workspace_id, owner_id, status)`.
- **Reproduce:**
  ```bash
  cargo build --release -p warpsync-server --bin warpsync-server && cargo build --release -p warpsync-napi
  node benchmarks/vs-powersync/run.mjs
  ```

---

## 1. End-to-End Live Replication Latency (`PG COMMIT → Reactive JS Callback`)

5 warmup + 30 sequential ACID commits on Postgres 18. Measured from `COMMIT` completion to the client's reactive query callback firing with the updated row (`watch()` with `throttleMs: 0` on PowerSync, `subscribeQuery()` on WarpSync).

| Engine | p50 | p95 | p99 | Min | Max |
| --- | ---: | ---: | ---: | ---: | ---: |
| **WarpSync** (PG outbox → `/internal/wakeup` → WS → WAL SQLite) | **1.06 ms** | **1.44 ms** | **1.48 ms** | 0.89 ms | 1.48 ms |
| **PowerSync 1.29.1** (PG logical WAL → storage → stream → SQLite) | 13.86 ms | 17.47 ms | 17.61 ms | 11.20 ms | 17.61 ms |

**Takeaway:** WarpSync delivers live Postgres commits to client reactive queries **13.1x faster at p50** (`11.9x` faster at p99).

---

## 2. Cold Initial Sync & Local Disk Footprint (5,000 rows, 3 trials)

5,000 identical rows in `tasks` for one workspace, synced into a fresh SQLite file on disk (disk size measured after `PRAGMA wal_checkpoint(TRUNCATE)`).

| Engine | Cold Sync (p50) | Trials | Local Disk Size (5k rows) |
| --- | ---: | --- | ---: |
| **Raw Postgres 18** (`SELECT *` over loopback TCP) | 11.07 ms | 10.7, 11.1, 11.1 ms | 1,808 KiB (PG relation + indexes) |
| **WarpSync** (`connect` + `waitSynced` → typed WAL SQLite) | **51.43 ms** | 51.4, 51.4, 53.3 ms | **1,980 KiB** (1.10x Postgres) |
| **PowerSync 1.29.1** (`init` 93.1 ms + `connect`/`waitForFirstSync` 142.4 ms) | 233.53 ms | 225.2, 233.5, 238.6 ms | 5,388 KiB (2.72x WarpSync) |

**Takeaway:** WarpSync cold-syncs **4.54x faster** than PowerSync and stores **2.72x less data on disk** because rows live directly in typed SQLite tables rather than duplicated across `ps_data` JSON blobs, `ps_oplog`, and `ps_buckets`.

---

## 3. Local SQL Query Latency on 5,000 rows

- **Q1 (Indexed top-50 board column, 1,000 iters):** `SELECT id, title, status, priority, sort_order, done FROM tasks WHERE workspace_id = ? AND status = ? ORDER BY sort_order ASC LIMIT 50`
- **Q2 (5,000-row aggregation, 500 iters):** `SELECT status, COUNT(*) AS cnt, SUM(priority) AS total_prio FROM tasks WHERE workspace_id = ? GROUP BY status`

| Engine | Q1 p50 | Q1 p99 | Q2 p50 | Q2 p99 |
| --- | ---: | ---: | ---: | ---: |
| **Raw Postgres 18** (loopback TCP) | 454.8 µs | 871.0 µs | 1,226.3 µs | 4,609.5 µs |
| **WarpSync** (`@warpsync/node` direct WAL N-API) | **65.2 µs** | **104.5 µs** | **904.8 µs** | **1,102.0 µs** |
| **PowerSync 1.29.1** (`@powersync/node`) | 156.4 µs | 319.6 µs | 3,709.6 µs | 4,289.5 µs |
| *Direct SQLite diagnostic (in-process `better-sqlite3`)* — WarpSync file | *33.0 µs* | *51.2 µs* | *814.3 µs* | *998.0 µs* |
| *Direct SQLite diagnostic (in-process `better-sqlite3`)* — PowerSync file | *75.3 µs* | *137.2 µs* | *3,390.9 µs* | *3,632.3 µs* |

**Takeaway:**
- On **Q1** (indexed top-50 board query), WarpSync is **2.40x faster** than PowerSync (`65.2 µs` vs `156.4 µs`) and **7.0x faster** than Raw Postgres (`454.8 µs`).
- On **Q2** (5,000-row `GROUP BY` aggregation), WarpSync's typed SQLite columns are **4.10x faster** than PowerSync's JSON-backed `ps_data` views (`904.8 µs` vs `3,709.6 µs`) and **1.36x faster** than Raw Postgres over loopback (`1,226.3 µs`).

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
- PowerSync decodes Postgres WAL asynchronously off the commit path, so its synchronous Postgres write overhead is near zero — in exchange for requiring logical replication slots, a separate bucket-storage database (MongoDB or Postgres), daily compaction jobs, 2.7x larger client storage, 4.1x slower aggregations, and `13.9 ms` end-to-end live latency.
- WarpSync writes `sync_outbox` + `sync_settled_requests` synchronously inside the application transaction, adding **`~0.26–0.46 ms`** per commit when batched into a single writable CTE (`0.927 ms` vs `0.469–0.668 ms` Raw PG). Batching into a single writable CTE saves `~1.5 ms` per commit compared to 3 separate round-trip statements inside `BEGIN..COMMIT`.

---

## 5. Built-in Zero-Style Optimistic Overlay (WarpSync, 50 timed cycles)

| Operation | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Local `mutateOptimistic` → reactive JS callback | **0.182 ms** | 0.351 ms | **0.373 ms** |
| Server PG commit → WebSocket → atomic `request_id` reconcile | **1.186 ms** | 2.037 ms | **2.257 ms** |

PowerSync does not include a built-in optimistic overlay; applications must maintain a separate client-side overlay table and `UNION ALL` views on top of PowerSync's read-only views.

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

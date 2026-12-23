//! WarpSync Phase 4 Performance Benchmark Suite.
//!
//! Measures real latency percentiles (p50, p95, p99) and throughput across four end-to-end workloads:
//! 1. Cold Snapshot Ingest (10,000 typed rows into WAL SQLite + indexed query latency)
//! 2. Live Delta Apply + 10 Concurrent Reactive SQL Queries (1,000 `Tx`s)
//! 3. Zero-Style Optimistic Overlay + Atomic Reconcile (1,000 cycles + 200 rollbacks)
//! 4. End-to-End Live Pipeline (Postgres 18 -> `warpsync-server` WS -> `WarpSyncClient` WAL SQLite -> `QuerySubscription`)

mod channels_bench;

use deadpool_postgres::{Config as PgPoolConfig, Pool, Runtime};
use serde_json::json;
use std::error::Error;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc::Receiver;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use warpsync_client::{StaticTokenProvider, WarpSyncClient, WarpSyncClientConfig};
use warpsync_postgres::{
    apply_capture_triggers_with_options, migrate_pool, write_tx, PostgresChangeSource,
    SnapshotSchema, TableSnapshotSpec, TriggerOptions,
};
use warpsync_protocol::{
    BoxFuture, CommittedTx, RequestId, RowMap, RowOp, ServerFrame, SliceId,
};
use warpsync_server::{
    build_router, AsyncSyncHub, AuthError, CachedSliceAuthorizer, Hs256JwtAuth, HubConfig,
    HubMetricsSnapshot, ServerConfig, SliceAuthorizer,
};
use warpsync_sqlite::{
    ColumnDef, ColumnType, IndexDef, ReactiveSqliteClient, SchemaDef, SqlValue, SqliteClientStore,
    TableDef,
};

const JWT_SECRET: &str = "warpsync-bench-jwt-secret";
const INTERNAL_SECRET: &str = "warpsync-bench-internal-secret";
const STATUSES: [&str; 4] = ["todo", "in_progress", "review", "done"];
const TAGS: [&str; 4] = ["backend", "frontend", "infra", "perf"];

#[derive(Debug, Clone, Copy)]
struct BenchConfig {
    quick: bool,
    phase6: bool,
    channels: bool,
    // Benchmark 1
    b1_rows: usize,
    b1_chunk_size: usize,
    b1_query_iters: usize,
    // Benchmark 2
    b2_seed_tasks: usize,
    b2_seed_threads: usize,
    b2_tx_count: usize,
    // Benchmark 3
    b3_seed_rows: usize,
    b3_reconcile_cycles: usize,
    b3_rollback_cycles: usize,
    // Benchmark 4
    b4_warmup_commits: usize,
    b4_timed_commits: usize,
}

impl BenchConfig {
    fn full() -> Self {
        Self {
            quick: false,
            phase6: false,
            channels: false,
            b1_rows: 10_000,
            b1_chunk_size: 500,
            b1_query_iters: 1_000,
            b2_seed_tasks: 2_000,
            b2_seed_threads: 200,
            b2_tx_count: 1_000,
            b3_seed_rows: 10_000,
            b3_reconcile_cycles: 1_000,
            b3_rollback_cycles: 200,
            b4_warmup_commits: 5,
            b4_timed_commits: 50,
        }
    }

    fn quick() -> Self {
        Self {
            quick: true,
            phase6: false,
            channels: false,
            b1_rows: 2_000,
            b1_chunk_size: 500,
            b1_query_iters: 200,
            b2_seed_tasks: 500,
            b2_seed_threads: 50,
            b2_tx_count: 200,
            b3_seed_rows: 2_000,
            b3_reconcile_cycles: 200,
            b3_rollback_cycles: 50,
            b4_warmup_commits: 3,
            b4_timed_commits: 15,
        }
    }
}

#[derive(Debug, Clone)]
struct LatencyStats {
    sorted_ns: Vec<u128>,
    total_ns: u128,
}

impl LatencyStats {
    fn from_samples_ns(mut samples: Vec<u128>) -> Self {
        let total_ns: u128 = samples.iter().copied().sum();
        samples.sort_unstable();
        Self {
            sorted_ns: samples,
            total_ns,
        }
    }

    fn count(&self) -> usize {
        self.sorted_ns.len()
    }

    fn percentile_ns(&self, pct: f64) -> u128 {
        let len = self.sorted_ns.len();
        if len == 0 {
            return 0;
        }
        let idx = ((pct * len as f64).ceil() as usize)
            .saturating_sub(1)
            .min(len - 1);
        self.sorted_ns[idx]
    }

    fn p50_ns(&self) -> u128 {
        self.percentile_ns(0.50)
    }

    fn p95_ns(&self) -> u128 {
        self.percentile_ns(0.95)
    }

    fn p99_ns(&self) -> u128 {
        self.percentile_ns(0.99)
    }

    fn min_ns(&self) -> u128 {
        self.sorted_ns.first().copied().unwrap_or(0)
    }

    fn max_ns(&self) -> u128 {
        self.sorted_ns.last().copied().unwrap_or(0)
    }

    fn mean_ns(&self) -> f64 {
        if self.sorted_ns.is_empty() {
            0.0
        } else {
            self.total_ns as f64 / self.sorted_ns.len() as f64
        }
    }

    fn ops_per_sec(&self) -> f64 {
        if self.total_ns == 0 {
            0.0
        } else {
            (self.sorted_ns.len() as f64) / (self.total_ns as f64 / 1_000_000_000.0)
        }
    }

    fn total_ms(&self) -> f64 {
        self.total_ns as f64 / 1_000_000.0
    }
}

fn ns_to_us(ns: u128) -> f64 {
    ns as f64 / 1_000.0
}

fn ns_to_ms(ns: u128) -> f64 {
    ns as f64 / 1_000_000.0
}

fn fmt_us(ns: u128) -> String {
    format!("{:.1} us", ns_to_us(ns))
}

fn fmt_ms(ns: u128) -> String {
    format!("{:.2} ms", ns_to_ms(ns))
}

fn fmt_count(n: usize) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (idx, ch) in s.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

fn fmt_rate(rate: f64, unit: &str) -> String {
    if rate >= 1_000.0 {
        format!("{} {unit}", fmt_count(rate.round() as usize))
    } else {
        format!("{rate:.1} {unit}")
    }
}

fn fmt_short_count(n: usize) -> String {
    if n >= 1_000 && n.is_multiple_of(1_000) {
        format!("{}k", n / 1_000)
    } else {
        fmt_count(n)
    }
}

fn tasks_table_def() -> TableDef {
    TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("workspace_id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("status", ColumnType::Text, false),
            ColumnDef::new("priority", ColumnType::Integer, false),
            ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
            ColumnDef::new("meta", ColumnType::Json, true),
        ],
        vec![
            IndexDef::new(
                "idx_tasks_ws_status",
                vec!["workspace_id".into(), "status".into()],
                false,
            ),
            IndexDef::new("idx_tasks_priority", vec!["priority".into()], false),
        ],
    )
}

fn threads_table_def() -> TableDef {
    TableDef::new(
        "threads",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("workspace_id", ColumnType::Text, false),
            ColumnDef::new("subject", ColumnType::Text, false),
            ColumnDef::new("unread_count", ColumnType::Integer, false).with_default("0"),
            ColumnDef::new("archived", ColumnType::Boolean, false).with_default("0"),
        ],
        vec![IndexDef::new(
            "idx_threads_ws_archived",
            vec!["workspace_id".into(), "archived".into()],
            false,
        )],
    )
}

fn make_task_row(idx: usize) -> (String, RowMap) {
    let id = format!("task-{idx:05}");
    let ws = format!("ws-{}", idx % 4);
    let status = STATUSES[(idx / 4) % STATUSES.len()];
    let priority = ((idx / 16) % 10) as i64;
    let done = status == "done";
    let mut row = RowMap::new();
    row.insert("id".into(), json!(id));
    row.insert("workspace_id".into(), json!(ws));
    row.insert("title".into(), json!(format!("Sync task #{idx:05}")));
    row.insert("status".into(), json!(status));
    row.insert("priority".into(), json!(priority));
    row.insert("done".into(), json!(done));
    row.insert(
        "meta".into(),
        json!({
            "assignee": format!("user-{}", idx % 16),
            "estimate": (idx % 8) + 1,
            "tags": [TAGS[idx % TAGS.len()], "warpsync"],
            "rev": 0
        }),
    );
    (id, row)
}

fn make_thread_row(idx: usize) -> (String, RowMap) {
    let id = format!("thread-{idx:04}");
    let ws = format!("ws-{}", idx % 4);
    let unread = (idx % 15) as i64;
    let archived = idx.is_multiple_of(5);
    let mut row = RowMap::new();
    row.insert("id".into(), json!(id));
    row.insert("workspace_id".into(), json!(ws));
    row.insert("subject".into(), json!(format!("Thread subject #{idx:04}")));
    row.insert("unread_count".into(), json!(unread));
    row.insert("archived".into(), json!(archived));
    (id, row)
}

fn future_expiry_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
        + 3_600_000
}

fn seed_snapshot(
    store: &mut SqliteClientStore,
    slice: &SliceId,
    cursor: u64,
    task_count: usize,
    thread_count: usize,
    chunk_size: usize,
) -> Result<(), Box<dyn Error>> {
    store.apply_frame(ServerFrame::Ready {
        slices_granted: vec![slice.clone()],
        expires_at_ms: future_expiry_ms(),
    })?;
    store.apply_frame(ServerFrame::SnapshotBegin {
        slice: slice.clone(),
        cursor,
        resumed: false,
    })?;

    let tasks: Vec<(String, RowMap)> = (0..task_count).map(make_task_row).collect();
    for chunk in tasks.chunks(chunk_size) {
        store.apply_frame(ServerFrame::SnapshotChunk {
            slice: slice.clone(),
            table: "tasks".into(),
            rows: chunk.to_vec(),
        })?;
    }

    if thread_count > 0 {
        let threads: Vec<(String, RowMap)> = (0..thread_count).map(make_thread_row).collect();
        for chunk in threads.chunks(chunk_size) {
            store.apply_frame(ServerFrame::SnapshotChunk {
                slice: slice.clone(),
                table: "threads".into(),
                rows: chunk.to_vec(),
            })?;
        }
    }

    store.apply_frame(ServerFrame::SnapshotEnd {
        slice: slice.clone(),
        cursor,
        settled_request_ids: Vec::new(),
    })?;
    Ok(())
}

// ============================================================================
// Benchmark 1: Cold Snapshot Ingest + Post-Snapshot Indexed Query Latency
// ============================================================================

struct Bench1Report {
    rows: usize,
    chunks: usize,
    ingest_ms: f64,
    rows_per_sec: f64,
    query_stats: LatencyStats,
}

fn run_bench_1(cfg: &BenchConfig) -> Result<Bench1Report, Box<dyn Error>> {
    let dir = TempDir::new()?;
    let db_path = dir.path().join("bench1_snapshot.db");
    let schema = SchemaDef::new(vec![tasks_table_def()]);
    let mut store = SqliteClientStore::open(&db_path, schema)?;

    let slice = SliceId::new("workspace:bench1");
    store.apply_frame(ServerFrame::Ready {
        slices_granted: vec![slice.clone()],
        expires_at_ms: future_expiry_ms(),
    })?;

    // Pre-build SnapshotBegin + N SnapshotChunks + SnapshotEnd so we measure ingest, not fixture build.
    let all_rows: Vec<(String, RowMap)> = (0..cfg.b1_rows).map(make_task_row).collect();
    let chunk_count = all_rows.len().div_ceil(cfg.b1_chunk_size);
    let mut frames = Vec::with_capacity(chunk_count + 2);
    frames.push(ServerFrame::SnapshotBegin {
        slice: slice.clone(),
        cursor: 1,
        resumed: false,
    });
    for chunk in all_rows.chunks(cfg.b1_chunk_size) {
        frames.push(ServerFrame::SnapshotChunk {
            slice: slice.clone(),
            table: "tasks".into(),
            rows: chunk.to_vec(),
        });
    }
    frames.push(ServerFrame::SnapshotEnd {
        slice: slice.clone(),
        cursor: 1,
        settled_request_ids: Vec::new(),
    });

    let ingest_start = Instant::now();
    for frame in frames {
        store.apply_frame(frame)?;
    }
    let ingest_elapsed = ingest_start.elapsed();

    // Sanity check: all rows committed into typed table.
    let count_rows = store.query_rows("SELECT COUNT(*) AS cnt FROM tasks", &[])?;
    let persisted = count_rows[0]["cnt"].as_u64().unwrap_or(0) as usize;
    if persisted != cfg.b1_rows {
        return Err(format!("expected {} persisted rows, got {persisted}", cfg.b1_rows).into());
    }

    // Measure post-snapshot indexed query latency over N iterations.
    let sql = "SELECT id, workspace_id, title, status, priority, done, meta \
               FROM tasks \
               WHERE workspace_id = ?1 AND status = ?2 \
               ORDER BY priority \
               LIMIT 50";
    let mut query_samples_ns = Vec::with_capacity(cfg.b1_query_iters);
    for i in 0..cfg.b1_query_iters {
        let ws = format!("ws-{}", i % 4);
        let status = STATUSES[(i / 4) % STATUSES.len()];
        let params = [SqlValue::Text(ws), SqlValue::Text(status.into())];
        let t0 = Instant::now();
        let rows = store.query_rows(sql, &params)?;
        let elapsed_ns = t0.elapsed().as_nanos();
        if rows.len() != 50 {
            return Err(format!("expected 50 rows from indexed query, got {}", rows.len()).into());
        }
        query_samples_ns.push(elapsed_ns);
    }

    let ingest_ms = ingest_elapsed.as_secs_f64() * 1_000.0;
    let rows_per_sec = cfg.b1_rows as f64 / ingest_elapsed.as_secs_f64();

    Ok(Bench1Report {
        rows: cfg.b1_rows,
        chunks: chunk_count,
        ingest_ms,
        rows_per_sec,
        query_stats: LatencyStats::from_samples_ns(query_samples_ns),
    })
}

// ============================================================================
// Benchmark 2: Live Delta Apply + 10 Concurrent Reactive SQL Queries
// ============================================================================

struct Bench2Report {
    tx_count: usize,
    subscription_count: usize,
    emissions_delivered: usize,
    tx_stats: LatencyStats,
}

fn run_bench_2(cfg: &BenchConfig) -> Result<Bench2Report, Box<dyn Error>> {
    let dir = TempDir::new()?;
    let db_path = dir.path().join("bench2_reactive.db");
    let schema = SchemaDef::new(vec![tasks_table_def(), threads_table_def()]);
    let mut store = SqliteClientStore::open(&db_path, schema)?;

    let slice = SliceId::new("workspace:bench2");
    seed_snapshot(
        &mut store,
        &slice,
        1,
        cfg.b2_seed_tasks,
        cfg.b2_seed_threads,
        500,
    )?;

    let mut reactive = ReactiveSqliteClient::new(store);

    // Register 10 distinct reactive SQL subscriptions (8 on `tasks`, 2 on `threads`).
    let specs: Vec<(&str, Vec<SqlValue>)> = vec![
        (
            "SELECT id, title, priority FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY priority ASC LIMIT 25",
            vec![SqlValue::Text("ws-0".into()), SqlValue::Text("todo".into())],
        ),
        (
            "SELECT id, title, priority FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY priority DESC LIMIT 25",
            vec![SqlValue::Text("ws-1".into()), SqlValue::Text("in_progress".into())],
        ),
        (
            "SELECT id, title, status, priority FROM tasks WHERE workspace_id = ?1 AND status = ?2 ORDER BY priority ASC LIMIT 30",
            vec![SqlValue::Text("ws-2".into()), SqlValue::Text("review".into())],
        ),
        (
            "SELECT id, title, priority FROM tasks WHERE done = ?1 ORDER BY priority ASC LIMIT 25",
            vec![SqlValue::Boolean(false)],
        ),
        (
            "SELECT COUNT(*) AS cnt FROM tasks WHERE workspace_id = ?1 AND status = ?2",
            vec![SqlValue::Text("ws-0".into()), SqlValue::Text("done".into())],
        ),
        (
            "SELECT status, COUNT(*) AS cnt FROM tasks WHERE workspace_id = ?1 GROUP BY status ORDER BY status ASC",
            vec![SqlValue::Text("ws-0".into())],
        ),
        (
            "SELECT id, title, priority FROM tasks WHERE priority <= ?1 ORDER BY priority ASC LIMIT 20",
            vec![SqlValue::Integer(1)],
        ),
        (
            "SELECT id, title, status, priority, meta FROM tasks WHERE id = ?1",
            vec![SqlValue::Text("task-00000".into())],
        ),
        // Unrelated table (`threads`): skipped automatically on `tasks`-only transactions.
        (
            "SELECT id, subject, unread_count FROM threads WHERE workspace_id = ?1 AND archived = ?2 ORDER BY unread_count DESC LIMIT 20",
            vec![SqlValue::Text("ws-0".into()), SqlValue::Boolean(false)],
        ),
        (
            "SELECT COUNT(*) AS cnt FROM threads WHERE archived = ?1",
            vec![SqlValue::Boolean(false)],
        ),
    ];

    let mut receivers: Vec<Receiver<Vec<RowMap>>> = Vec::with_capacity(specs.len());
    for (sql, params) in specs {
        let (_sub_id, rx) = reactive.subscribe(sql, params, None)?;
        // Drain initial snapshot emission so only live delta notifications remain.
        rx.try_recv()
            .map_err(|e| format!("missing initial reactive emission: {e}"))?;
        receivers.push(rx);
    }

    // Pre-build 1,000 sequential ServerFrame::Tx updates (90% tasks, 10% threads).
    let mut frames = Vec::with_capacity(cfg.b2_tx_count);
    for i in 0..cfg.b2_tx_count {
        let cursor = (i as u64) + 2;
        let op = if i % 10 == 9 {
            let thread_idx = (i / 10) % cfg.b2_seed_threads;
            let mut fields = RowMap::new();
            fields.insert("unread_count".into(), json!(((i % 25) + 1) as i64));
            fields.insert("subject".into(), json!(format!("Thread updated rev {i}")));
            RowOp::Patch {
                table: "threads".into(),
                id: format!("thread-{thread_idx:04}"),
                fields,
            }
        } else if i % 3 == 0 {
            // Upsert an existing task row with updated status/priority/title.
            let target_idx = (i * 7) % cfg.b2_seed_tasks;
            let (id, mut row) = make_task_row(target_idx);
            let new_status = STATUSES[(i + 1) % STATUSES.len()];
            row.insert("title".into(), json!(format!("Delta upsert rev {i}")));
            row.insert("status".into(), json!(new_status));
            row.insert("done".into(), json!(new_status == "done"));
            row.insert("priority".into(), json!((i % 10) as i64));
            RowOp::Upsert {
                table: "tasks".into(),
                id,
                row,
            }
        } else {
            // Partial patch targeting a mix of hot rows (including task-00000) and spread rows.
            let target_idx = if i % 5 == 0 {
                0
            } else {
                (i * 13) % cfg.b2_seed_tasks
            };
            let new_status = STATUSES[(i + 2) % STATUSES.len()];
            let mut fields = RowMap::new();
            fields.insert("title".into(), json!(format!("Delta patch rev {i}")));
            fields.insert("status".into(), json!(new_status));
            fields.insert("done".into(), json!(new_status == "done"));
            fields.insert("priority".into(), json!((i % 5) as i64));
            RowOp::Patch {
                table: "tasks".into(),
                id: format!("task-{target_idx:05}"),
                fields,
            }
        };

        frames.push(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor,
            tx_id: cursor,
            request_id: None,
            ops: vec![op],
        }));
    }

    let mut samples_ns = Vec::with_capacity(cfg.b2_tx_count);
    let mut emissions_delivered = 0usize;

    for frame in frames {
        let t0 = Instant::now();
        reactive.apply_frame(frame)?;
        let elapsed_ns = t0.elapsed().as_nanos();
        samples_ns.push(elapsed_ns);

        // Drain channel outside timed block to count emissions and avoid queue buildup.
        for rx in &receivers {
            while rx.try_recv().is_ok() {
                emissions_delivered += 1;
            }
        }
    }

    if reactive.subscription_count() != 10 {
        return Err(format!(
            "expected 10 active reactive subscriptions, found {}",
            reactive.subscription_count()
        )
        .into());
    }

    Ok(Bench2Report {
        tx_count: cfg.b2_tx_count,
        subscription_count: reactive.subscription_count(),
        emissions_delivered,
        tx_stats: LatencyStats::from_samples_ns(samples_ns),
    })
}

// ============================================================================
// Benchmark 3: Zero-Style Optimistic Overlay + Atomic Reconcile + Rollback
// ============================================================================

struct Bench3Report {
    seed_rows: usize,
    optimistic_stats: LatencyStats,
    reconcile_stats: LatencyStats,
    rollback_stats: LatencyStats,
}

fn run_bench_3(cfg: &BenchConfig) -> Result<Bench3Report, Box<dyn Error>> {
    let dir = TempDir::new()?;
    let db_path = dir.path().join("bench3_optimistic.db");
    let schema = SchemaDef::new(vec![tasks_table_def()]);
    let mut store = SqliteClientStore::open(&db_path, schema)?;

    let slice = SliceId::new("workspace:bench3");
    seed_snapshot(&mut store, &slice, 1, cfg.b3_seed_rows, 0, 500)?;

    // Pre-build optimistic + reconcile cycles (mix of Patch and Upsert).
    struct ReconcileCycle {
        req_id: RequestId,
        opt_op: RowOp,
        server_frame: ServerFrame,
    }

    let mut reconcile_cycles = Vec::with_capacity(cfg.b3_reconcile_cycles);
    for i in 0..cfg.b3_reconcile_cycles {
        let req_id = RequestId::new(format!("opt-req-{i:05}"));
        let cursor = (i as u64) + 2;
        let target_idx = (i * 17) % cfg.b3_seed_rows;
        let op = if i % 2 == 0 {
            let mut fields = RowMap::new();
            fields.insert("title".into(), json!(format!("Optimistic patch #{i}")));
            fields.insert("priority".into(), json!((i % 10) as i64));
            fields.insert("done".into(), json!(i % 4 == 0));
            RowOp::Patch {
                table: "tasks".into(),
                id: format!("task-{target_idx:05}"),
                fields,
            }
        } else {
            let (id, mut row) = make_task_row(target_idx);
            row.insert("title".into(), json!(format!("Optimistic upsert #{i}")));
            row.insert("status".into(), json!(STATUSES[i % STATUSES.len()]));
            RowOp::Upsert {
                table: "tasks".into(),
                id,
                row,
            }
        };

        let server_frame = ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor,
            tx_id: cursor,
            request_id: Some(req_id.clone()),
            ops: vec![op.clone()],
        });

        reconcile_cycles.push(ReconcileCycle {
            req_id,
            opt_op: op,
            server_frame,
        });
    }

    let mut optimistic_ns = Vec::with_capacity(cfg.b3_reconcile_cycles);
    let mut reconcile_ns = Vec::with_capacity(cfg.b3_reconcile_cycles);

    for cycle in reconcile_cycles {
        let t0 = Instant::now();
        store.mutate_optimistic(cycle.req_id, slice.clone(), vec![cycle.opt_op])?;
        optimistic_ns.push(t0.elapsed().as_nanos());

        let t1 = Instant::now();
        store.apply_frame(cycle.server_frame)?;
        reconcile_ns.push(t1.elapsed().as_nanos());
    }

    let pending_after_reconcile = store.pending_count()?;
    if pending_after_reconcile != 0 {
        return Err(format!(
            "expected 0 pending mutations after reconcile cycles, found {pending_after_reconcile}"
        )
        .into());
    }

    // Pre-build rollback cycles (mutate_optimistic -> reject_mutation).
    let mut rollback_pairs = Vec::with_capacity(cfg.b3_rollback_cycles);
    for i in 0..cfg.b3_rollback_cycles {
        let req_id = RequestId::new(format!("reject-req-{i:05}"));
        let target_idx = (i * 23) % cfg.b3_seed_rows;
        let op = if i % 2 == 0 {
            let mut fields = RowMap::new();
            fields.insert("title".into(), json!(format!("Rejected patch #{i}")));
            fields.insert("priority".into(), json!(9));
            RowOp::Patch {
                table: "tasks".into(),
                id: format!("task-{target_idx:05}"),
                fields,
            }
        } else {
            let (id, mut row) = make_task_row(cfg.b3_seed_rows + i);
            row.insert("title".into(), json!(format!("Rejected insert #{i}")));
            RowOp::Upsert {
                table: "tasks".into(),
                id,
                row,
            }
        };
        rollback_pairs.push((req_id, op));
    }

    let mut rollback_ns = Vec::with_capacity(cfg.b3_rollback_cycles);
    for (req_id, op) in rollback_pairs {
        store.mutate_optimistic(req_id.clone(), slice.clone(), vec![op])?;

        let t0 = Instant::now();
        store.reject_mutation(&req_id)?;
        rollback_ns.push(t0.elapsed().as_nanos());
    }

    let pending_after_rollback = store.pending_count()?;
    if pending_after_rollback != 0 {
        return Err(format!(
            "expected 0 pending mutations after rollback cycles, found {pending_after_rollback}"
        )
        .into());
    }

    Ok(Bench3Report {
        seed_rows: cfg.b3_seed_rows,
        optimistic_stats: LatencyStats::from_samples_ns(optimistic_ns),
        reconcile_stats: LatencyStats::from_samples_ns(reconcile_ns),
        rollback_stats: LatencyStats::from_samples_ns(rollback_ns),
    })
}

// ============================================================================
// Benchmark 4: End-to-End Live Pipeline (Postgres 18 -> WS -> WAL SQLite -> QuerySubscription)
// ============================================================================

struct TempPostgres {
    _dir: TempDir,
    data_dir: PathBuf,
    pg_ctl: PathBuf,
    port: u16,
    pool: Pool,
}

impl TempPostgres {
    async fn start(bin_dir: &Path) -> Result<Self, Box<dyn Error>> {
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");

        let dir = TempDir::new()?;
        let data_dir = dir.path().join("pgdata");
        let socket_dir = dir.path().join("run");
        std::fs::create_dir_all(&socket_dir)?;
        let log_file = dir.path().join("postgres.log");

        let port = pick_free_port()?;

        let init_out = Command::new(&initdb)
            .arg("-D")
            .arg(&data_dir)
            .arg("-U")
            .arg("postgres")
            .arg("--auth=trust")
            .arg("--no-sync")
            .arg("--encoding=UTF8")
            .output()?;
        if !init_out.status.success() {
            return Err(format!(
                "initdb failed: {}",
                String::from_utf8_lossy(&init_out.stderr)
            )
            .into());
        }

        let pg_opts = format!(
            "-p {port} -k {} -h 127.0.0.1 -c synchronous_commit=on",
            socket_dir.display()
        );
        let start_out = Command::new(&pg_ctl)
            .arg("-D")
            .arg(&data_dir)
            .arg("-l")
            .arg(&log_file)
            .arg("-o")
            .arg(&pg_opts)
            .arg("-w")
            .arg("start")
            .output()?;
        if !start_out.status.success() {
            let log_txt = std::fs::read_to_string(&log_file).unwrap_or_default();
            return Err(format!("pg_ctl start failed: {log_txt}").into());
        }

        let mut pg_cfg = PgPoolConfig::new();
        pg_cfg.host = Some("127.0.0.1".into());
        pg_cfg.port = Some(port);
        pg_cfg.user = Some("postgres".into());
        pg_cfg.dbname = Some("postgres".into());
        let pool = pg_cfg.create_pool(Some(Runtime::Tokio1), NoTls)?;

        migrate_pool(&pool).await?;

        Ok(Self {
            _dir: dir,
            data_dir,
            pg_ctl,
            port,
            pool,
        })
    }

    async fn connect_raw(&self) -> Result<tokio_postgres::Client, Box<dyn Error>> {
        let conn_str = format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            self.port
        );
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(client)
    }
}

impl Drop for TempPostgres {
    fn drop(&mut self) {
        let _ = Command::new(&self.pg_ctl)
            .arg("-D")
            .arg(&self.data_dir)
            .arg("-m")
            .arg("immediate")
            .arg("-w")
            .arg("stop")
            .output();
    }
}

fn pick_free_port() -> Result<u16, Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn has_pg_server_bins(dir: &Path) -> bool {
    dir.join("initdb").is_file()
        && dir.join("pg_ctl").is_file()
        && dir.join("postgres").is_file()
}

fn find_postgres_bin_dir() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("PG_BIN_DIR") {
        let p = PathBuf::from(explicit);
        if has_pg_server_bins(&p) {
            return Some(p);
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            if has_pg_server_bins(&dir) {
                return Some(dir);
            }
        }
    }
    let mut candidates = Vec::new();
    for opt_root in ["/opt/homebrew/opt", "/usr/local/opt"] {
        if let Ok(entries) = std::fs::read_dir(opt_root) {
            let mut pg_dirs: Vec<PathBuf> = entries
                .filter_map(|e| e.ok())
                .filter(|e| {
                    e.file_name()
                        .to_str()
                        .map(|n| n.starts_with("postgresql"))
                        .unwrap_or(false)
                })
                .map(|e| e.path().join("bin"))
                .collect();
            pg_dirs.sort();
            pg_dirs.reverse();
            candidates.extend(pg_dirs);
        }
    }
    candidates.push(PathBuf::from("/opt/homebrew/bin"));
    candidates.push(PathBuf::from("/usr/local/bin"));
    candidates.into_iter().find(|dir| has_pg_server_bins(dir))
}

enum Bench4Outcome {
    Skipped(String),
    Completed(Bench4Report),
}

struct Bench4Report {
    pg_version: String,
    warmup_commits: usize,
    timed_commits: usize,
    e2e_stats: LatencyStats,
    metrics: HubMetricsSnapshot,
}

async fn run_bench_4(cfg: &BenchConfig) -> Result<Bench4Outcome, Box<dyn Error>> {
    let Some(bin_dir) = find_postgres_bin_dir() else {
        return Ok(Bench4Outcome::Skipped(
            "PostgreSQL server binaries (initdb, pg_ctl, postgres) not found in PG_BIN_DIR, PATH, /opt/homebrew/opt/postgresql@*/bin, or /opt/homebrew/bin".into(),
        ));
    };

    let pg = TempPostgres::start(&bin_dir).await?;
    let mut writer_client = pg.connect_raw().await?;

    let pg_version_full: String = writer_client
        .query_one("SELECT version()", &[])
        .await?
        .get(0);
    let pg_version = pg_version_full
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ");

    writer_client
        .batch_execute(
            r#"
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT NOT NULL,
                status TEXT NOT NULL,
                priority BIGINT NOT NULL,
                done BOOLEAN NOT NULL DEFAULT FALSE,
                meta JSONB
            );
            CREATE INDEX idx_tasks_ws_status ON tasks (workspace_id, status);
            CREATE INDEX idx_tasks_priority ON tasks (priority);
            "#,
        )
        .await?;

    // Build PostgresChangeSource + AsyncSyncHub + Axum WS server on 127.0.0.1:0.
    let mut snap_schema = SnapshotSchema::new();
    snap_schema.register_prefix(
        "workspace",
        vec![TableSnapshotSpec::new(
            "tasks",
            "id",
            vec![
                "id".into(),
                "workspace_id".into(),
                "title".into(),
                "status".into(),
                "priority".into(),
                "done".into(),
                "meta".into(),
            ],
            "workspace_id",
        )?],
    )?;

    let pg_source = PostgresChangeSource::new(pg.pool.clone(), snap_schema);
    let hub = Arc::new(AsyncSyncHub::new(
        Arc::new(pg_source),
        HubConfig::default(),
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tailer_handle = Arc::clone(&hub).spawn_tailer(shutdown_rx.clone());

    let auth = Arc::new(Hs256JwtAuth::new(JWT_SECRET));
    let router = build_router(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(INTERNAL_SECRET.into()),
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let server_addr: SocketAddr = listener.local_addr()?;
    let mut server_shutdown_rx = shutdown_rx.clone();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                while !*server_shutdown_rx.borrow() {
                    if server_shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    // Connect real WarpSyncClient backed by a WAL SQLite file.
    let client_dir = TempDir::new()?;
    let client_db_path = client_dir.path().join("bench4_client.db");
    let workspace_id = "ws-bench";
    let slice = SliceId::new(format!("workspace:{workspace_id}"));
    let token = auth.sign_for_duration(
        "bench-user",
        std::slice::from_ref(&slice),
        Duration::from_secs(300),
    )?;
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let mut client_cfg =
        WarpSyncClientConfig::new(format!("ws://{server_addr}/sync/ws"), "bench-client-1");
    client_cfg.db_path = Some(client_db_path);

    let client = WarpSyncClient::connect(
        client_cfg,
        SchemaDef::new(vec![tasks_table_def()]),
        token_provider,
    )
    .await?;
    client.wait_synced(Duration::from_secs(10)).await?;

    let target_id = "e2e-task-0";
    let mut sub = client
        .subscribe_query(
            "SELECT id, title, status, priority, done FROM tasks WHERE id = ?1",
            vec![SqlValue::Text(target_id.into())],
            None,
        )
        .await?;

    // Drain initial query emission (empty table).
    let initial = tokio::time::timeout(Duration::from_secs(5), sub.recv())
        .await?
        .ok_or("QuerySubscription closed before initial emission")?;
    if !initial.is_empty() {
        return Err(format!("expected empty initial query result, got {} rows", initial.len()).into());
    }

    let http = reqwest::Client::new();
    let wakeup_url = format!("http://{server_addr}/internal/wakeup");
    let metrics_url = format!("http://{server_addr}/metrics");

    let total_iters = cfg.b4_warmup_commits + cfg.b4_timed_commits;
    let mut e2e_samples_ns = Vec::with_capacity(cfg.b4_timed_commits);

    for iter in 0..total_iters {
        let expected_title = format!("e2e-commit-{iter:03}");
        let status = STATUSES[iter % STATUSES.len()];
        let priority = (iter % 10) as i64;
        let done = status == "done";
        let meta = json!({ "rev": iter, "pipeline": "pg18-ws-sqlite" });

        let mut row_map = RowMap::new();
        row_map.insert("id".into(), json!(target_id));
        row_map.insert("workspace_id".into(), json!(workspace_id));
        row_map.insert("title".into(), json!(expected_title));
        row_map.insert("status".into(), json!(status));
        row_map.insert("priority".into(), json!(priority));
        row_map.insert("done".into(), json!(done));
        row_map.insert("meta".into(), meta.clone());

        let start = Instant::now();

        // 1. Postgres ACID commit (data table + sync_outbox in same transaction).
        let tx = writer_client.transaction().await?;
        tx.execute(
            "INSERT INTO tasks (id, workspace_id, title, status, priority, done, meta) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (id) DO UPDATE SET \
               title = EXCLUDED.title, \
               status = EXCLUDED.status, \
               priority = EXCLUDED.priority, \
               done = EXCLUDED.done, \
               meta = EXCLUDED.meta",
            &[
                &target_id,
                &workspace_id,
                &expected_title,
                &status,
                &priority,
                &done,
                &meta,
            ],
        )
        .await?;
        write_tx(
            &tx,
            &slice,
            None,
            &[RowOp::Upsert {
                table: "tasks".into(),
                id: target_id.into(),
                row: row_map,
            }],
        )
        .await?;
        tx.commit().await?;

        // 2. Wake up the server tailer immediately.
        let resp = http
            .post(&wakeup_url)
            .bearer_auth(INTERNAL_SECRET)
            .send()
            .await?;
        if resp.status() != reqwest::StatusCode::OK {
            return Err(format!("POST /internal/wakeup returned {}", resp.status()).into());
        }

        // 3. Await WS delivery -> WAL SQLite commit -> async QuerySubscription emission.
        loop {
            let rows = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await?
                .ok_or("QuerySubscription closed unexpectedly during benchmark")?;
            let matched = rows
                .first()
                .and_then(|r| r.get("title"))
                .and_then(|v| v.as_str())
                == Some(expected_title.as_str());
            if matched {
                break;
            }
        }

        let elapsed_ns = start.elapsed().as_nanos();
        if iter >= cfg.b4_warmup_commits {
            e2e_samples_ns.push(elapsed_ns);
        }
    }

    // Fetch live server /metrics snapshot before teardown.
    let metrics: HubMetricsSnapshot = http
        .get(&metrics_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    // Clean teardown: subscription -> client -> server + tailer -> postgres.
    sub.unsubscribe();
    client.shutdown().await?;
    hub.disconnect_all();
    let _ = shutdown_tx.send(true);
    let _ = tailer_handle.await;
    let _ = server_handle.await;
    drop(writer_client);
    drop(pg);

    Ok(Bench4Outcome::Completed(Bench4Report {
        pg_version,
        warmup_commits: cfg.b4_warmup_commits,
        timed_commits: cfg.b4_timed_commits,
        e2e_stats: LatencyStats::from_samples_ns(e2e_samples_ns),
        metrics,
    }))
}

fn parse_args() -> Result<Option<BenchConfig>, String> {
    let mut quick = false;
    let mut phase6 = false;
    let mut channels = false;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--quick" => quick = true,
            "--phase6" => phase6 = true,
            "--channels" => channels = true,
            "-h" | "--help" => {
                println!(
                    "WarpSync Performance Benchmark Suite\n\n\
                     USAGE:\n    warpsync-bench [--quick] [--phase6] [--channels]\n\n\
                     OPTIONS:\n    --quick     Run scaled-down iteration counts for rapid checks\n    --phase6    Profile new Phase 6 paths (execute_local, auth cache, aliasing, triggers)\n    --channels  Benchmark multiplexed channels, Yjs rooms, WS RTT, and Postgres 18 Yjs storage\n    -h, --help  Print help"
                );
                return Ok(None);
            }
            other => return Err(format!("unknown argument: {other} (try --help)")),
        }
    }
    let mut cfg = if quick {
        BenchConfig::quick()
    } else {
        BenchConfig::full()
    };
    cfg.phase6 = phase6;
    cfg.channels = channels;
    Ok(Some(cfg))
}

#[tokio::main]
async fn main() {
    let cfg = match parse_args() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => return,
        Err(msg) => {
            eprintln!("error: {msg}");
            std::process::exit(1);
        }
    };

    let res = if cfg.channels {
        channels_bench::run_channels_bench().await
    } else if cfg.phase6 {
        run_phase6_profile().await
    } else {
        run_suite(cfg).await
    };
    if let Err(err) = res {
        eprintln!("benchmark failed: {err}");
        std::process::exit(1);
    }
}

struct AllowAllAuthorizer;
impl SliceAuthorizer for AllowAllAuthorizer {
    fn authorize<'a>(&'a self, _subject: &'a str, _slice: &'a SliceId) -> BoxFuture<'a, Result<bool, AuthError>> {
        Box::pin(async { Ok(true) })
    }
}

async fn run_phase6_profile() -> Result<(), Box<dyn Error>> {
    println!("================================================================================");
    println!("  WarpSync Phase 6 New-Path Profile");
    println!("================================================================================");

    // 1. execute_local on a 72-table, 216-index schema (5,000 local inserts)
    {
        let dir = TempDir::new()?;
        let db_path = dir.path().join("p6_local.db");
        let mut tables = Vec::with_capacity(72);
        for i in 0..72 {
            tables.push(TableDef::new(
                format!("synced_table_{i:02}"),
                vec![
                    ColumnDef::new("id", ColumnType::Text, false),
                    ColumnDef::new("workspace_id", ColumnType::Text, false),
                    ColumnDef::new("status", ColumnType::Text, false),
                    ColumnDef::new("updated_at", ColumnType::Integer, false),
                ],
                vec![
                    IndexDef::new(format!("idx_t{i:02}_ws"), vec!["workspace_id".into()], false),
                    IndexDef::new(format!("idx_t{i:02}_st"), vec!["status".into()], false),
                    IndexDef::new(format!("idx_t{i:02}_up"), vec!["updated_at".into()], false),
                ],
            ));
        }
        let mut store = SqliteClientStore::open(&db_path, SchemaDef::new(tables))?;
        store.execute_local_batch(
            "CREATE TABLE local_commands (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL, payload TEXT NOT NULL)",
        )?;
        let n = 5_000usize;
        let mut samples = Vec::with_capacity(n);
        let t0 = Instant::now();
        for i in 0..n {
            let s = Instant::now();
            store.execute_local(
                "INSERT INTO local_commands (id, payload) VALUES (?1, ?2)",
                &[json!(format!("cmd-{i}")), json!("{\"op\":\"update\"}")],
            )?;
            samples.push(s.elapsed().as_nanos());
        }
        let total = t0.elapsed();
        let st = LatencyStats::from_samples_ns(samples);
        println!(
            "\n[P6-1] execute_local (72 synced tables / 216 indexes, {n} local INSERTs)\n       Total: {:.2} ms | p50={} | p95={} | p99={} | {}",
            total.as_secs_f64() * 1000.0,
            fmt_us(st.p50_ns()),
            fmt_us(st.p95_ns()),
            fmt_us(st.p99_ns()),
            fmt_rate(n as f64 / total.as_secs_f64(), "ops/s"),
        );
    }

    // 2. CachedSliceAuthorizer: 50,000 entries -> 100,000 cache hits + 50 invalidate_slice calls
    {
        let cache = CachedSliceAuthorizer::new(
            Arc::new(AllowAllAuthorizer),
            Duration::from_secs(60),
            100_000,
        );
        for u in 0..500usize {
            let subj = format!("user-{u}");
            for s in 0..100usize {
                let slice = SliceId::new(format!("space:sp-{s}"));
                let _ = cache.authorize(&subj, &slice).await?;
            }
        }
        let hit_slice = SliceId::new("space:sp-42");
        let n_hits = 100_000usize;
        let t_hit = Instant::now();
        for _ in 0..n_hits {
            let ok = cache.authorize("user-123", &hit_slice).await?;
            assert!(ok);
        }
        let hit_elapsed = t_hit.elapsed();

        let n_inv = 50usize;
        let mut inv_samples = Vec::with_capacity(n_inv);
        let t_inv = Instant::now();
        for s in 0..n_inv {
            let sl = SliceId::new(format!("space:sp-{s}"));
            let s0 = Instant::now();
            cache.invalidate_slice(&sl);
            inv_samples.push(s0.elapsed().as_nanos());
        }
        let inv_elapsed = t_inv.elapsed();
        let inv_st = LatencyStats::from_samples_ns(inv_samples);
        println!(
            "\n[P6-2] CachedSliceAuthorizer (50,000 entries)\n       100k hits  : {:.2} ms ({:.0} ns/hit, {})\n       50 revokes : {:.2} ms | p50={} | p95={} | p99={}",
            hit_elapsed.as_secs_f64() * 1000.0,
            hit_elapsed.as_nanos() as f64 / n_hits as f64,
            fmt_rate(n_hits as f64 / hit_elapsed.as_secs_f64(), "hits/s"),
            inv_elapsed.as_secs_f64() * 1000.0,
            fmt_us(inv_st.p50_ns()),
            fmt_us(inv_st.p95_ns()),
            fmt_us(inv_st.p99_ns()),
        );
    }

    // 3. ColumnDef.source_name aliased 10,000-row cold snapshot + 1,000 live deltas
    {
        let dir = TempDir::new()?;
        let db_path = dir.path().join("p6_alias.db");
        let aliased_table = TableDef::new(
            "projectTasks",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("workspaceId", ColumnType::Text, false).with_source_name("workspace_id"),
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("status", ColumnType::Text, false),
                ColumnDef::new("priority", ColumnType::Integer, false),
                ColumnDef::new("done", ColumnType::Boolean, false),
                ColumnDef::new("meta", ColumnType::Json, true),
            ],
            vec![
                IndexDef::new("idx_pt_ws_status", vec!["workspaceId".into(), "status".into(), "priority".into()], false),
            ],
        );
        let mut store = SqliteClientStore::open(&db_path, SchemaDef::new(vec![aliased_table]))?;
        let slice = SliceId::new("workspace:alias");
        store.apply_frame(ServerFrame::Ready {
            slices_granted: vec![slice.clone()],
            expires_at_ms: u64::MAX,
        })?;
        let rows: Vec<(String, RowMap)> = (0..10_000).map(make_task_row).collect();
        let t_snap = Instant::now();
        store.apply_frame(ServerFrame::SnapshotBegin { slice: slice.clone(), cursor: 1, resumed: false })?;
        for chunk in rows.chunks(500) {
            store.apply_frame(ServerFrame::SnapshotChunk {
                slice: slice.clone(),
                table: "projectTasks".into(),
                rows: chunk.to_vec(),
            })?;
        }
        store.apply_frame(ServerFrame::SnapshotEnd {
            slice: slice.clone(),
            cursor: 1,
            settled_request_ids: vec![],
        })?;
        let snap_ms = t_snap.elapsed().as_secs_f64() * 1000.0;

        let t_tx = Instant::now();
        for i in 0..1_000usize {
            let (_gen_id, row) = make_task_row(i + 50_000);
            store.apply_frame(ServerFrame::Tx(CommittedTx {
                slice: slice.clone(),
                cursor: (i + 2) as u64,
                tx_id: (i + 2) as u64,
                request_id: None,
                ops: vec![RowOp::Upsert {
                    table: "projectTasks".into(),
                    id: format!("task-{:05}", i % 10_000),
                    row,
                }],
            }))?;
        }
        let tx_ms = t_tx.elapsed().as_secs_f64() * 1000.0;
        println!(
            "\n[P6-3] source_name aliased (snake_case wire -> camelCase SQLite)\n       10k cold snapshot : {:.2} ms ({})\n       1k live deltas    : {:.2} ms ({:.1} us/tx)",
            snap_ms,
            fmt_rate(10_000.0 / (snap_ms / 1000.0), "rows/s"),
            tx_ms,
            (tx_ms * 1000.0) / 1_000.0,
        );
    }

    // 4. Postgres 18 capture trigger overhead: raw UPDATE vs trigger(notify=true) vs trigger(notify=false) vs bulk 50-row UPDATE
    if let Some(pg_bin) = find_postgres_bin_dir() {
        let pg = TempPostgres::start(&pg_bin).await?;
        let client = pg.pool.get().await?;
        client
            .batch_execute(
                "CREATE TABLE tasks (
                    id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    status TEXT NOT NULL,
                    priority BIGINT NOT NULL,
                    done BOOLEAN NOT NULL
                );
                CREATE INDEX idx_tasks_ws ON tasks (workspace_id);",
            )
            .await?;
        for i in 0..200 {
            client
                .execute(
                    "INSERT INTO tasks (id, workspace_id, title, status, priority, done) VALUES ($1, 'ws1', $2, 'todo', $3, false)",
                    &[&format!("t-{i}"), &format!("Task {i}"), &(i as i64)],
                )
                .await?;
        }

        async fn measure_single(c: &tokio_postgres::Client) -> LatencyStats {
            let mut s = Vec::with_capacity(200);
            for i in 0..200 {
                let t0 = Instant::now();
                c.execute(
                    "UPDATE tasks SET priority = $1 WHERE id = $2",
                    &[&(i as i64 + 1000), &format!("t-{i}")],
                )
                .await
                .unwrap();
                s.push(t0.elapsed().as_nanos());
            }
            LatencyStats::from_samples_ns(s)
        }

        let raw_single = measure_single(&client).await;

        let mut snap_schema = SnapshotSchema::new();
        snap_schema.register_prefix(
            "workspace",
            vec![TableSnapshotSpec::new(
                "tasks",
                "id",
                vec!["id".into(), "workspace_id".into(), "title".into(), "status".into(), "priority".into(), "done".into()],
                "workspace_id",
            )?],
        )?;

        apply_capture_triggers_with_options(&client, &snap_schema, TriggerOptions { notify_on_write: true }).await?;
        let trig_notify = measure_single(&client).await;

        apply_capture_triggers_with_options(&client, &snap_schema, TriggerOptions { notify_on_write: false }).await?;
        let trig_no_notify = measure_single(&client).await;

        let mut bulk_s = Vec::with_capacity(20);
        for i in 0..20 {
            let t0 = Instant::now();
            client
                .execute(
                    "UPDATE tasks SET status = $1 WHERE priority >= 1000 AND priority < 1050",
                    &[&format!("bulk-{i}")],
                )
                .await?;
            bulk_s.push(t0.elapsed().as_nanos());
        }
        let bulk_st = LatencyStats::from_samples_ns(bulk_s);

        println!(
            "\n[P6-4] Postgres 18 Capture Trigger Overhead (200 single-row ACID UPDATEs + 20x50-row bulk)\n       Raw PG UPDATE              : p50={} | p95={} | p99={}\n       Managed Trigger (notify=on): p50={} | p95={} | p99={}\n       Managed Trigger (notify=off): p50={} | p95={} | p99={}\n       Bulk 50-row UPDATE (1 outbox row): p50={} | p95={}",
            fmt_us(raw_single.p50_ns()), fmt_us(raw_single.p95_ns()), fmt_us(raw_single.p99_ns()),
            fmt_us(trig_notify.p50_ns()), fmt_us(trig_notify.p95_ns()), fmt_us(trig_notify.p99_ns()),
            fmt_us(trig_no_notify.p50_ns()), fmt_us(trig_no_notify.p95_ns()), fmt_us(trig_no_notify.p99_ns()),
            fmt_us(bulk_st.p50_ns()), fmt_us(bulk_st.p95_ns()),
        );
    }

    Ok(())
}

async fn run_suite(cfg: BenchConfig) -> Result<(), Box<dyn Error>> {
    let suite_start = Instant::now();
    let mode = if cfg.quick { "quick" } else { "full" };

    println!("================================================================================");
    println!("  WarpSync Performance Benchmark Suite ({mode} mode)");
    println!("================================================================================");

    // Benchmark 1
    let b1 = run_bench_1(&cfg)?;
    println!(
        "\n[1/4] Cold Snapshot Ingest ({} typed rows, {} chunks -> WAL SQLite)",
        fmt_count(b1.rows),
        b1.chunks
    );
    println!(
        "      Ingest total : {:.2} ms  ({})",
        b1.ingest_ms,
        fmt_rate(b1.rows_per_sec, "rows/s")
    );
    println!(
        "      Indexed query: {} iters | p50={} | p95={} | p99={} | {}",
        fmt_count(b1.query_stats.count()),
        fmt_us(b1.query_stats.p50_ns()),
        fmt_us(b1.query_stats.p95_ns()),
        fmt_us(b1.query_stats.p99_ns()),
        fmt_rate(b1.query_stats.ops_per_sec(), "queries/s")
    );

    // Benchmark 2
    let b2 = run_bench_2(&cfg)?;
    println!(
        "\n[2/4] Live Delta Apply + {} Concurrent Reactive SQL Queries ({} Txs)",
        b2.subscription_count,
        fmt_count(b2.tx_count)
    );
    println!(
        "      Delta apply  : {:.2} ms total ({}) | emissions={}",
        b2.tx_stats.total_ms(),
        fmt_rate(b2.tx_stats.ops_per_sec(), "tx/s"),
        fmt_count(b2.emissions_delivered)
    );
    println!(
        "      Per-Tx lat   : p50={} | p95={} | p99={} | mean={:.1} us",
        fmt_us(b2.tx_stats.p50_ns()),
        fmt_us(b2.tx_stats.p95_ns()),
        fmt_us(b2.tx_stats.p99_ns()),
        b2.tx_stats.mean_ns() / 1_000.0
    );

    // Benchmark 3
    let b3 = run_bench_3(&cfg)?;
    println!(
        "\n[3/4] Zero-Style Optimistic Overlay + Atomic Reconcile ({}-row WAL SQLite)",
        fmt_count(b3.seed_rows)
    );
    println!(
        "      Optimistic   : {} ops | p50={} | p95={} | p99={} | {}",
        fmt_count(b3.optimistic_stats.count()),
        fmt_us(b3.optimistic_stats.p50_ns()),
        fmt_us(b3.optimistic_stats.p95_ns()),
        fmt_us(b3.optimistic_stats.p99_ns()),
        fmt_rate(b3.optimistic_stats.ops_per_sec(), "ops/s")
    );
    println!(
        "      Reconcile    : {} ops | p50={} | p95={} | p99={} | {}",
        fmt_count(b3.reconcile_stats.count()),
        fmt_us(b3.reconcile_stats.p50_ns()),
        fmt_us(b3.reconcile_stats.p95_ns()),
        fmt_us(b3.reconcile_stats.p99_ns()),
        fmt_rate(b3.reconcile_stats.ops_per_sec(), "ops/s")
    );
    println!(
        "      Rollback     : {} ops | p50={} | p95={} | p99={} | {}",
        fmt_count(b3.rollback_stats.count()),
        fmt_us(b3.rollback_stats.p50_ns()),
        fmt_us(b3.rollback_stats.p95_ns()),
        fmt_us(b3.rollback_stats.p99_ns()),
        fmt_rate(b3.rollback_stats.ops_per_sec(), "ops/s")
    );

    // Benchmark 4
    let b4 = run_bench_4(&cfg).await?;
    match &b4 {
        Bench4Outcome::Skipped(reason) => {
            println!("\n[4/4] End-to-End Live Pipeline (Postgres -> WS -> WAL SQLite -> QuerySubscription)");
            println!("      [SKIP] {reason}");
        }
        Bench4Outcome::Completed(rep) => {
            println!(
                "\n[4/4] End-to-End Live Pipeline ({} -> WS -> WAL SQLite -> QuerySubscription)",
                rep.pg_version
            );
            println!(
                "      E2E commit   : {} warmup + {} timed | p50={} | p95={} | p99={} | min={} | max={}",
                rep.warmup_commits,
                rep.timed_commits,
                fmt_ms(rep.e2e_stats.p50_ns()),
                fmt_ms(rep.e2e_stats.p95_ns()),
                fmt_ms(rep.e2e_stats.p99_ns()),
                fmt_ms(rep.e2e_stats.min_ns()),
                fmt_ms(rep.e2e_stats.max_ns()),
            );
            println!(
                "      Server /metrics: connected_clients={} active_subs={} txs_pumped={} frames_sent={} snapshots_served={} slow_evicted={}",
                rep.metrics.connected_clients,
                rep.metrics.active_subscriptions,
                rep.metrics.txs_pumped_total,
                rep.metrics.frames_sent_total,
                rep.metrics.snapshots_served_total,
                rep.metrics.slow_consumers_evicted_total,
            );
        }
    }

    // Summary Table
    let b3_tag = fmt_short_count(b3.seed_rows);
    println!("\n============================================================================================");
    println!("  Summary");
    println!("--------------------------------------------------------------------------------------------");
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        "Benchmark", "Total", "p50", "p95", "p99", "Throughput"
    );
    println!("--------------------------------------------------------------------------------------------");
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        format!("1a. Snapshot ingest ({} rows)", fmt_count(b1.rows)),
        format!("{:.2} ms", b1.ingest_ms),
        "-",
        "-",
        "-",
        fmt_rate(b1.rows_per_sec, "rows/s")
    );
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        "1b. Indexed SQL query (LIMIT 50)",
        format!("{:.2} ms", b1.query_stats.total_ms()),
        fmt_us(b1.query_stats.p50_ns()),
        fmt_us(b1.query_stats.p95_ns()),
        fmt_us(b1.query_stats.p99_ns()),
        fmt_rate(b1.query_stats.ops_per_sec(), "q/s")
    );
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        "2.  Delta apply + 10 reactive SQL",
        format!("{:.2} ms", b2.tx_stats.total_ms()),
        fmt_us(b2.tx_stats.p50_ns()),
        fmt_us(b2.tx_stats.p95_ns()),
        fmt_us(b2.tx_stats.p99_ns()),
        fmt_rate(b2.tx_stats.ops_per_sec(), "tx/s")
    );
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        format!("3a. Optimistic mutate ({b3_tag} DB)"),
        format!("{:.2} ms", b3.optimistic_stats.total_ms()),
        fmt_us(b3.optimistic_stats.p50_ns()),
        fmt_us(b3.optimistic_stats.p95_ns()),
        fmt_us(b3.optimistic_stats.p99_ns()),
        fmt_rate(b3.optimistic_stats.ops_per_sec(), "ops/s")
    );
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        format!("3b. Atomic reconcile ({b3_tag} DB)"),
        format!("{:.2} ms", b3.reconcile_stats.total_ms()),
        fmt_us(b3.reconcile_stats.p50_ns()),
        fmt_us(b3.reconcile_stats.p95_ns()),
        fmt_us(b3.reconcile_stats.p99_ns()),
        fmt_rate(b3.reconcile_stats.ops_per_sec(), "ops/s")
    );
    println!(
        "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
        format!("3c. Reject rollback ({b3_tag} DB)"),
        format!("{:.2} ms", b3.rollback_stats.total_ms()),
        fmt_us(b3.rollback_stats.p50_ns()),
        fmt_us(b3.rollback_stats.p95_ns()),
        fmt_us(b3.rollback_stats.p99_ns()),
        fmt_rate(b3.rollback_stats.ops_per_sec(), "ops/s")
    );
    match &b4 {
        Bench4Outcome::Skipped(_) => {
            println!(
                "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
                "4.  E2E PG -> WS -> SQLite -> Sub", "SKIP", "SKIP", "SKIP", "SKIP", "-"
            );
        }
        Bench4Outcome::Completed(rep) => {
            println!(
                "  {:<34} | {:>10} | {:>10} | {:>10} | {:>10} | {:>14}",
                "4.  E2E PG -> WS -> SQLite -> Sub",
                format!("{:.2} ms", rep.e2e_stats.total_ms()),
                fmt_ms(rep.e2e_stats.p50_ns()),
                fmt_ms(rep.e2e_stats.p95_ns()),
                fmt_ms(rep.e2e_stats.p99_ns()),
                fmt_rate(rep.e2e_stats.ops_per_sec(), "tx/s")
            );
        }
    }
    println!("--------------------------------------------------------------------------------------------");
    println!(
        "  Total wall time: {:.2} s",
        suite_start.elapsed().as_secs_f64()
    );
    println!("============================================================================================");

    Ok(())
}

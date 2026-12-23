use deadpool_postgres::{Config, Pool, Runtime};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;
use tokio_postgres::NoTls;
use warpsync_postgres::{
    migrate_pool, write_tx, PostgresChangeSource, SnapshotSchema, TableSnapshotSpec, TxOutboxBuffer,
};
use warpsync_protocol::{
    AsyncChangeSource, NextPart, RawSnapshotPart, RequestId, RowMap, RowOp, SliceId, SourceError,
};

struct TempPostgres {
    _dir: TempDir,
    data_dir: PathBuf,
    pg_ctl: PathBuf,
    port: u16,
    pool: Pool,
}

impl TempPostgres {
    async fn start() -> Self {
        let bin_dir = find_postgres_bin_dir().expect(
            "PostgreSQL server binaries (initdb, pg_ctl, postgres) not found; \
             set PG_BIN_DIR or install postgresql via Homebrew",
        );
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");

        let dir = TempDir::new().expect("create tempdir");
        let data_dir = dir.path().join("data");
        let socket_dir = dir.path().join("run");
        std::fs::create_dir_all(&socket_dir).expect("create socket dir");
        let log_file = dir.path().join("postgres.log");

        let port = pick_free_port();

        let init_out = Command::new(&initdb)
            .arg("-D")
            .arg(&data_dir)
            .arg("-U")
            .arg("postgres")
            .arg("--auth=trust")
            .arg("--no-sync")
            .arg("--encoding=UTF8")
            .output()
            .expect("run initdb");
        assert!(
            init_out.status.success(),
            "initdb failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&init_out.stdout),
            String::from_utf8_lossy(&init_out.stderr)
        );

        let pg_opts = format!(
            "-p {port} -k {} -h 127.0.0.1 -c fsync=off -c synchronous_commit=off -c full_page_writes=off",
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
            .output()
            .expect("run pg_ctl start");
        assert!(
            start_out.status.success(),
            "pg_ctl start failed:\nstdout: {}\nstderr: {}\nlog: {}",
            String::from_utf8_lossy(&start_out.stdout),
            String::from_utf8_lossy(&start_out.stderr),
            std::fs::read_to_string(&log_file).unwrap_or_default()
        );

        let mut cfg = Config::new();
        cfg.host = Some("127.0.0.1".into());
        cfg.port = Some(port);
        cfg.user = Some("postgres".into());
        cfg.dbname = Some("postgres".into());
        let pool = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .expect("create deadpool");

        migrate_pool(&pool).await.expect("run warpsync migration");

        Self {
            _dir: dir,
            data_dir,
            pg_ctl,
            port,
            pool,
        }
    }

    async fn connect_raw(&self) -> tokio_postgres::Client {
        let conn_str = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", self.port);
        let (client, connection) = tokio_postgres::connect(&conn_str, NoTls)
            .await
            .expect("raw pg connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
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

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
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
    let mut candidates = vec![
        PathBuf::from("/opt/homebrew/bin"),
        PathBuf::from("/usr/local/bin"),
    ];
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
    if let Ok(entries) = std::fs::read_dir("/usr/lib/postgresql") {
        let mut pg_dirs: Vec<PathBuf> = entries
            .filter_map(|e| e.ok())
            .map(|e| e.path().join("bin"))
            .collect();
        pg_dirs.sort();
        pg_dirs.reverse();
        candidates.extend(pg_dirs);
    }
    candidates.into_iter().find(|dir| has_pg_server_bins(dir))
}

fn make_task_row(id: &str, workspace_id: &str, title: &str, done: bool) -> RowMap {
    let mut row = RowMap::new();
    row.insert("id".into(), json!(id));
    row.insert("workspace_id".into(), json!(workspace_id));
    row.insert("title".into(), json!(title));
    row.insert("done".into(), json!(done));
    row
}

fn apply_row_op(tables: &mut BTreeMap<String, BTreeMap<String, RowMap>>, op: &RowOp) {
    match op {
        RowOp::Upsert { table, id, row } => {
            tables
                .entry(table.clone())
                .or_default()
                .insert(id.clone(), row.clone());
        }
        RowOp::Patch { table, id, fields } => {
            let entry = tables
                .entry(table.clone())
                .or_default()
                .entry(id.clone())
                .or_default();
            for (k, v) in fields {
                entry.insert(k.clone(), v.clone());
            }
        }
        RowOp::Delete { table, id } => {
            if let Some(tbl) = tables.get_mut(table) {
                tbl.remove(id);
            }
        }
    }
}

async fn setup_tasks_table(pool: &Pool) -> SnapshotSchema {
    let client = pool.get().await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT NOT NULL,
                done BOOLEAN NOT NULL DEFAULT false
            );",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "workspace",
            vec![TableSnapshotSpec::new(
                "tasks",
                "id",
                vec![
                    "id".into(),
                    "workspace_id".into(),
                    "title".into(),
                    "done".into(),
                ],
                "workspace_id",
            )
            .unwrap()],
        )
        .unwrap();
    schema
}

#[tokio::test]
async fn out_of_order_concurrent_commits_respect_xmin_and_preserve_order() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    // Advance baseline watermark past empty initial state.
    let (wm0, initial) = source.tail_committed(0, 100).await.unwrap();
    assert!(initial.is_empty());

    // Open two concurrent connections so tx1 and tx2 truly overlap inside Postgres.
    let mut conn1 = pg.connect_raw().await;
    let mut conn2 = pg.connect_raw().await;

    // tx1 starts first and acquires xid1, but stays OPEN.
    let tx1 = conn1.transaction().await.unwrap();
    let op1 = RowOp::Upsert {
        table: "tasks".into(),
        id: "t1".into(),
        row: make_task_row("t1", "ws1", "first-opened", false),
    };
    let xid1 = write_tx(
        &tx1,
        &slice,
        Some(&RequestId::new("req-1")),
        std::slice::from_ref(&op1),
    )
    .await
    .unwrap();

    // tx2 starts AFTER tx1, writes xid2, and COMMITS FIRST.
    let tx2 = conn2.transaction().await.unwrap();
    let op2 = RowOp::Upsert {
        table: "tasks".into(),
        id: "t2".into(),
        row: make_task_row("t2", "ws1", "second-opened-first-committed", false),
    };
    let xid2 = write_tx(
        &tx2,
        &slice,
        Some(&RequestId::new("req-2")),
        std::slice::from_ref(&op2),
    )
    .await
    .unwrap();
    tx2.commit().await.unwrap();

    assert!(xid1 < xid2, "expected xid1 ({xid1}) < xid2 ({xid2})");

    // While tx1 is still open, tx2 is already committed and visible via MVCC -> delivered
    // immediately without head-of-line blocking, while uncommitted tx1 remains invisible.
    let (wm_while_open, tailed_while_open) = source.tail_committed(wm0, 100).await.unwrap();
    assert_eq!(tailed_while_open.len(), 1);
    assert_eq!(tailed_while_open[0].tx_id, xid2);
    assert_eq!(tailed_while_open[0].request_id, Some(RequestId::new("req-2")));
    assert_eq!(tailed_while_open[0].ops, vec![op2.clone()]);
    assert_eq!(wm_while_open, tailed_while_open[0].cursor);

    let sliced_while_open = source.read_changes(&slice, wm0, 100).await.unwrap();
    assert_eq!(sliced_while_open, tailed_while_open);

    // Now commit older tx1: it MUST still be published right after tx2 (never skipped!).
    tx1.commit().await.unwrap();

    let (wm_after, tailed) = source.tail_committed(wm_while_open, 100).await.unwrap();
    assert_eq!(tailed.len(), 1);
    assert!(tailed[0].cursor > wm_while_open);
    assert_eq!(tailed[0].tx_id, xid1);
    assert_eq!(tailed[0].request_id, Some(RequestId::new("req-1")));
    assert_eq!(tailed[0].ops, vec![op1.clone()]);
    assert_eq!(wm_after, tailed[0].cursor);

    let sliced_after = source.read_changes(&slice, wm0, 100).await.unwrap();
    assert_eq!(sliced_after.len(), 2);
    assert_eq!(sliced_after[0].tx_id, xid2);
    assert_eq!(sliced_after[1].tx_id, xid1);
    assert!(sliced_after[0].cursor < sliced_after[1].cursor);

    // Multi-slice atomicity: one tx writing two slices via TxOutboxBuffer is never split even
    // when tail_committed limit == 1.
    let mut conn3 = pg.connect_raw().await;
    let tx3 = conn3.transaction().await.unwrap();
    let mut buf = TxOutboxBuffer::with_request_id(RequestId::new("req-multi"));
    buf.push(
        SliceId::new("workspace:ws1"),
        RowOp::Delete {
            table: "tasks".into(),
            id: "t1".into(),
        },
    );
    buf.push(
        SliceId::new("workspace:ws2"),
        RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: make_task_row("t1", "ws2", "moved", false),
        },
    );
    let xid3 = buf.flush(&tx3).await.unwrap().expect("flushed xid");
    tx3.commit().await.unwrap();

    let (wm3, multi_page) = source.tail_committed(wm_after, 1).await.unwrap();
    assert_eq!(
        multi_page.len(),
        2,
        "multi-slice tx must not be split across pages when limit = 1"
    );
    assert_eq!(multi_page[0].slice, SliceId::new("workspace:ws1"));
    assert_eq!(multi_page[1].slice, SliceId::new("workspace:ws2"));
    assert_eq!(multi_page[0].cursor, wm3);
    assert_eq!(multi_page[1].cursor, wm3);
    assert_eq!(multi_page[0].tx_id, xid3);
    assert_eq!(multi_page[1].tx_id, xid3);
    assert!(wm3 > wm_after);
}

#[tokio::test]
async fn snapshot_while_older_tx_open_plus_delta_replay_converges_exactly() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    // Seed baseline rows (t1, t2).
    {
        let mut c = pg.connect_raw().await;
        let tx = c.transaction().await.unwrap();
        tx.execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)",
            &[&"t1", &"ws1", &"alpha", &false, &"t2", &"ws1", &"beta", &false],
        )
        .await
        .unwrap();
        write_tx(
            &tx,
            &slice,
            Some(&RequestId::new("req-seed")),
            &[
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t1".into(),
                    row: make_task_row("t1", "ws1", "alpha", false),
                },
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t2".into(),
                    row: make_task_row("t2", "ws1", "beta", false),
                },
            ],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // Open older tx_old (writes t3) and keep it open.
    let mut conn_old = pg.connect_raw().await;
    let tx_old = conn_old.transaction().await.unwrap();
    tx_old
        .execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ('t3', 'ws1', 'gamma', false)",
            &[],
        )
        .await
        .unwrap();
    let xid_old = write_tx(
        &tx_old,
        &slice,
        Some(&RequestId::new("req-old")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t3".into(),
            row: make_task_row("t3", "ws1", "gamma", false),
        }],
    )
    .await
    .unwrap();

    // Commit a newer concurrent tx_new (writes t4) while tx_old is still open.
    let mut conn_new = pg.connect_raw().await;
    let tx_new = conn_new.transaction().await.unwrap();
    tx_new
        .execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ('t4', 'ws1', 'delta', true)",
            &[],
        )
        .await
        .unwrap();
    let _xid_new = write_tx(
        &tx_new,
        &slice,
        Some(&RequestId::new("req-new")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t4".into(),
            row: make_task_row("t4", "ws1", "delta", true),
        }],
    )
    .await
    .unwrap();
    tx_new.commit().await.unwrap();

    // Take consistent REPEATABLE READ snapshot while tx_old is open.
    let snapshot = source.read_snapshot(&slice).await.unwrap();
    assert!(
        snapshot.cursor < xid_old,
        "snapshot cursor ({}) must be < open xid_old ({xid_old})",
        snapshot.cursor
    );
    assert!(snapshot
        .settled_request_ids
        .contains(&RequestId::new("req-seed")));
    assert!(!snapshot
        .settled_request_ids
        .contains(&RequestId::new("req-old")));

    // Load snapshot into client state.
    let mut client_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in snapshot.tables {
        let entry = client_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }
    assert!(
        !client_state["tasks"].contains_key("t3"),
        "uncommitted tx_old must not be visible in snapshot"
    );

    // Commit tx_old, then apply another mutation (patch t1, delete t2).
    tx_old.commit().await.unwrap();

    {
        let mut c = pg.connect_raw().await;
        let tx = c.transaction().await.unwrap();
        tx.execute(
            "UPDATE tasks SET title = 'alpha-v2', done = true WHERE id = 't1'",
            &[],
        )
        .await
        .unwrap();
        tx.execute("DELETE FROM tasks WHERE id = 't2'", &[])
            .await
            .unwrap();
        let mut patch_fields = RowMap::new();
        patch_fields.insert("title".into(), json!("alpha-v2"));
        patch_fields.insert("done".into(), json!(true));
        write_tx(
            &tx,
            &slice,
            Some(&RequestId::new("req-mutate")),
            &[
                RowOp::Patch {
                    table: "tasks".into(),
                    id: "t1".into(),
                    fields: patch_fields,
                },
                RowOp::Delete {
                    table: "tasks".into(),
                    id: "t2".into(),
                },
            ],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // Replay all changes strictly after snapshot.cursor (tx_old + tx_mutate; tx_new was already
    // visible in the REPEATABLE READ snapshot and published before it).
    let deltas = source
        .read_changes(&slice, snapshot.cursor, 100)
        .await
        .unwrap();
    assert!(
        deltas.len() >= 2,
        "expected tx_old and tx_mutate in deltas, got {}",
        deltas.len()
    );
    for tx in &deltas {
        for op in &tx.ops {
            apply_row_op(&mut client_state, op);
        }
    }

    // Compare converged client state against a fresh authoritative snapshot of Postgres.
    let fresh = source.read_snapshot(&slice).await.unwrap();
    let mut auth_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in fresh.tables {
        let entry = auth_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }

    assert_eq!(client_state, auth_state);
    assert_eq!(client_state["tasks"].len(), 3);
    assert_eq!(client_state["tasks"]["t1"]["title"], json!("alpha-v2"));
    assert_eq!(client_state["tasks"]["t1"]["done"], json!(true));
    assert!(!client_state["tasks"].contains_key("t2"));
    assert_eq!(client_state["tasks"]["t3"]["title"], json!("gamma"));
    assert_eq!(client_state["tasks"]["t4"]["title"], json!("delta"));
}

#[tokio::test]
async fn prune_up_to_expires_stale_cursors_and_snapshot_recovers_with_settled_request_ids() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    let mut xids = Vec::new();
    for i in 1..=3 {
        let mut c = pg.connect_raw().await;
        let tx = c.transaction().await.unwrap();
        let id = format!("t{i}");
        let title = format!("task-{i}");
        tx.execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, 'ws1', $2, false)",
            &[&id, &title],
        )
        .await
        .unwrap();
        let xid = write_tx(
            &tx,
            &slice,
            Some(&RequestId::new(format!("req-{i}"))),
            &[RowOp::Upsert {
                table: "tasks".into(),
                id: id.clone(),
                row: make_task_row(&id, "ws1", &title, false),
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        xids.push(xid);
    }

    let (xid1, xid2, xid3) = (xids[0], xids[1], xids[2]);
    let all_txs = source.read_changes(&slice, 0, 100).await.unwrap();
    assert_eq!(all_txs.len(), 3);
    assert_eq!(all_txs[0].tx_id, xid1);
    assert_eq!(all_txs[1].tx_id, xid2);
    assert_eq!(all_txs[2].tx_id, xid3);
    let (c1, c2, c3) = (all_txs[0].cursor, all_txs[1].cursor, all_txs[2].cursor);
    assert!(c1 < c2 && c2 < c3);

    // Prune up to c2.
    let effective_floor = source.prune_up_to(c2).await.unwrap();
    assert_eq!(effective_floor, c2);
    assert_eq!(source.retention_floor().await.unwrap(), c2);

    // Stale cursor c1 < c2 triggers CursorExpired on both read_changes and tail_committed.
    let err = source.read_changes(&slice, c1, 100).await.unwrap_err();
    assert_eq!(
        err,
        SourceError::CursorExpired {
            slice: slice.clone(),
            cursor: c1,
            min_retained: c2,
        }
    );

    let tail_err = source.tail_committed(c1, 100).await.unwrap_err();
    assert_eq!(
        tail_err,
        SourceError::CursorExpired {
            slice: SliceId::new("*"),
            cursor: c1,
            min_retained: c2,
        }
    );

    // Cursor right at retention_floor (c2) still succeeds and returns c3.
    let remaining = source.read_changes(&slice, c2, 100).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].cursor, c3);
    assert_eq!(remaining[0].tx_id, xid3);

    // Snapshot recovers cleanly with all 3 rows, valid cursor >= c3, and all settled_request_ids
    // (including req-1 and req-2 whose heavy outbox payloads were pruned, preserved in sync_settled_requests).
    let snap = source.read_snapshot(&slice).await.unwrap();
    assert!(snap.cursor >= c3);
    assert_eq!(snap.tables["tasks"].len(), 3);
    assert_eq!(
        snap.settled_request_ids,
        vec![
            RequestId::new("req-1"),
            RequestId::new("req-2"),
            RequestId::new("req-3"),
        ]
    );

    let after_snap = source.read_changes(&slice, snap.cursor, 100).await.unwrap();
    assert!(after_snap.is_empty());

    // Clamping safety: prune_up_to(u64::MAX) while an open tx exists MUST NOT advance past last_published_seq.
    let mut open_conn = pg.connect_raw().await;
    let open_tx = open_conn.transaction().await.unwrap();
    let open_xid = write_tx(
        &open_tx,
        &slice,
        Some(&RequestId::new("req-open")),
        &[RowOp::Delete {
            table: "tasks".into(),
            id: "t1".into(),
        }],
    )
    .await
    .unwrap();

    let clamped = source.prune_up_to(u64::MAX).await.unwrap();
    assert_eq!(
        clamped, c3,
        "pruner must clamp to last_published_seq ({c3}) while open_xid ({open_xid}) is uncommitted"
    );
    open_tx.commit().await.unwrap();

    // The newly committed tx must still be readable right after the clamped floor!
    let post_clamp = source.read_changes(&slice, clamped, 100).await.unwrap();
    assert_eq!(post_clamp.len(), 1);
    assert_eq!(post_clamp[0].tx_id, open_xid);
    assert!(post_clamp[0].cursor > clamped);
}

#[tokio::test]
async fn time_based_pruning_and_ping_work_against_postgres() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    // 1. ping succeeds on a healthy pool.
    source.ping().await.expect("ping should succeed");

    // 2. Write 3 committed transactions with distinct request IDs.
    let mut xids = Vec::new();
    for i in 1..=3 {
        let mut c = pg.connect_raw().await;
        let tx = c.transaction().await.unwrap();
        let id = format!("t{i}");
        let title = format!("task-{i}");
        tx.execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, 'ws1', $2, false)",
            &[&id, &title],
        )
        .await
        .unwrap();
        let xid = write_tx(
            &tx,
            &slice,
            Some(&RequestId::new(format!("req-{i}"))),
            &[RowOp::Upsert {
                table: "tasks".into(),
                id: id.clone(),
                row: make_task_row(&id, "ws1", &title, false),
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        xids.push(xid);
    }

    let (xid1, xid2, xid3) = (xids[0], xids[1], xids[2]);

    // Nothing qualifies when all rows are fresh and max_age_secs = 3600.
    assert_eq!(source.prune_older_than(3600).await.unwrap(), None);
    assert_eq!(
        source.prune_settled_requests_older_than(3600).await.unwrap(),
        0
    );

    // Backdate xid1 and xid2 in sync_outbox and sync_settled_requests by 2 hours; keep xid3 fresh.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "UPDATE sync_outbox SET created_at = now() - interval '2 hours' WHERE xid IN ($1, $2)",
                &[&(xid1 as i64), &(xid2 as i64)],
            )
            .await
            .unwrap();
        client
            .execute(
                "UPDATE sync_settled_requests SET created_at = now() - interval '2 hours' WHERE xid = $1",
                &[&(xid1 as i64)],
            )
            .await
            .unwrap();
    }

    // Prune outbox entries older than 1 hour -> prunes up to tx2's published_seq, leaves tx3 intact.
    let floor = source
        .prune_older_than(3600)
        .await
        .unwrap()
        .expect("expected floor after pruning backdated rows");
    assert_eq!(source.retention_floor().await.unwrap(), floor);

    let remaining = source.read_changes(&slice, floor, 100).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].tx_id, xid3);
    assert!(remaining[0].cursor > floor);

    // Second run with nothing left older than 1 hour returns None.
    assert_eq!(source.prune_older_than(3600).await.unwrap(), None);

    // Prune settled requests older than 1 hour -> deletes only req-1, preserves req-2 and req-3.
    let deleted = source.prune_settled_requests_older_than(3600).await.unwrap();
    assert_eq!(deleted, 1);

    let snap = source.read_snapshot(&slice).await.unwrap();
    assert_eq!(
        snap.settled_request_ids,
        vec![RequestId::new("req-2"), RequestId::new("req-3")]
    );
}

#[tokio::test]
async fn snapshot_supports_uuid_and_bigint_slice_columns() {
    let pg = TempPostgres::start().await;
    {
        let client = pg.pool.get().await.unwrap();
        client
            .batch_execute(
                "CREATE TABLE uuid_tasks (
                    id UUID PRIMARY KEY,
                    workspace_id UUID NOT NULL,
                    title TEXT NOT NULL
                 );
                 CREATE INDEX idx_uuid_tasks_ws ON uuid_tasks (workspace_id);
                 CREATE TABLE numeric_items (
                    id BIGINT PRIMARY KEY,
                    account_id BIGINT NOT NULL,
                    name TEXT NOT NULL
                 );",
            )
            .await
            .unwrap();
        client
            .batch_execute(
                "INSERT INTO uuid_tasks (id, workspace_id, title) VALUES
                    ('11111111-1111-1111-1111-111111111111', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'Task A'),
                    ('22222222-2222-2222-2222-222222222222', 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'Task B');
                 INSERT INTO numeric_items (id, account_id, name) VALUES
                    (101, 42, 'Item 42'),
                    (102, 99, 'Item 99');",
            )
            .await
            .unwrap();
    }

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "workspace",
            vec![TableSnapshotSpec::new(
                "uuid_tasks",
                "id",
                vec!["id".into(), "workspace_id".into(), "title".into()],
                "workspace_id",
            )
            .unwrap()],
        )
        .unwrap();
    schema
        .register_prefix(
            "account",
            vec![TableSnapshotSpec::new(
                "numeric_items",
                "id",
                vec!["id".into(), "account_id".into(), "name".into()],
                "account_id",
            )
            .unwrap()],
        )
        .unwrap();

    let source = PostgresChangeSource::new(pg.pool.clone(), schema);

    let ws_snap = source
        .read_snapshot(&SliceId::new(
            "workspace:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        ))
        .await
        .unwrap();
    let uuid_rows = &ws_snap.tables["uuid_tasks"];
    assert_eq!(uuid_rows.len(), 1);
    assert_eq!(uuid_rows[0].0, "11111111-1111-1111-1111-111111111111");
    assert_eq!(uuid_rows[0].1.get("title"), Some(&json!("Task A")));

    let acct_snap = source
        .read_snapshot(&SliceId::new("account:42"))
        .await
        .unwrap();
    let num_rows = &acct_snap.tables["numeric_items"];
    assert_eq!(num_rows.len(), 1);
    assert_eq!(num_rows[0].0, "101");
    assert_eq!(num_rows[0].1.get("name"), Some(&json!("Item 42")));
}

#[tokio::test]
async fn single_rtt_outbox_handles_limit_zero_multislice_paging_and_writable_cte_requests() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let s1 = SliceId::new("workspace:ws1");
    let s2 = SliceId::new("workspace:ws2");

    let (wm0, empty) = source.tail_committed(0, 100).await.unwrap();
    assert!(empty.is_empty());

    // Commit xid1 touching TWO scopes (s1 + s2) with a request_id, appending to s1 twice
    // in the same Postgres transaction to exercise ON CONFLICT DO UPDATE + settled CTE.
    let mut conn = pg.connect_raw().await;
    let tx1 = conn.transaction().await.unwrap();
    let xid1_a = write_tx(
        &tx1,
        &s1,
        Some(&RequestId::new("req-multi-1")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t1a".into(),
            row: make_task_row("t1a", "ws1", "First A", false),
        }],
    )
    .await
    .unwrap();
    let xid1_b = write_tx(
        &tx1,
        &s1,
        Some(&RequestId::new("req-multi-1")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t1b".into(),
            row: make_task_row("t1b", "ws1", "First B", false),
        }],
    )
    .await
    .unwrap();
    let xid1_s2 = write_tx(
        &tx1,
        &s2,
        Some(&RequestId::new("req-multi-1")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t2a".into(),
            row: make_task_row("t2a", "ws2", "Second scope", false),
        }],
    )
    .await
    .unwrap();
    tx1.commit().await.unwrap();
    assert_eq!(xid1_a, xid1_b);
    assert_eq!(xid1_a, xid1_s2);

    // Commit xid2 WITHOUT a request_id to confirm NULL request_id skips sync_settled_requests.
    let tx2 = conn.transaction().await.unwrap();
    let xid2 = write_tx(
        &tx2,
        &s1,
        None,
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t3".into(),
            row: make_task_row("t3", "ws1", "No req id", false),
        }],
    )
    .await
    .unwrap();
    tx2.commit().await.unwrap();
    assert!(xid2 > xid1_a);

    // Verify sync_settled_requests contains only the two (scope, req-multi-1) rows.
    let settled_count: i64 = pg
        .pool
        .get()
        .await
        .unwrap()
        .query_one("SELECT COUNT(*) FROM sync_settled_requests", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(settled_count, 2);

    // limit == 0 MUST NOT advance watermark past unread transactions and MUST return empty.
    let (wm_zero, txs_zero) = source.tail_committed(wm0, 0).await.unwrap();
    assert_eq!(wm_zero, wm0);
    assert!(txs_zero.is_empty());
    let changes_zero = source.read_changes(&s1, wm0, 0).await.unwrap();
    assert!(changes_zero.is_empty());

    // Multi-slice pagination: limit = 1 distinct published_seq must return BOTH slices of xid1 without splitting.
    let (wm1, page1) = source.tail_committed(wm0, 1).await.unwrap();
    assert!(wm1 > wm0);
    assert_eq!(page1.len(), 2);
    assert_eq!(page1[0].tx_id, xid1_a);
    assert_eq!(page1[0].cursor, wm1);
    assert_eq!(page1[0].slice, s1);
    assert_eq!(page1[0].ops.len(), 2);
    assert_eq!(page1[0].request_id, Some(RequestId::new("req-multi-1")));
    assert_eq!(page1[1].tx_id, xid1_a);
    assert_eq!(page1[1].cursor, wm1);
    assert_eq!(page1[1].slice, s2);
    assert_eq!(page1[1].ops.len(), 1);

    // Second page fetches xid2.
    let (wm2, page2) = source.tail_committed(wm1, 1).await.unwrap();
    assert!(wm2 > wm1);
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].tx_id, xid2);
    assert_eq!(page2[0].cursor, wm2);
    assert_eq!(page2[0].slice, s1);
    assert_eq!(page2[0].request_id, None);

    // Prune past wm0 and confirm limit == 0 still reports CursorExpired on both endpoints.
    let floor = source.prune_up_to(wm2).await.unwrap();
    assert!(floor >= wm1);
    assert!(matches!(
        source.tail_committed(wm0, 0).await,
        Err(SourceError::CursorExpired { .. })
    ));
    assert!(matches!(
        source.read_changes(&s1, wm0, 0).await,
        Err(SourceError::CursorExpired { .. })
    ));
}

#[tokio::test]
async fn a_small_slice_is_one_snapshot_part_matching_read_snapshot() {
    let pg = TempPostgres::start().await;
    let _ = setup_tasks_table(&pg.pool).await;

    let client = pg.pool.get().await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE notes (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                body TEXT,
                priority INTEGER NOT NULL,
                meta JSONB
             );",
        )
        .await
        .unwrap();

    // Insert rows including quotes, backslashes, Unicode, NULLs, booleans, and nested JSONB.
    client
        .execute(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES
             ('t1', 'ws1', 'Plain task', false),
             ('t2', 'ws1', 'Quoted \"hello\" \\ café 🚀', true),
             ('t3', 'ws2', 'Other workspace', false)",
            &[],
        )
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO notes (id, workspace_id, body, priority, meta) VALUES
             ('n1', 'ws1', NULL, 1, '{\"tags\":[\"a\",\"b\"],\"nested\":{\"k\":42}}'::jsonb),
             ('n2', 'ws1', 'line1\nline2', 2, NULL)",
            &[],
        )
        .await
        .unwrap();
    drop(client);

    // Record a settled request for workspace:ws1 so settled_request_ids parity is tested too.
    let slice = SliceId::new("workspace:ws1");
    let mut conn = pg.connect_raw().await;
    let tx = conn.transaction().await.unwrap();
    write_tx(
        &tx,
        &slice,
        Some(&RequestId::new("req-raw-snap-1")),
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: make_task_row("t1", "ws1", "Plain task", false),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "workspace",
            vec![
                // `id` included in columns
                TableSnapshotSpec::new(
                    "tasks",
                    "id",
                    vec![
                        "id".into(),
                        "workspace_id".into(),
                        "title".into(),
                        "done".into(),
                    ],
                    "workspace_id",
                )
                .unwrap(),
                // `id` excluded from columns (exercises the secondary SQL branch)
                TableSnapshotSpec::new(
                    "notes",
                    "id",
                    vec!["body".into(), "priority".into(), "meta".into()],
                    "workspace_id",
                )
                .unwrap(),
            ],
        )
        .unwrap();

    let source = PostgresChangeSource::new(pg.pool.clone(), schema);

    let typed = source.read_snapshot(&slice).await.unwrap();
    let raw = source.read_snapshot_part(&slice, None).await.unwrap();

    assert_eq!(raw.cursor, typed.cursor);
    assert!(!raw.resumed);
    assert_eq!(
        raw.next,
        NextPart::Done {
            settled_request_ids: typed.settled_request_ids,
        }
    );
    assert_eq!(raw.tables.len(), typed.tables.len());
    let raw_tables: BTreeMap<_, _> = raw.tables.into_iter().collect();

    for (table, typed_rows) in &typed.tables {
        let raw_rows = raw_tables
            .get(table)
            .unwrap_or_else(|| panic!("missing table {table} in raw snapshot"));
        assert_eq!(raw_rows.len(), typed_rows.len());
        for ((raw_id, raw_json), (typed_id, typed_map)) in raw_rows.iter().zip(typed_rows.iter()) {
            assert_eq!(raw_id, typed_id);
            let parsed_map: RowMap = serde_json::from_str(raw_json)
                .unwrap_or_else(|e| panic!("invalid raw JSON for {table}/{raw_id}: {e}: {raw_json}"));
            assert_eq!(&parsed_map, typed_map);
        }
    }
}

/// A slice of `rows` tasks (`t0000`, ...) in a source whose snapshot parts end after about ten.
async fn source_with_many_tasks(pg: &TempPostgres, rows: usize) -> PostgresChangeSource {
    let schema = setup_tasks_table(&pg.pool).await;
    let client = pg.pool.get().await.unwrap();
    warpsync_postgres::apply_capture_triggers(&client, &schema)
        .await
        .unwrap();
    client
        .execute(
            "INSERT INTO tasks (id, workspace_id, title)
             SELECT 't' || lpad(n::text, 4, '0'), 'ws1', repeat('x', 1000)
             FROM generate_series(0, $1::int - 1) n",
            &[&(rows as i32)],
        )
        .await
        .unwrap();
    PostgresChangeSource::new(pg.pool.clone(), schema).with_snapshot_part_bytes(200_000)
}

fn next_position(part: &RawSnapshotPart) -> &str {
    match &part.next {
        NextPart::At(position) => position,
        NextPart::Done { .. } => panic!("expected more parts"),
    }
}

/// The slice's rows as a client would have them after storing `parts` and replaying the changes
/// since.
async fn replay_over_parts(
    source: &PostgresChangeSource,
    slice: &SliceId,
    parts: Vec<RawSnapshotPart>,
) -> BTreeMap<String, RowMap> {
    let cursor = parts[0].cursor;
    let mut rows: BTreeMap<String, RowMap> = parts
        .into_iter()
        .flat_map(|part| part.tables)
        .flat_map(|(_, rows)| rows)
        .map(|(id, json)| (id, serde_json::from_str(&json).unwrap()))
        .collect();
    for tx in source.read_changes(slice, cursor, 1000).await.unwrap() {
        for op in tx.ops {
            match op {
                RowOp::Upsert { id, row, .. } => {
                    rows.insert(id, row);
                }
                RowOp::Delete { id, .. } => {
                    rows.remove(&id);
                }
                RowOp::Patch { .. } => panic!("capture triggers send whole rows"),
            }
        }
    }
    rows
}

#[tokio::test]
async fn snapshot_parts_read_between_changes_converge() {
    let pg = TempPostgres::start().await;
    let source = source_with_many_tasks(&pg, 1000).await;
    let slice = SliceId::new("workspace:ws1");
    let client = pg.pool.get().await.unwrap();

    let first = source.read_snapshot_part(&slice, None).await.unwrap();
    let cursor = first.cursor;
    let mut position = next_position(&first).to_string();
    let mut parts = vec![first];
    let mut changes = [
        // Rows in the part already read, and rows still to come.
        "UPDATE tasks SET title = 'changed' WHERE id IN ('t0001', 't0900')",
        "DELETE FROM tasks WHERE id IN ('t0002', 't0901')",
        "INSERT INTO tasks (id, workspace_id, title) VALUES ('t0001b', 'ws1', 'new'), ('t0902b', 'ws1', 'new')",
    ]
    .into_iter();
    loop {
        if let Some(sql) = changes.next() {
            client.batch_execute(sql).await.unwrap();
        }
        let part = source
            .read_snapshot_part(&slice, Some(&position))
            .await
            .unwrap();
        assert!(part.resumed);
        assert_eq!(part.cursor, cursor);
        let next = part.next.clone();
        parts.push(part);
        match next {
            NextPart::At(next) => position = next,
            NextPart::Done { .. } => break,
        }
    }
    assert!(parts.len() > 4, "only {} parts", parts.len());

    let rows = replay_over_parts(&source, &slice, parts).await;
    let expected: BTreeMap<String, RowMap> = source
        .read_snapshot(&slice)
        .await
        .unwrap()
        .tables
        .remove("tasks")
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(rows.len(), 1000);
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn a_later_snapshot_part_settles_only_requests_up_to_its_cursor() {
    let pg = TempPostgres::start().await;
    let source = source_with_many_tasks(&pg, 300).await;
    let slice = SliceId::new("workspace:ws1");
    let mut conn = pg.connect_raw().await;
    let mut settle = async |request: &str| {
        let tx = conn.transaction().await.unwrap();
        let op = RowOp::Delete {
            table: "tasks".into(),
            id: "none".into(),
        };
        write_tx(&tx, &slice, Some(&RequestId::new(request)), &[op])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    };

    settle("before").await;
    let first = source.read_snapshot_part(&slice, None).await.unwrap();
    settle("after").await;
    let mut position = next_position(&first).to_string();
    let settled = loop {
        let part = source
            .read_snapshot_part(&slice, Some(&position))
            .await
            .unwrap();
        match part.next {
            NextPart::At(next) => position = next,
            NextPart::Done {
                settled_request_ids,
            } => break settled_request_ids,
        }
    };
    assert_eq!(settled, vec![RequestId::new("before")]);
}

#[tokio::test]
async fn a_snapshot_starts_over_when_its_position_no_longer_fits() {
    let pg = TempPostgres::start().await;
    let source = source_with_many_tasks(&pg, 300).await;
    let slice = SliceId::new("workspace:ws1");
    let first = source.read_snapshot_part(&slice, None).await.unwrap();
    let position = next_position(&first).to_string();
    let first_rows = |part: &RawSnapshotPart| part.tables[0].1[0].0.clone();

    let resumed = source
        .read_snapshot_part(&slice, Some(&position))
        .await
        .unwrap();
    assert!(resumed.resumed);
    assert_ne!(first_rows(&resumed), "t0000");

    // Not a position.
    let restarted = source
        .read_snapshot_part(&slice, Some("elsewhere"))
        .await
        .unwrap();
    assert!(!restarted.resumed);
    assert_eq!(first_rows(&restarted), "t0000");

    // The rows are projected differently now.
    let mut changed = SnapshotSchema::new();
    let columns = vec!["id".into(), "title".into()];
    changed
        .register_prefix(
            "workspace",
            vec![TableSnapshotSpec::new("tasks", "id", columns, "workspace_id").unwrap()],
        )
        .unwrap();
    let reconfigured = PostgresChangeSource::new(pg.pool.clone(), changed);
    let restarted = reconfigured
        .read_snapshot_part(&slice, Some(&position))
        .await
        .unwrap();
    assert!(!restarted.resumed);
    assert_eq!(first_rows(&restarted), "t0000");

    // The changes since the first part were pruned.
    let client = pg.pool.get().await.unwrap();
    client
        .batch_execute("INSERT INTO tasks (id, workspace_id, title) VALUES ('u', 'ws1', 'x')")
        .await
        .unwrap();
    source.tail_committed(0, 100).await.unwrap();
    client
        .batch_execute("UPDATE sync_outbox_meta SET retention_floor = last_published_seq")
        .await
        .unwrap();
    let restarted = source
        .read_snapshot_part(&slice, Some(&position))
        .await
        .unwrap();
    assert!(!restarted.resumed);
    assert!(restarted.cursor > first.cursor);
}

#[tokio::test]
async fn same_row_concurrent_updates_preserve_commit_order_not_xid_order() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    {
        let client = pg.pool.get().await.unwrap();
        warpsync_postgres::apply_capture_triggers(&client, &schema)
            .await
            .unwrap();
    }
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    // Seed two rows in the same slice.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title, done) VALUES
                 ('t1', 'ws1', 'initial', false),
                 ('t_other', 'ws1', 'seed', false)",
                &[],
            )
            .await
            .unwrap();
    }

    // Take initial client snapshot and baseline tailer watermark.
    let (wm0, _) = source.tail_committed(0, 100).await.unwrap();
    let snap = source.read_snapshot(&slice).await.unwrap();
    let mut client_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in snap.tables {
        let entry = client_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }

    let mut conn1 = pg.connect_raw().await;
    let mut conn2 = pg.connect_raw().await;

    // tx1 acquires the LOWER xid by writing to t_other first, and stays open.
    let tx1 = conn1.transaction().await.unwrap();
    tx1.execute("UPDATE tasks SET title = 'other-by-tx1' WHERE id = 't_other'", &[])
        .await
        .unwrap();
    let xid1: i64 = tx1
        .query_one("SELECT pg_current_xact_id()::text::bigint", &[])
        .await
        .unwrap()
        .get(0);

    // tx2 acquires a HIGHER xid, updates t1 to 'from-tx2', and commits FIRST.
    let tx2 = conn2.transaction().await.unwrap();
    tx2.execute("UPDATE tasks SET title = 'from-tx2' WHERE id = 't1'", &[])
        .await
        .unwrap();
    let xid2: i64 = tx2
        .query_one("SELECT pg_current_xact_id()::text::bigint", &[])
        .await
        .unwrap()
        .get(0);
    tx2.commit().await.unwrap();
    assert!(xid1 < xid2, "expected xid1 ({xid1}) < xid2 ({xid2})");

    // Now tx1 (still holding the lower xid1) updates the SAME row t1 to 'from-tx1' and commits SECOND.
    tx1.execute("UPDATE tasks SET title = 'from-tx1' WHERE id = 't1'", &[])
        .await
        .unwrap();
    tx1.commit().await.unwrap();

    // Replay deltas via read_changes onto client_state.
    let deltas = source.read_changes(&slice, snap.cursor, 100).await.unwrap();
    assert_eq!(deltas.len(), 2, "expected both tx2 and tx1 deltas, got {deltas:?}");
    for tx in &deltas {
        for op in &tx.ops {
            apply_row_op(&mut client_state, op);
        }
    }

    // Also verify tail_committed delivers the exact same commit order.
    let (_wm1, tailed) = source.tail_committed(wm0, 100).await.unwrap();
    assert_eq!(tailed.len(), 2);
    assert_eq!(tailed, deltas);

    // Client state MUST converge to Postgres's authoritative state ('from-tx1'), NOT stale 'from-tx2'!
    let fresh = source.read_snapshot(&slice).await.unwrap();
    let mut auth_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in fresh.tables {
        let entry = auth_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }
    assert_eq!(auth_state["tasks"]["t1"]["title"], json!("from-tx1"));
    assert_eq!(
        client_state, auth_state,
        "client diverged from Postgres on same-row concurrent update (xid order != commit order)"
    );
}

#[tokio::test]
async fn three_tx_open_middle_xid_preserves_commit_order_without_hol_blocking() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    {
        let client = pg.pool.get().await.unwrap();
        warpsync_postgres::apply_capture_triggers(&client, &schema)
            .await
            .unwrap();
    }
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slice = SliceId::new("workspace:ws1");

    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title, done) VALUES
                 ('t1', 'ws1', 'init', false),
                 ('t_x', 'ws1', 'x', false),
                 ('t_z', 'ws1', 'z', false)",
                &[],
            )
            .await
            .unwrap();
    }

    let (mut wm, _) = source.tail_committed(0, 100).await.unwrap();
    let snap = source.read_snapshot(&slice).await.unwrap();
    let mut client_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in snap.tables {
        let entry = client_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }

    let mut c1 = pg.connect_raw().await;
    let mut c_mid = pg.connect_raw().await;
    let mut c2 = pg.connect_raw().await;

    // 1. tx1 acquires lowest xid (100) by writing t_x and stays open.
    let tx1 = c1.transaction().await.unwrap();
    tx1.execute("UPDATE tasks SET title = 'x-by-tx1' WHERE id = 't_x'", &[])
        .await
        .unwrap();

    // 2. tx_mid acquires middle xid (101) by writing t_z and STAYS OPEN across tx2 & tx1 commits.
    let tx_mid = c_mid.transaction().await.unwrap();
    tx_mid
        .execute("UPDATE tasks SET title = 'z-by-mid' WHERE id = 't_z'", &[])
        .await
        .unwrap();

    // 3. tx2 acquires highest xid (102), updates t1 = 'from-tx2', and commits FIRST.
    let tx2 = c2.transaction().await.unwrap();
    tx2.execute("UPDATE tasks SET title = 'from-tx2' WHERE id = 't1'", &[])
        .await
        .unwrap();
    tx2.commit().await.unwrap();

    // 4. tx1 (lowest xid) now updates the SAME row t1 = 'from-tx1' and commits SECOND.
    tx1.execute("UPDATE tasks SET title = 'from-tx1' WHERE id = 't1'", &[])
        .await
        .unwrap();
    tx1.commit().await.unwrap();

    // 5. Tail WHILE tx_mid is STILL OPEN!
    let (wm1, batch1) = source.tail_committed(wm, 100).await.unwrap();
    wm = wm1;
    for tx in batch1 {
        for op in &tx.ops {
            apply_row_op(&mut client_state, op);
        }
    }

    // 6. Now tx_mid commits; tail again.
    tx_mid.commit().await.unwrap();
    let (_wm2, batch2) = source.tail_committed(wm, 100).await.unwrap();
    for tx in batch2 {
        for op in &tx.ops {
            apply_row_op(&mut client_state, op);
        }
    }

    // Client MUST converge to Postgres ('from-tx1'), NOT stale 'from-tx2'!
    let fresh = source.read_snapshot(&slice).await.unwrap();
    let mut auth_state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
    for (table, rows) in fresh.tables {
        let entry = auth_state.entry(table).or_default();
        for (id, row) in rows {
            entry.insert(id, row);
        }
    }
    assert_eq!(auth_state["tasks"]["t1"]["title"], json!("from-tx1"));
    assert_eq!(
        client_state, auth_state,
        "3-tx open-middle-xid caused silent divergence from Postgres"
    );
}

#[tokio::test]
async fn randomized_concurrent_mvcc_same_row_chaos_converges_exactly() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    {
        let client = pg.pool.get().await.unwrap();
        warpsync_postgres::apply_capture_triggers(&client, &schema)
            .await
            .unwrap();
    }
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let slices = [SliceId::new("workspace:ws1"), SliceId::new("workspace:ws2")];
    let row_ids = ["r0", "r1", "r2", "r3"];

    // 4 independent Postgres connections so transactions overlap with out-of-order commits
    // and heavy same-row contention under READ COMMITTED.
    let mut conns = Vec::new();
    for _ in 0..4 {
        conns.push(pg.connect_raw().await);
    }
    let mut in_tx = [false; 4];

    type TableRowsMap = BTreeMap<String, BTreeMap<String, RowMap>>;

    // Live tailer client tracking both slices from cursor 0.
    let mut tail_wm: u64 = 0;
    let mut tail_state: BTreeMap<SliceId, TableRowsMap> = BTreeMap::new();
    // Mid-flight snapshots taken while transactions are open; each must converge after delta replay.
    let mut mid_snapshots: Vec<(SliceId, u64, TableRowsMap)> = Vec::new();

    // Deterministic SplitMix64 PRNG.
    let mut rng_state: u64 = 0xdead_beef_cafe_babe;
    let mut next_u64 = || -> u64 {
        rng_state = rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };

    for step in 0..120usize {
        let action = (next_u64() % 100) as usize;
        match action {
            // Begin a transaction on an idle connection and immediately acquire an xid via an
            // unrelated scratch update or row write so older xids stay open while newer ones commit.
            0..25 => {
                let ci = (next_u64() as usize) % conns.len();
                if !in_tx[ci] {
                    conns[ci].batch_execute("BEGIN").await.unwrap();
                    in_tx[ci] = true;
                    // Acquire xid early on a connection-owned row so it never deadlocks on BEGIN.
                    let anchor_id = format!("anchor-{ci}");
                    let title = format!("a-{step}");
                    conns[ci]
                        .execute(
                            "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, 'ws1', $2, false) \
                             ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title",
                            &[&anchor_id, &title],
                        )
                        .await
                        .unwrap();
                }
            }
            // Write/update/move/delete one of the 4 hot shared rows using NOWAIT-safe non-blocking
            // check or short lock_timeout so the single test task never self-deadlocks across 2 conns.
            25..65 => {
                let ci = (next_u64() as usize) % conns.len();
                let rid = row_ids[(next_u64() as usize) % row_ids.len()];
                let ws = if next_u64() % 2 == 0 { "ws1" } else { "ws2" };
                let title = format!("s{step}-c{ci}");
                let done = (step % 2) == 0;
                let op_kind = next_u64() % 3;

                if in_tx[ci] {
                    // Use a savepoint + short lock_timeout so if another open connection holds
                    // this row lock, we gracefully skip rather than deadlocking the single task.
                    conns[ci]
                        .batch_execute("SAVEPOINT sp_op; SET LOCAL lock_timeout = '10ms';")
                        .await
                        .unwrap();
                    let res = match op_kind {
                        0 => conns[ci]
                            .execute(
                                "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4) \
                                 ON CONFLICT (id) DO UPDATE SET workspace_id = EXCLUDED.workspace_id, title = EXCLUDED.title, done = EXCLUDED.done",
                                &[&rid, &ws, &title, &done],
                            )
                            .await,
                        1 => conns[ci]
                            .execute(
                                "UPDATE tasks SET workspace_id = $2, title = $3, done = $4 WHERE id = $1",
                                &[&rid, &ws, &title, &done],
                            )
                            .await,
                        _ => conns[ci]
                            .execute("DELETE FROM tasks WHERE id = $1", &[&rid])
                            .await,
                    };
                    match res {
                        Ok(_) => {
                            conns[ci]
                                .batch_execute("RELEASE SAVEPOINT sp_op")
                                .await
                                .unwrap();
                        }
                        Err(_) => {
                            conns[ci]
                                .batch_execute("ROLLBACK TO SAVEPOINT sp_op; RELEASE SAVEPOINT sp_op")
                                .await
                                .unwrap();
                        }
                    }
                } else {
                    // Autocommit write (short lock_timeout in case an open tx holds the row).
                    let _ = conns[ci]
                        .batch_execute("SET lock_timeout = '10ms'")
                        .await;
                    let _ = match op_kind {
                        0 => conns[ci]
                            .execute(
                                "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4) \
                                 ON CONFLICT (id) DO UPDATE SET workspace_id = EXCLUDED.workspace_id, title = EXCLUDED.title, done = EXCLUDED.done",
                                &[&rid, &ws, &title, &done],
                            )
                            .await,
                        1 => conns[ci]
                            .execute(
                                "UPDATE tasks SET workspace_id = $2, title = $3, done = $4 WHERE id = $1",
                                &[&rid, &ws, &title, &done],
                            )
                            .await,
                        _ => conns[ci]
                            .execute("DELETE FROM tasks WHERE id = $1", &[&rid])
                            .await,
                    };
                    let _ = conns[ci].batch_execute("SET lock_timeout = '0'").await;
                }
            }
            // Commit or roll back an open transaction (out-of-order commits!).
            65..85 => {
                let ci = (next_u64() as usize) % conns.len();
                if in_tx[ci] {
                    if next_u64() % 5 == 0 {
                        conns[ci].batch_execute("ROLLBACK").await.unwrap();
                    } else {
                        conns[ci].batch_execute("COMMIT").await.unwrap();
                    }
                    in_tx[ci] = false;
                }
            }
            // Tail committed transactions with small page limit (1..=3).
            85..95 => {
                let limit = 1 + ((next_u64() as usize) % 3);
                let (next_wm, txs) = source.tail_committed(tail_wm, limit).await.unwrap();
                for tx in txs {
                    let entry = tail_state.entry(tx.slice.clone()).or_default();
                    for op in &tx.ops {
                        apply_row_op(entry, op);
                    }
                }
                tail_wm = next_wm;
            }
            // Take a mid-flight REPEATABLE READ snapshot while concurrent txs may be open!
            _ => {
                let slice = slices[(next_u64() as usize) % slices.len()].clone();
                let snap = source.read_snapshot(&slice).await.unwrap();
                let mut state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
                for (table, rows) in snap.tables {
                    let entry = state.entry(table).or_default();
                    for (id, row) in rows {
                        entry.insert(id, row);
                    }
                }
                mid_snapshots.push((slice, snap.cursor, state));
            }
        }
    }

    // Commit all remaining open transactions so Postgres reaches a quiescent final state.
    for ci in 0..conns.len() {
        if in_tx[ci] {
            conns[ci].batch_execute("COMMIT").await.unwrap();
            in_tx[ci] = false;
        }
    }

    // Drain remaining live tailer batches in small pages.
    loop {
        let (next_wm, txs) = source.tail_committed(tail_wm, 3).await.unwrap();
        let empty = txs.is_empty();
        for tx in txs {
            let entry = tail_state.entry(tx.slice.clone()).or_default();
            for op in &tx.ops {
                apply_row_op(entry, op);
            }
        }
        tail_wm = next_wm;
        if empty {
            break;
        }
    }

    // Read authoritative final state per slice directly from Postgres.
    let mut auth_by_slice: BTreeMap<SliceId, BTreeMap<String, BTreeMap<String, RowMap>>> =
        BTreeMap::new();
    for slice in &slices {
        let fresh = source.read_snapshot(slice).await.unwrap();
        let mut state: BTreeMap<String, BTreeMap<String, RowMap>> = BTreeMap::new();
        for (table, rows) in fresh.tables {
            let entry = state.entry(table).or_default();
            for (id, row) in rows {
                entry.insert(id, row);
            }
        }
        // Drop empty table maps for clean comparison.
        state.retain(|_, rows| !rows.is_empty());
        auth_by_slice.insert(slice.clone(), state);
    }

    // 1. Live tailer state MUST match Postgres byte-for-byte on every slice.
    for slice in &slices {
        let mut got = tail_state.get(slice).cloned().unwrap_or_default();
        got.retain(|_, rows| !rows.is_empty());
        assert_eq!(
            got, auth_by_slice[slice],
            "live tailer diverged from Postgres on {slice:?} under concurrent MVCC chaos"
        );
    }

    // 2. Every mid-flight snapshot + subsequent read_changes replay MUST match Postgres byte-for-byte!
    for (idx, (slice, snap_cursor, mut snap_state)) in mid_snapshots.into_iter().enumerate() {
        let mut cur = snap_cursor;
        loop {
            let deltas = source.read_changes(&slice, cur, 5).await.unwrap();
            if deltas.is_empty() {
                break;
            }
            for tx in deltas {
                cur = tx.cursor;
                for op in &tx.ops {
                    apply_row_op(&mut snap_state, op);
                }
            }
        }
        snap_state.retain(|_, rows| !rows.is_empty());
        assert_eq!(
            snap_state, auth_by_slice[&slice],
            "mid-flight snapshot #{idx} (cursor={snap_cursor}) + deltas diverged from Postgres on {slice:?}"
        );
    }
}

#[tokio::test]
async fn unchanged_slices_reports_only_quiet_slices_with_retained_cursors() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let quiet = SliceId::new("workspace:quiet");
    let busy = SliceId::new("workspace:busy");
    let never_written = SliceId::new("workspace:never");

    let mut conn = pg.connect_raw().await;
    for (slice, id) in [(&quiet, "q1"), (&busy, "b1"), (&busy, "b2")] {
        let tx = conn.transaction().await.unwrap();
        let op = RowOp::Upsert {
            table: "tasks".into(),
            id: id.into(),
            row: make_task_row(id, "ws", "title", false),
        };
        write_tx(&tx, slice, None, std::slice::from_ref(&op)).await.unwrap();
        tx.commit().await.unwrap();
    }
    let (_, txs) = source.tail_committed(0, 100).await.unwrap();
    let [q1, b1, b2] = [txs[0].cursor, txs[1].cursor, txs[2].cursor];

    let unchanged = source
        .unchanged_slices(&[
            (quiet.clone(), q1),
            (busy.clone(), b1),
            (never_written.clone(), q1),
        ])
        .await
        .unwrap();
    assert_eq!(unchanged, [quiet.clone(), never_written].into());
    assert_eq!(
        source.unchanged_slices(&[(busy.clone(), b2)]).await.unwrap(),
        [busy].into()
    );

    // A cursor behind the retention floor cannot vouch for anything.
    source.prune_up_to(b2).await.unwrap();
    assert!(source.unchanged_slices(&[(quiet, q1)]).await.unwrap().is_empty());
}

/// Before `published_seq`, cursors were transaction ids, and a snapshot's cursor was the newest
/// finished transaction in the whole database, not just in the outbox.
#[tokio::test]
async fn upgrading_a_transaction_id_outbox_never_hides_changes_from_existing_cursors() {
    let pg = TempPostgres::start().await;
    let schema = setup_tasks_table(&pg.pool).await;
    let slice = SliceId::new("workspace:old");
    let mut conn = pg.connect_raw().await;
    conn.batch_execute(
        "DROP TABLE sync_outbox, sync_outbox_meta;
         DROP SEQUENCE sync_outbox_write_seq;
         CREATE TABLE sync_outbox (
             xid BIGINT NOT NULL,
             slice TEXT NOT NULL,
             ops JSONB NOT NULL,
             request_id TEXT,
             created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
             PRIMARY KEY (xid, slice)
         );
         CREATE TABLE sync_outbox_meta (
             id SMALLINT PRIMARY KEY CHECK (id = 1),
             retention_floor BIGINT NOT NULL DEFAULT 0
         );
         INSERT INTO sync_outbox_meta VALUES (1, 0);
         INSERT INTO sync_outbox (xid, slice, ops)
         VALUES (pg_current_xact_id()::text::bigint, 'workspace:old', '[]');",
    )
    .await
    .unwrap();
    // Writes to tables that are not synced use up transaction ids too.
    for _ in 0..20 {
        conn.execute("SELECT pg_current_xact_id()", &[]).await.unwrap();
    }
    let client_cursor: i64 = conn
        .query_one(
            "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint - 1",
            &[],
        )
        .await
        .unwrap()
        .get(0);

    migrate_pool(&pg.pool).await.unwrap();
    let tx = conn.transaction().await.unwrap();
    let op = RowOp::Upsert {
        table: "tasks".into(),
        id: "new".into(),
        row: make_task_row("new", "old", "after the upgrade", false),
    };
    write_tx(&tx, &slice, None, std::slice::from_ref(&op)).await.unwrap();
    tx.commit().await.unwrap();

    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let missed = source
        .read_changes(&slice, client_cursor as u64, 100)
        .await
        .unwrap();
    assert_eq!(missed.len(), 1);
    assert_eq!(missed[0].ops, vec![op]);
}

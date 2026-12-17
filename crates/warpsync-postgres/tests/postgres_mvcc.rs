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
    AsyncChangeSource, RequestId, RowMap, RowOp, SliceId, SourceError,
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

    // While tx1 is still open, pg_snapshot_xmin <= xid1, so BOTH tail_committed and read_changes
    // MUST hide tx2 (preventing a skipped-commit gap when tx1 commits later).
    let (wm_while_open, tailed_while_open) = source.tail_committed(wm0, 100).await.unwrap();
    assert!(
        tailed_while_open.is_empty(),
        "tx2 must be hidden behind xmin while tx1 is open, got {tailed_while_open:?}"
    );
    assert!(
        wm_while_open < xid1,
        "watermark ({wm_while_open}) must not advance past open xid1 ({xid1})"
    );

    let sliced_while_open = source.read_changes(&slice, wm0, 100).await.unwrap();
    assert!(
        sliced_while_open.is_empty(),
        "read_changes must also hide tx2 while tx1 is open"
    );

    // Now commit tx1: BOTH tx1 and tx2 must appear in strict xid order [xid1, xid2].
    tx1.commit().await.unwrap();

    let (wm_after, tailed) = source.tail_committed(wm_while_open, 100).await.unwrap();
    assert_eq!(tailed.len(), 2);
    assert_eq!(tailed[0].cursor, xid1);
    assert_eq!(tailed[0].tx_id, xid1);
    assert_eq!(tailed[0].request_id, Some(RequestId::new("req-1")));
    assert_eq!(tailed[0].ops, vec![op1.clone()]);
    assert_eq!(tailed[1].cursor, xid2);
    assert_eq!(tailed[1].tx_id, xid2);
    assert_eq!(tailed[1].request_id, Some(RequestId::new("req-2")));
    assert_eq!(tailed[1].ops, vec![op2.clone()]);
    assert_eq!(wm_after, xid2);

    let sliced_after = source.read_changes(&slice, wm0, 100).await.unwrap();
    assert_eq!(sliced_after, tailed);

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
    assert_eq!(wm3, xid3);
    assert_eq!(
        multi_page.len(),
        2,
        "multi-slice tx must not be split across pages when limit = 1"
    );
    assert_eq!(multi_page[0].slice, SliceId::new("workspace:ws1"));
    assert_eq!(multi_page[1].slice, SliceId::new("workspace:ws2"));
    assert_eq!(multi_page[0].cursor, xid3);
    assert_eq!(multi_page[1].cursor, xid3);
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

    // Replay all changes strictly after snapshot.cursor.
    let deltas = source
        .read_changes(&slice, snapshot.cursor, 100)
        .await
        .unwrap();
    assert!(
        deltas.len() >= 3,
        "expected tx_old, tx_new, and tx_mutate in deltas, got {}",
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

    // Prune up to xid2.
    let effective_floor = source.prune_up_to(xid2).await.unwrap();
    assert_eq!(effective_floor, xid2);
    assert_eq!(source.retention_floor().await.unwrap(), xid2);

    // Stale cursor xid1 < xid2 triggers CursorExpired on both read_changes and tail_committed.
    let err = source.read_changes(&slice, xid1, 100).await.unwrap_err();
    assert_eq!(
        err,
        SourceError::CursorExpired {
            slice: slice.clone(),
            cursor: xid1,
            min_retained: xid2,
        }
    );

    let tail_err = source.tail_committed(xid1, 100).await.unwrap_err();
    assert_eq!(
        tail_err,
        SourceError::CursorExpired {
            slice: SliceId::new("*"),
            cursor: xid1,
            min_retained: xid2,
        }
    );

    // Cursor right at retention_floor (xid2) still succeeds and returns xid3.
    let remaining = source.read_changes(&slice, xid2, 100).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].cursor, xid3);

    // Snapshot recovers cleanly with all 3 rows, valid cursor >= xid3, and all settled_request_ids
    // (including req-1 and req-2 whose heavy outbox payloads were pruned, preserved in sync_settled_requests).
    let snap = source.read_snapshot(&slice).await.unwrap();
    assert!(snap.cursor >= xid3);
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

    // Clamping safety: prune_up_to(u64::MAX) while an open tx exists MUST NOT advance past xmin - 1.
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
    assert!(
        clamped < open_xid,
        "pruner must clamp to xmin - 1 ({clamped}) < open_xid ({open_xid})"
    );
    open_tx.commit().await.unwrap();

    // The newly committed tx must still be readable right after the clamped floor!
    let post_clamp = source.read_changes(&slice, clamped, 100).await.unwrap();
    assert_eq!(post_clamp.len(), 1);
    assert_eq!(post_clamp[0].cursor, open_xid);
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

    // Prune outbox entries older than 1 hour -> prunes up to xid2, leaves xid3 intact.
    let floor = source.prune_older_than(3600).await.unwrap();
    assert_eq!(floor, Some(xid2));
    assert_eq!(source.retention_floor().await.unwrap(), xid2);

    let remaining = source.read_changes(&slice, xid2, 100).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].cursor, xid3);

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

    // Multi-slice pagination: limit = 1 distinct xid must return BOTH slices of xid1 without splitting.
    let (wm1, page1) = source.tail_committed(wm0, 1).await.unwrap();
    assert_eq!(wm1, xid1_a);
    assert_eq!(page1.len(), 2);
    assert_eq!(page1[0].slice, s1);
    assert_eq!(page1[0].ops.len(), 2);
    assert_eq!(page1[0].request_id, Some(RequestId::new("req-multi-1")));
    assert_eq!(page1[1].slice, s2);
    assert_eq!(page1[1].ops.len(), 1);

    // Second page fetches xid2.
    let (wm2, page2) = source.tail_committed(wm1, 1).await.unwrap();
    assert_eq!(wm2, xid2);
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].slice, s1);
    assert_eq!(page2[0].request_id, None);

    // Prune past wm0 and confirm limit == 0 still reports CursorExpired on both endpoints.
    let floor = source.prune_up_to(xid2).await.unwrap();
    assert!(floor >= xid1_a);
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
async fn postgres_read_snapshot_raw_matches_read_snapshot_identically() {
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
    let raw = source.read_snapshot_raw(&slice).await.unwrap();

    assert_eq!(raw.slice, typed.slice);
    assert_eq!(raw.settled_request_ids, typed.settled_request_ids);
    assert_eq!(raw.tables.len(), typed.tables.len());

    for (table, typed_rows) in &typed.tables {
        let raw_rows = raw
            .tables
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

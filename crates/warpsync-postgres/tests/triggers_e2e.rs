//! Phase 6 Postgres E2E tests against ephemeral Postgres 18:
//! 1. Trigger INSERT, bulk 20-row UPDATE (single sync_outbox row per scope), and DELETE
//! 2. Scope move (space_id s1 -> s2 emits Delete in space:s1 and Upsert in space:s2)
//! 3. Predicate transition (deleted_at NULL <-> now() moves row between active space and trash)
//! 4. Composite PK + composite scope (typed UUID/TEXT) + global static scope across BOTH snapshots and triggers
//! 5. Transaction-local `warpsync.request_id` recorded in both `sync_outbox` and `sync_settled_requests`
//! 6. Escape hatches `warpsync.suppress_outbox = '1'` and `warpsync.manual_outbox = '1'`
//! 7. `apply_capture_triggers` idempotency, `verify_capture_triggers` drift/disable detection, recovery, and `drop_capture_triggers`

use deadpool_postgres::{Config, Pool, Runtime};
use serde_json::json;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;
use tokio_postgres::NoTls;
use warpsync_postgres::{
    apply_capture_triggers, drop_capture_triggers, migrate_pool, read_snapshot_client,
    verify_capture_triggers, PgSyncError, PostgresChangeSource,
    SnapshotSchema, TableSnapshotSpec,
};
use warpsync_protocol::{AsyncChangeSource, NextPart, RequestId, RowOp, SliceId};

/// The JSON text of every row in `slice`'s snapshot, read a few bytes at a time.
async fn raw_tables(
    source: &PostgresChangeSource,
    slice: &SliceId,
) -> BTreeMap<String, Vec<(String, String)>> {
    let source = source.clone().with_snapshot_part_bytes(1);
    let mut tables: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    let mut position = None;
    loop {
        let part = source
            .read_snapshot_part(slice, position.as_deref())
            .await
            .unwrap();
        for (table, rows) in part.tables {
            tables.entry(table).or_default().extend(rows);
        }
        match part.next {
            NextPart::At(next) => position = Some(next),
            NextPart::Done { .. } => return tables,
        }
    }
}

struct TempPostgres {
    _dir: TempDir,
    data_dir: PathBuf,
    pg_ctl: PathBuf,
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
            pool,
        }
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

#[tokio::test]
async fn triggers_insert_bulk_update_delete_and_slice_moves() {
    let pg = TempPostgres::start().await;
    let client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                space_id TEXT,
                title TEXT NOT NULL,
                done BOOLEAN NOT NULL DEFAULT FALSE,
                secret_internal TEXT NOT NULL DEFAULT 'hidden'
            );",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "space",
            vec![TableSnapshotSpec::new(
                "tasks",
                "id",
                vec![
                    "id".into(),
                    "space_id".into(),
                    "title".into(),
                    "done".into(),
                ],
                "space_id",
            )
            .unwrap()],
        )
        .unwrap();

    let report = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(report.applied);
    assert_eq!(report.tables_configured, vec!["tasks"]);

    let source = PostgresChangeSource::new(pg.pool.clone(), schema);

    // 1. Insert 20 rows in one SQL statement -> MUST produce 1 sync_outbox row for space:s1!
    client
        .batch_execute(
            "INSERT INTO tasks (id, space_id, title, done)
             SELECT 't' || lpad(g::text, 2, '0'), 's1', 'Task ' || g::text, FALSE
             FROM generate_series(1, 20) AS g;",
        )
        .await
        .unwrap();

    let outbox_count: i64 = client
        .query_one("SELECT count(*) FROM sync_outbox WHERE slice = 'space:s1'", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        outbox_count, 1,
        "20-row INSERT must produce exactly 1 sync_outbox row"
    );

    let s1 = SliceId::new("space:s1");
    let changes = source.read_changes(&s1, 0, 100).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].ops.len(), 20);
    // Verify column projection excludes `secret_internal`.
    match &changes[0].ops[0] {
        RowOp::Upsert { table, id, row } => {
            assert_eq!(table, "tasks");
            assert_eq!(id, "t01");
            assert_eq!(row.get("title"), Some(&json!("Task 1")));
            assert!(
                !row.contains_key("secret_internal"),
                "unlisted columns must not leak into outbox row JSON"
            );
        }
        other => panic!("expected Upsert, got {other:?}"),
    }
    let after_insert_cursor = changes[0].cursor;

    // 2. Bulk 20-row UPDATE in one statement -> MUST produce exactly 1 new sync_outbox row for space:s1!
    client
        .batch_execute("UPDATE tasks SET done = TRUE WHERE space_id = 's1';")
        .await
        .unwrap();

    let changes_after_upd = source
        .read_changes(&s1, after_insert_cursor, 100)
        .await
        .unwrap();
    assert_eq!(
        changes_after_upd.len(),
        1,
        "20-row bulk UPDATE must produce exactly 1 sync_outbox row per scope"
    );
    assert_eq!(changes_after_upd[0].ops.len(), 20);
    for op in &changes_after_upd[0].ops {
        match op {
            RowOp::Upsert { row, .. } => assert_eq!(row.get("done"), Some(&json!(true))),
            other => panic!("expected Upsert on same-scope update, got {other:?}"),
        }
    }
    let after_upd_cursor = changes_after_upd[0].cursor;

    // 3. Scope move: space_id changes s1 -> s2 for t01 and t02.
    client
        .batch_execute("UPDATE tasks SET space_id = 's2' WHERE id IN ('t01', 't02');")
        .await
        .unwrap();

    let s2 = SliceId::new("space:s2");
    let s1_move = source.read_changes(&s1, after_upd_cursor, 100).await.unwrap();
    assert_eq!(s1_move.len(), 1);
    assert_eq!(
        s1_move[0].ops,
        vec![
            RowOp::Delete {
                table: "tasks".into(),
                id: "t01".into()
            },
            RowOp::Delete {
                table: "tasks".into(),
                id: "t02".into()
            },
        ]
    );

    let s2_move = source.read_changes(&s2, 0, 100).await.unwrap();
    assert_eq!(s2_move.len(), 1);
    assert_eq!(s2_move[0].ops.len(), 2);
    for (op, expected_id) in s2_move[0].ops.iter().zip(["t01", "t02"]) {
        match op {
            RowOp::Upsert { table, id, row } => {
                assert_eq!(table, "tasks");
                assert_eq!(id, expected_id);
                assert_eq!(row.get("space_id"), Some(&json!("s2")));
            }
            other => panic!("expected Upsert in destination scope, got {other:?}"),
        }
    }

    // 4. DELETE from space:s2.
    let s2_cursor = s2_move[0].cursor;
    client
        .batch_execute("DELETE FROM tasks WHERE id = 't01';")
        .await
        .unwrap();
    let s2_del = source.read_changes(&s2, s2_cursor, 100).await.unwrap();
    assert_eq!(s2_del.len(), 1);
    assert_eq!(
        s2_del[0].ops,
        vec![RowOp::Delete {
            table: "tasks".into(),
            id: "t01".into()
        }]
    );
}

#[tokio::test]
async fn predicate_transitions_move_rows_between_active_and_trash_slices() {
    let pg = TempPostgres::start().await;
    let client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                space_id TEXT NOT NULL,
                title TEXT NOT NULL,
                deleted_at TIMESTAMPTZ
            );",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    let active_spec = TableSnapshotSpec::new(
        "tasks",
        "id",
        vec![
            "id".into(),
            "workspace_id".into(),
            "space_id".into(),
            "title".into(),
        ],
        "space_id",
    )
    .unwrap()
    .with_filter_sql("deleted_at IS NULL")
    .unwrap();

    let trash_spec = TableSnapshotSpec::new(
        "tasks",
        "id",
        vec![
            "id".into(),
            "workspace_id".into(),
            "space_id".into(),
            "title".into(),
            "deleted_at".into(),
        ],
        "workspace_id",
    )
    .unwrap()
    .with_filter_sql("deleted_at IS NOT NULL")
    .unwrap();

    schema.register_prefix("space", vec![active_spec]).unwrap();
    schema.register_prefix("trash", vec![trash_spec]).unwrap();

    apply_capture_triggers(&client, &schema).await.unwrap();
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);

    let space_s1 = SliceId::new("space:s1");
    let trash_ws1 = SliceId::new("trash:ws1");

    // Insert active task -> appears in space:s1 only, NOT in trash:ws1.
    client
        .execute(
            "INSERT INTO tasks (id, workspace_id, space_id, title, deleted_at)
             VALUES ('t1', 'ws1', 's1', 'Draft', NULL)",
            &[],
        )
        .await
        .unwrap();

    let active_txs = source.read_changes(&space_s1, 0, 10).await.unwrap();
    assert_eq!(active_txs.len(), 1);
    assert!(matches!(&active_txs[0].ops[0], RowOp::Upsert { id, .. } if id == "t1"));
    assert!(source
        .read_changes(&trash_ws1, 0, 10)
        .await
        .unwrap()
        .is_empty());

    // Snapshot matches too.
    let snap_active = source.read_snapshot(&space_s1).await.unwrap();
    assert_eq!(snap_active.tables["tasks"].len(), 1);
    let snap_trash = source.read_snapshot(&trash_ws1).await.unwrap();
    assert!(snap_trash.tables["tasks"].is_empty());

    // Soft-delete: deleted_at NULL -> now().
    let c_active = active_txs[0].cursor;
    client
        .execute("UPDATE tasks SET deleted_at = now() WHERE id = 't1'", &[])
        .await
        .unwrap();

    let active_del = source.read_changes(&space_s1, c_active, 10).await.unwrap();
    assert_eq!(active_del.len(), 1);
    assert_eq!(
        active_del[0].ops,
        vec![RowOp::Delete {
            table: "tasks".into(),
            id: "t1".into()
        }]
    );

    let trash_add = source.read_changes(&trash_ws1, 0, 10).await.unwrap();
    assert_eq!(trash_add.len(), 1);
    assert!(matches!(&trash_add[0].ops[0], RowOp::Upsert { id, .. } if id == "t1"));

    // Snapshot now shows t1 in trash:ws1 and NOT in space:s1.
    assert!(source.read_snapshot(&space_s1).await.unwrap().tables["tasks"].is_empty());
    assert_eq!(
        source.read_snapshot(&trash_ws1).await.unwrap().tables["tasks"].len(),
        1
    );

    // Restore: deleted_at now() -> NULL.
    let c_active2 = active_del[0].cursor;
    let c_trash = trash_add[0].cursor;
    client
        .execute("UPDATE tasks SET deleted_at = NULL WHERE id = 't1'", &[])
        .await
        .unwrap();

    let active_restore = source.read_changes(&space_s1, c_active2, 10).await.unwrap();
    assert_eq!(active_restore.len(), 1);
    assert!(matches!(&active_restore[0].ops[0], RowOp::Upsert { id, .. } if id == "t1"));

    let trash_remove = source.read_changes(&trash_ws1, c_trash, 10).await.unwrap();
    assert_eq!(trash_remove.len(), 1);
    assert_eq!(
        trash_remove[0].ops,
        vec![RowOp::Delete {
            table: "tasks".into(),
            id: "t1".into()
        }]
    );
}

#[tokio::test]
async fn composite_pk_composite_slice_and_global_slice_snapshots_and_triggers() {
    let pg = TempPostgres::start().await;
    let mut client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE thread_reads (
                thread_id UUID NOT NULL,
                user_id TEXT NOT NULL,
                month TEXT NOT NULL,
                read_seq BIGINT NOT NULL,
                PRIMARY KEY (thread_id, user_id)
            );
            CREATE INDEX idx_thread_reads_scope ON thread_reads (thread_id, month);

            CREATE TABLE catalog_items (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE
            );",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    let reads_spec = TableSnapshotSpec::new_composite(
        "thread_reads",
        vec!["thread_id".into(), "user_id".into()],
        vec![
            "thread_id".into(),
            "user_id".into(),
            "month".into(),
            "read_seq".into(),
        ],
        vec!["thread_id".into(), "month".into()],
    )
    .unwrap();
    let catalog_spec = TableSnapshotSpec::new_global(
        "catalog_items",
        "id",
        vec!["id".into(), "name".into(), "active".into()],
    )
    .unwrap()
    .with_filter_sql("active = TRUE")
    .unwrap();

    schema
        .register_prefix("thread_month", vec![reads_spec])
        .unwrap();
    schema
        .register_prefix("catalog", vec![catalog_spec])
        .unwrap();

    apply_capture_triggers(&client, &schema).await.unwrap();
    let source = PostgresChangeSource::new(pg.pool.clone(), schema.clone());

    let t1 = "11111111-1111-1111-1111-111111111111";
    let t2 = "22222222-2222-2222-2222-222222222222";

    client
        .batch_execute(&format!(
            "INSERT INTO thread_reads (thread_id, user_id, month, read_seq) VALUES
                ('{t1}', 'u2', '2026-01', 10),
                ('{t1}', 'u1', '2026-01', 5),
                ('{t1}', 'u3', '2026-02', 20),
                ('{t2}', 'u1', '2026-01', 99);
             INSERT INTO catalog_items (id, name, active) VALUES
                ('c1', 'Widget', TRUE),
                ('c2', 'Deprecated', FALSE),
                ('c3', 'Gadget', TRUE);"
        ))
        .await
        .unwrap();

    // Verify composite slice + composite PK via both read_snapshot and read_snapshot_part.
    let tm_slice = SliceId::new(format!("thread_month:{t1}:2026-01"));
    let snap = read_snapshot_client(&mut client, &schema, &tm_slice)
        .await
        .unwrap();
    let raw_snap = raw_tables(&source, &tm_slice).await;

    let rows = &snap.tables["thread_reads"];
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, format!("{t1}:u1"));
    assert_eq!(rows[0].1.get("read_seq"), Some(&json!(5)));
    assert_eq!(rows[1].0, format!("{t1}:u2"));
    assert_eq!(rows[1].1.get("read_seq"), Some(&json!(10)));

    let raw_rows = &raw_snap["thread_reads"];
    assert_eq!(raw_rows.len(), 2);
    assert_eq!(raw_rows[0].0, format!("{t1}:u1"));
    let parsed_raw0: BTreeMap<String, serde_json::Value> =
        serde_json::from_str(&raw_rows[0].1).unwrap();
    assert_eq!(parsed_raw0, rows[0].1);

    // Verify composite slice mismatch returns PgSyncError::InvalidSlice!
    let bad_slice = SliceId::new(format!("thread_month:{t1}"));
    let err = read_snapshot_client(&mut client, &schema, &bad_slice)
        .await
        .unwrap_err();
    assert!(
        matches!(err, PgSyncError::InvalidSlice(_)),
        "expected InvalidSlice, got {err:?}"
    );

    // Verify trigger captured composite PK + composite slice in sync_outbox!
    let tm_changes = source.read_changes(&tm_slice, 0, 10).await.unwrap();
    assert_eq!(tm_changes.len(), 1);
    assert_eq!(tm_changes[0].ops.len(), 2);
    assert_eq!(tm_changes[0].ops[0].id(), format!("{t1}:u1"));
    assert_eq!(tm_changes[0].ops[1].id(), format!("{t1}:u2"));

    // Verify global static slice (`catalog:global`) via BOTH snapshots and triggers!
    let cat_slice = SliceId::new("catalog:global");
    let cat_snap = read_snapshot_client(&mut client, &schema, &cat_slice)
        .await
        .unwrap();
    let cat_raw = raw_tables(&source, &cat_slice).await;
    let cat_ids: Vec<&str> = cat_snap.tables["catalog_items"]
        .iter()
        .map(|(id, _)| id.as_str())
        .collect();
    assert_eq!(cat_ids, vec!["c1", "c3"]);
    let raw_cat_ids: Vec<&str> = cat_raw["catalog_items"]
        .iter()
        .map(|(id, _)| id.as_str())
        .collect();
    assert_eq!(raw_cat_ids, vec!["c1", "c3"]);

    let cat_changes = source.read_changes(&cat_slice, 0, 10).await.unwrap();
    assert_eq!(cat_changes.len(), 1);
    let trig_cat_ids: Vec<&str> = cat_changes[0].ops.iter().map(RowOp::id).collect();
    assert_eq!(trig_cat_ids, vec!["c1", "c3"]);
}

#[tokio::test]
async fn request_id_and_suppress_escape_hatches() {
    let pg = TempPostgres::start().await;
    let mut client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE notes (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                body TEXT NOT NULL
            );",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "workspace",
            vec![TableSnapshotSpec::new(
                "notes",
                "id",
                vec!["id".into(), "workspace_id".into(), "body".into()],
                "workspace_id",
            )
            .unwrap()],
        )
        .unwrap();

    apply_capture_triggers(&client, &schema).await.unwrap();
    let source = PostgresChangeSource::new(pg.pool.clone(), schema);
    let ws1 = SliceId::new("workspace:ws1");

    // 1. Plain SQL transaction setting `SET LOCAL warpsync.request_id = 'req-123'`.
    {
        let tx = client.transaction().await.unwrap();
        tx.batch_execute("SET LOCAL warpsync.request_id = 'req-123'")
            .await
            .unwrap();
        tx.execute(
            "INSERT INTO notes (id, workspace_id, body) VALUES ('n1', 'ws1', 'hello')",
            &[],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    let changes = source.read_changes(&ws1, 0, 10).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].request_id, Some(RequestId::new("req-123")));

    // Also present in sync_settled_requests and snapshot settled_request_ids!
    let settled_count: i64 = client
        .query_one(
            "SELECT count(*) FROM sync_settled_requests WHERE slice = 'workspace:ws1' AND request_id = 'req-123'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(settled_count, 1);

    let snap = source.read_snapshot(&ws1).await.unwrap();
    assert_eq!(snap.settled_request_ids, vec![RequestId::new("req-123")]);

    let after_req_cursor = changes[0].cursor;

    // 2. `SET LOCAL warpsync.suppress_outbox = '1'` suppresses outbox rows.
    {
        let tx = client.transaction().await.unwrap();
        tx.batch_execute("SET LOCAL warpsync.suppress_outbox = '1'")
            .await
            .unwrap();
        tx.execute(
            "INSERT INTO notes (id, workspace_id, body) VALUES ('n2', 'ws1', 'suppressed')",
            &[],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // 3. `SET LOCAL warpsync.manual_outbox = '1'` also suppresses outbox rows.
    {
        let tx = client.transaction().await.unwrap();
        tx.batch_execute("SET LOCAL warpsync.manual_outbox = '1'")
            .await
            .unwrap();
        tx.execute(
            "INSERT INTO notes (id, workspace_id, body) VALUES ('n3', 'ws1', 'manual')",
            &[],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    assert!(
        source
            .read_changes(&ws1, after_req_cursor, 10)
            .await
            .unwrap()
            .is_empty(),
        "suppressed transactions must not emit sync_outbox rows"
    );

    // Subsequent normal transaction works because SET LOCAL was transaction-scoped!
    client
        .execute(
            "INSERT INTO notes (id, workspace_id, body) VALUES ('n4', 'ws1', 'normal')",
            &[],
        )
        .await
        .unwrap();
    let after_normal = source
        .read_changes(&ws1, after_req_cursor, 10)
        .await
        .unwrap();
    assert_eq!(after_normal.len(), 1);
    assert_eq!(after_normal[0].request_id, None);
    assert_eq!(after_normal[0].ops[0].id(), "n4");
}

#[tokio::test]
async fn apply_idempotency_verify_drift_recovery_and_drop() {
    let pg = TempPostgres::start().await;
    let client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE items (id TEXT PRIMARY KEY, ws TEXT NOT NULL, val TEXT NOT NULL);
             CREATE TABLE extra (id TEXT PRIMARY KEY, ws TEXT NOT NULL, val TEXT NOT NULL);",
        )
        .await
        .unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix(
            "ws",
            vec![
                TableSnapshotSpec::new("items", "id", vec!["id".into(), "val".into()], "ws")
                    .unwrap(),
                TableSnapshotSpec::new("extra", "id", vec!["id".into(), "val".into()], "ws")
                    .unwrap(),
            ],
        )
        .unwrap();

    // Verify fails before triggers are applied.
    assert!(matches!(
        verify_capture_triggers(&client, &schema).await,
        Err(PgSyncError::TriggerVerification(_))
    ));

    // First apply installs triggers.
    let rep1 = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(rep1.applied);
    assert_eq!(rep1.tables_configured, vec!["extra", "items"]);
    assert!(rep1.triggers_dropped.is_empty());

    // Verify passes immediately after apply.
    verify_capture_triggers(&client, &schema).await.unwrap();

    // Second apply is idempotent fast-path (`applied == false`).
    let rep2 = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(!rep2.applied);
    assert_eq!(rep2.hash, rep1.hash);
    assert_eq!(rep2.tables_configured, rep1.tables_configured);

    // Manually drop one trigger -> verify fails, re-apply recovers!
    client
        .batch_execute("DROP TRIGGER warpsync_cap_upd_items ON items;")
        .await
        .unwrap();
    assert!(matches!(
        verify_capture_triggers(&client, &schema).await,
        Err(PgSyncError::TriggerVerification(_))
    ));

    let rep_recover = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(rep_recover.applied, "re-apply must detect missing trigger and restore it");
    verify_capture_triggers(&client, &schema).await.unwrap();

    // Manually disable one trigger -> verify fails, re-apply recovers!
    client
        .batch_execute("ALTER TABLE items DISABLE TRIGGER warpsync_cap_del_items;")
        .await
        .unwrap();
    assert!(matches!(
        verify_capture_triggers(&client, &schema).await,
        Err(PgSyncError::TriggerVerification(_))
    ));
    let rep_reenable = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(rep_reenable.applied);
    verify_capture_triggers(&client, &schema).await.unwrap();

    // Removing `extra` from schema drops its triggers on next apply!
    let mut reduced = SnapshotSchema::new();
    reduced
        .register_prefix(
            "ws",
            vec![
                TableSnapshotSpec::new("items", "id", vec!["id".into(), "val".into()], "ws")
                    .unwrap(),
            ],
        )
        .unwrap();
    let rep_reduced = apply_capture_triggers(&client, &reduced).await.unwrap();
    assert!(rep_reduced.applied);
    assert_eq!(rep_reduced.tables_configured, vec!["items"]);
    assert_eq!(rep_reduced.triggers_dropped.len(), 3);
    assert!(rep_reduced
        .triggers_dropped
        .iter()
        .all(|t| t.ends_with("_extra")));
    verify_capture_triggers(&client, &reduced).await.unwrap();

    // Explicit `drop_capture_triggers` removes remaining triggers and invalidates verification.
    let dropped = drop_capture_triggers(&client, &reduced).await.unwrap();
    assert_eq!(dropped.len(), 3);
    assert!(matches!(
        verify_capture_triggers(&client, &reduced).await,
        Err(PgSyncError::TriggerVerification(_))
    ));
}

#[tokio::test]
async fn target_table_column_expressions_and_timestamptz_sqlite_roundtrip() {
    use warpsync_protocol::ServerFrame;
    use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, SqliteClientStore, TableDef};

    let pg = TempPostgres::start().await;
    let mut client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE items (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            );",
        )
        .await
        .unwrap();

    let items_meta = TableSnapshotSpec::new(
        "items",
        "id",
        vec![
            "id".into(),
            "workspace_id".into(),
            "title".into(),
            "updated_at".into(),
        ],
        "workspace_id",
    )
    .unwrap();

    let item_contents = TableSnapshotSpec::new(
        "items",
        "id",
        vec![
            "id".into(),
            "workspace_id".into(),
            "body".into(),
            "updated_at".into(),
        ],
        "workspace_id",
    )
    .unwrap()
    .with_target_table("item_contents")
    .unwrap()
    .with_column_expression("body", r#"substring("body", 1, 10)"#)
    .unwrap();

    // Also verify a projection where `id` is omitted from `columns` (`!all_ids_in_columns`).
    let item_snippets = TableSnapshotSpec::new("items", "id", vec!["body".into()], "workspace_id")
        .unwrap()
        .with_target_table("item_snippets")
        .unwrap()
        .with_column_expression("body", r#"left("body", 5)"#)
        .unwrap();

    let mut schema = SnapshotSchema::new();
    schema
        .register_prefix("workspace", vec![items_meta, item_contents, item_snippets])
        .unwrap();

    // Only ONE physical table gets triggers (3 triggers total for all 3 projected wire tables).
    let report = apply_capture_triggers(&client, &schema).await.unwrap();
    assert!(report.applied);
    assert_eq!(report.tables_configured, vec!["items"]);

    let source = PostgresChangeSource::new(pg.pool.clone(), schema.clone());
    let ws1 = SliceId::new("workspace:ws1");

    // 1. INSERT into physical table `items`.
    client
        .execute(
            "INSERT INTO items (id, workspace_id, title, body, updated_at)
             VALUES ('i1', 'ws1', 'Doc One', '0123456789ABCDEF', '2026-12-16T23:45:00.123456+00:00'::timestamptz)",
            &[],
        )
        .await
        .unwrap();

    // Verify `read_snapshot_client` emits all 3 distinct wire tables without overwriting each other.
    let snap = read_snapshot_client(&mut client, &schema, &ws1)
        .await
        .unwrap();
    assert_eq!(snap.tables.len(), 3);
    assert_eq!(snap.tables["items"].len(), 1);
    assert_eq!(snap.tables["items"][0].0, "i1");
    assert_eq!(snap.tables["items"][0].1.get("title"), Some(&json!("Doc One")));
    assert!(!snap.tables["items"][0].1.contains_key("body"));

    assert_eq!(snap.tables["item_contents"].len(), 1);
    assert_eq!(snap.tables["item_contents"][0].0, "i1");
    assert_eq!(
        snap.tables["item_contents"][0].1.get("body"),
        Some(&json!("0123456789"))
    );
    assert!(!snap.tables["item_contents"][0].1.contains_key("title"));

    assert_eq!(snap.tables["item_snippets"].len(), 1);
    assert_eq!(snap.tables["item_snippets"][0].0, "i1");
    assert_eq!(
        snap.tables["item_snippets"][0].1.get("body"),
        Some(&json!("01234"))
    );

    // Verify `read_snapshot_part` emits identical wire tables & projected JSON.
    let raw_snap = raw_tables(&source, &ws1).await;
    assert_eq!(raw_snap.len(), 3);
    for target_table in ["items", "item_contents", "item_snippets"] {
        assert_eq!(raw_snap[target_table].len(), 1);
        let parsed: BTreeMap<String, serde_json::Value> =
            serde_json::from_str(&raw_snap[target_table][0].1).unwrap();
        assert_eq!(parsed, snap.tables[target_table][0].1);
    }

    // Verify INSERT capture trigger emitted all 3 wire tables in one outbox tx.
    let ins_changes = source.read_changes(&ws1, 0, 10).await.unwrap();
    assert_eq!(ins_changes.len(), 1);
    assert_eq!(ins_changes[0].ops.len(), 3);
    let ins_by_table: BTreeMap<&str, &RowOp> = ins_changes[0]
        .ops
        .iter()
        .map(|op| (op.table(), op))
        .collect();
    match ins_by_table["items"] {
        RowOp::Upsert { id, row, .. } => {
            assert_eq!(id, "i1");
            assert_eq!(row.get("title"), Some(&json!("Doc One")));
            assert!(!row.contains_key("body"));
        }
        other => panic!("expected items Upsert, got {other:?}"),
    }
    match ins_by_table["item_contents"] {
        RowOp::Upsert { id, row, .. } => {
            assert_eq!(id, "i1");
            assert_eq!(row.get("body"), Some(&json!("0123456789")));
        }
        other => panic!("expected item_contents Upsert, got {other:?}"),
    }
    match ins_by_table["item_snippets"] {
        RowOp::Upsert { id, row, .. } => {
            assert_eq!(id, "i1");
            assert_eq!(row.get("body"), Some(&json!("01234")));
        }
        other => panic!("expected item_snippets Upsert, got {other:?}"),
    }
    let after_ins_cursor = ins_changes[0].cursor;

    // 2. Round-trip snapshot into `warpsync_sqlite::SqliteClientStore` with `updated_at` as REAL epoch ms.
    let sqlite_schema = SchemaDef {
        tables: vec![
            TableDef::new(
                "items",
                vec![
                    ColumnDef::new("id", ColumnType::Text, false),
                    ColumnDef::new("workspace_id", ColumnType::Text, false),
                    ColumnDef::new("title", ColumnType::Text, false),
                    ColumnDef::new("updated_at", ColumnType::Real, false),
                ],
                vec![],
            ),
            TableDef::new(
                "item_contents",
                vec![
                    ColumnDef::new("id", ColumnType::Text, false),
                    ColumnDef::new("workspace_id", ColumnType::Text, false),
                    ColumnDef::new("body", ColumnType::Text, false),
                    ColumnDef::new("updated_at", ColumnType::Real, false),
                ],
                vec![],
            ),
        ],
    };
    let mut store = SqliteClientStore::open_in_memory(sqlite_schema).unwrap();
    let busy_timeout: i64 = store
        .connection()
        .query_row("PRAGMA busy_timeout", [], |r| r.get(0))
        .unwrap();
    assert!(
        busy_timeout >= 10_000,
        "expected busy_timeout >= 10000, got {busy_timeout}"
    );

    store
        .apply_frame(ServerFrame::Ready {
            slices_granted: vec![ws1.clone()],
            expires_at_ms: 0,
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotBegin {
            slice: ws1.clone(),
            cursor: snap.cursor,
            resumed: false,
        })
        .unwrap();
    for (table, rows) in &snap.tables {
        store
            .apply_frame(ServerFrame::SnapshotChunk {
                slice: ws1.clone(),
                table: table.clone(),
                rows: rows.clone(),
            })
            .unwrap();
    }
    store
        .apply_frame(ServerFrame::SnapshotEnd {
            slice: ws1.clone(),
            cursor: snap.cursor,
            settled_request_ids: snap.settled_request_ids.clone(),
        })
        .unwrap();

    let (title, updated_ms): (String, f64) = store
        .connection()
        .query_row(
            "SELECT title, updated_at FROM items WHERE id = 'i1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(title, "Doc One");
    assert_eq!(updated_ms, 1_797_464_700_123.0);

    let (body, content_updated_ms): (String, f64) = store
        .connection()
        .query_row(
            "SELECT body, updated_at FROM item_contents WHERE id = 'i1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(body, "0123456789");
    assert_eq!(content_updated_ms, 1_797_464_700_123.0);

    // 3. UPDATE physical table `items` -> verify trigger captures truncated expression + new TIMESTAMPTZ.
    client
        .execute(
            "UPDATE items
             SET title = 'Doc Updated',
                 body = 'ABCDEFGHIJKLMNO',
                 updated_at = '2026-12-17T00:00:00.500+00:00'::timestamptz
             WHERE id = 'i1'",
            &[],
        )
        .await
        .unwrap();

    let upd_changes = source.read_changes(&ws1, after_ins_cursor, 10).await.unwrap();
    assert_eq!(upd_changes.len(), 1);
    assert_eq!(upd_changes[0].ops.len(), 3);
    store
        .apply_frame(ServerFrame::Tx(upd_changes[0].clone()))
        .unwrap();

    let (title2, updated_ms2): (String, f64) = store
        .connection()
        .query_row(
            "SELECT title, updated_at FROM items WHERE id = 'i1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(title2, "Doc Updated");
    assert_eq!(updated_ms2, 1_797_465_600_500.0);

    let (body2, content_updated_ms2): (String, f64) = store
        .connection()
        .query_row(
            "SELECT body, updated_at FROM item_contents WHERE id = 'i1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(body2, "ABCDEFGHIJ");
    assert_eq!(content_updated_ms2, 1_797_465_600_500.0);

    // 4. DELETE physical table row -> verify trigger emits Delete for all 3 wire tables & SQLite deletes both.
    let after_upd_cursor = upd_changes[0].cursor;
    client
        .execute("DELETE FROM items WHERE id = 'i1'", &[])
        .await
        .unwrap();

    let del_changes = source.read_changes(&ws1, after_upd_cursor, 10).await.unwrap();
    assert_eq!(del_changes.len(), 1);
    assert_eq!(
        del_changes[0].ops,
        vec![
            RowOp::Delete {
                table: "items".into(),
                id: "i1".into()
            },
            RowOp::Delete {
                table: "item_contents".into(),
                id: "i1".into()
            },
            RowOp::Delete {
                table: "item_snippets".into(),
                id: "i1".into()
            },
        ]
    );

    store
        .apply_frame(ServerFrame::Tx(del_changes[0].clone()))
        .unwrap();
    let items_cnt: i64 = store
        .connection()
        .query_row("SELECT count(*) FROM items", [], |r| r.get(0))
        .unwrap();
    let contents_cnt: i64 = store
        .connection()
        .query_row("SELECT count(*) FROM item_contents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(items_cnt, 0);
    assert_eq!(contents_cnt, 0);
}

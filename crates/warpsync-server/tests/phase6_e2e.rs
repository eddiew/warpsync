//! Phase 6 server E2E tests against ephemeral Postgres 18:
//! - Plain Postgres INSERT via library-managed capture trigger wakes `warpsync-server` over
//!   `LISTEN/NOTIFY` with ZERO `/internal/wakeup` call (and a 60s fallback poll interval) and
//!   delivers `ServerFrame::Tx` to a connected WebSocket client immediately.
//! - `Subscribe` with `priority: 2` listed before `priority: 0` streams `priority: 0`'s snapshot
//!   completely before `priority: 2`'s snapshot (preserving stable order within equal priorities).
//! - Startup `verify_triggers: true` fails closed when triggers are absent and succeeds once
//!   installed.

use deadpool_postgres::{Config, Pool, Runtime};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use warpsync_client::{StaticTokenProvider, WarpSyncClient, WarpSyncClientConfig};
use warpsync_protocol::{
    ClientFrame, RowOp, ServerFrame, SliceId, SliceSubscription, PROTOCOL_VERSION,
};
use warpsync_server::{run_server_on_listener, AppConfig, Hs256JwtAuth, ServerError};
use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, TableDef};

struct TempPostgres {
    _dir: TempDir,
    data_dir: PathBuf,
    pg_ctl: PathBuf,
    port: u16,
    pool: Pool,
}

impl TempPostgres {
    async fn start_unmigrated() -> Self {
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
        assert!(init_out.status.success(), "initdb failed");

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
            "pg_ctl start failed: {}",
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

        Self {
            _dir: dir,
            data_dir,
            pg_ctl,
            port,
            pool,
        }
    }

    fn database_url(&self) -> String {
        format!("postgres://postgres@127.0.0.1:{}/postgres", self.port)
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
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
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

fn future_exp_secs(offset_secs: u64) -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs()
        + offset_secs
}

async fn recv_server_frame<S>(ws: &mut S) -> ServerFrame
where
    S: StreamExt<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("timed out waiting for WS frame")
        .expect("WS stream ended")
        .expect("WS error");
    match msg {
        WsMsg::Text(txt) => serde_json::from_str(&txt).expect("parse ServerFrame"),
        other => panic!("unexpected WS message: {other:?}"),
    }
}

#[tokio::test]
async fn trigger_listen_notify_wakes_server_without_http_wakeup_and_priority_orders_snapshots() {
    let pg = TempPostgres::start_unmigrated().await;
    let client = pg.pool.get().await.unwrap();

    client
        .batch_execute(
            "CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                space_id TEXT NOT NULL,
                title TEXT NOT NULL,
                deleted_at TIMESTAMPTZ
            );
            INSERT INTO tasks (id, space_id, title) VALUES
                ('hi-1', 'active', 'High Priority Task'),
                ('mid-1', 'secondary', 'Medium Priority Task'),
                ('lo-1', 'archive', 'Low Priority Background Task');",
        )
        .await
        .unwrap();

    let jwt_secret = "phase6-test-secret";

    // Step 1: Verify `verify_triggers: true` with `auto_manage_triggers: false` fails closed
    // before triggers exist.
    let verify_only_json = json!({
        "database_url": pg.database_url(),
        "jwt_secret": jwt_secret,
        "auto_migrate": true,
        "auto_manage_triggers": false,
        "verify_triggers": true,
        "listen_notify": true,
        "prefix_slices": {
            "space": [
                {
                    "table": "tasks",
                    "id_column": "id",
                    "columns": ["id", "space_id", "title"],
                    "slice_column": "space_id",
                    "filter_sql": "deleted_at IS NULL"
                }
            ]
        }
    });
    let verify_cfg = AppConfig::from_json_str(&verify_only_json.to_string()).unwrap();
    let fail_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_tx0, rx0) = watch::channel(false);
    let err = run_server_on_listener(verify_cfg, fail_listener, rx0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ServerError::Postgres(_)),
        "expected trigger verification startup error, got {err:?}"
    );

    // Step 2: Start server with `auto_manage_triggers: true`, `verify_triggers: true`,
    // `listen_notify: true`, and a 60-second fallback poll interval so ONLY Postgres LISTEN/NOTIFY
    // can deliver the live insert in under a second!
    let app_json = json!({
        "database_url": pg.database_url(),
        "jwt_secret": jwt_secret,
        "auto_migrate": true,
        "auto_manage_triggers": true,
        "verify_triggers": true,
        "listen_notify": true,
        "fallback_poll_ms": 60000,
        "prefix_slices": {
            "space": [
                {
                    "table": "tasks",
                    "id_column": "id",
                    "columns": ["id", "space_id", "title"],
                    "slice_column": "space_id",
                    "filter_sql": "deleted_at IS NULL"
                }
            ]
        }
    });
    let app_cfg = AppConfig::from_json_str(&app_json.to_string()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let server_task = tokio::spawn(async move {
        run_server_on_listener(app_cfg, listener, shutdown_rx)
            .await
            .expect("server exited cleanly");
    });

    // Wait briefly for server & LISTEN/NOTIFY connection to become ready.
    let http = reqwest::Client::new();
    for _ in 0..50 {
        if let Ok(resp) = http.get(format!("http://{addr}/readyz")).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Connect a WS client granted all three slices.
    let slice_hi = SliceId::new("space:active");
    let slice_mid = SliceId::new("space:secondary");
    let slice_lo = SliceId::new("space:archive");

    let auth = Hs256JwtAuth::new(jwt_secret);
    let token = auth
        .sign(
            "user-1",
            &[slice_lo.clone(), slice_mid.clone(), slice_hi.clone()],
            future_exp_secs(3600),
        )
        .unwrap();

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws"))
        .await
        .expect("connect WS");

    let hello = serde_json::to_string(&ClientFrame::Hello {
        token,
        client_id: "client-phase6".into(),
        protocol_version: PROTOCOL_VERSION,
    })
    .unwrap();
    ws.send(WsMsg::Text(hello.into())).await.unwrap();

    match recv_server_frame(&mut ws).await {
        ServerFrame::Ready { .. } => {}
        other => panic!("expected Ready, got {other:?}"),
    }

    // (b) Subscribe with priority: 2 listed BEFORE priority: 1 and priority: 0!
    // Server MUST stream priority: 0's snapshot first, then priority: 1, then priority: 2.
    let subscribe = serde_json::to_string(&ClientFrame::Subscribe {
        slices: vec![
            SliceSubscription::new(slice_lo.clone(), None).with_priority(2),
            SliceSubscription::new(slice_mid.clone(), None).with_priority(1),
            SliceSubscription::new(slice_hi.clone(), None).with_priority(0),
        ],
    })
    .unwrap();
    ws.send(WsMsg::Text(subscribe.into())).await.unwrap();

    let mut begin_order: Vec<SliceId> = Vec::new();
    let mut end_order: Vec<SliceId> = Vec::new();
    let mut caught_up_order: Vec<SliceId> = Vec::new();
    while caught_up_order.len() < 3 {
        match recv_server_frame(&mut ws).await {
            ServerFrame::SnapshotBegin { slice, .. } => begin_order.push(slice),
            ServerFrame::SnapshotChunk { .. } => {}
            ServerFrame::SnapshotEnd { slice, .. } => end_order.push(slice),
            ServerFrame::CaughtUp { slice, .. } => caught_up_order.push(slice),
            other => panic!("unexpected frame during priority snapshots: {other:?}"),
        }
    }
    assert_eq!(
        caught_up_order, end_order,
        "each snapshot is followed by its own CaughtUp before the next slice starts"
    );

    assert_eq!(
        begin_order,
        vec![slice_hi.clone(), slice_mid.clone(), slice_lo.clone()],
        "priority: 0 must begin before priority: 1 and priority: 2"
    );
    assert_eq!(
        end_order,
        vec![slice_hi.clone(), slice_mid.clone(), slice_lo.clone()],
        "priority: 0 must complete before priority: 1 and priority: 2"
    );

    // Give the LISTEN task a tiny moment to ensure LISTEN is registered before our plain INSERT.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // (a) Plain SQL INSERT into Postgres — NO `/internal/wakeup` call, and `fallback_poll_ms` is 60s!
    // Trigger writes to `sync_outbox` and calls `pg_notify('warpsync_wakeup', '')`.
    let started = std::time::Instant::now();
    client
        .execute(
            "INSERT INTO tasks (id, space_id, title) VALUES ('live-1', 'active', 'Notify Wakeup')",
            &[],
        )
        .await
        .unwrap();

    let tx_frame = tokio::time::timeout(Duration::from_secs(2), async {
        match recv_server_frame(&mut ws).await {
            ServerFrame::Tx(tx) => tx,
            other => panic!("unexpected frame waiting for LISTEN/NOTIFY tx: {other:?}"),
        }
    })
    .await
    .expect("LISTEN/NOTIFY failed to deliver live Tx within 2s (fallback poll is 60s)");

    let elapsed = started.elapsed();
    assert_eq!(tx_frame.slice, slice_hi);
    assert_eq!(tx_frame.ops.len(), 1);
    match &tx_frame.ops[0] {
        RowOp::Upsert { table, id, row } => {
            assert_eq!(table, "tasks");
            assert_eq!(id, "live-1");
            assert_eq!(row.get("title"), Some(&json!("Notify Wakeup")));
        }
        other => panic!("expected Upsert, got {other:?}"),
    }
    assert!(
        elapsed < Duration::from_secs(2),
        "expected sub-second LISTEN/NOTIFY delivery, took {elapsed:?}"
    );

    // Also test LISTEN/NOTIFY resilience: terminate the dedicated LISTEN backend connection in
    // Postgres, then insert another row and verify the listener reconnects automatically and
    // still delivers the live Tx without waiting for the 60-second fallback poll!
    client
        .execute(
            "SELECT pg_terminate_backend(pid) \
             FROM pg_stat_activity \
             WHERE pid <> pg_backend_pid() \
               AND query LIKE 'LISTEN warpsync_wakeup%'",
            &[],
        )
        .await
        .unwrap();

    // Give the listener up to a few hundred milliseconds to observe disconnect & reconnect (100ms initial backoff).
    tokio::time::sleep(Duration::from_millis(300)).await;

    client
        .execute(
            "INSERT INTO tasks (id, space_id, title) VALUES ('live-2', 'active', 'After Reconnect')",
            &[],
        )
        .await
        .unwrap();

    let tx_after_reconnect = tokio::time::timeout(Duration::from_secs(3), async {
        match recv_server_frame(&mut ws).await {
            ServerFrame::Tx(tx) => tx,
            other => panic!("unexpected frame waiting for post-reconnect tx: {other:?}"),
        }
    })
    .await
    .expect("LISTEN/NOTIFY failed to reconnect and deliver live-2 within 3s");
    assert_eq!(tx_after_reconnect.slice, slice_hi);
    assert_eq!(tx_after_reconnect.ops[0].id(), "live-2");

    // Clean shutdown.
    let _ = ws.close(None).await;
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server shutdown timed out")
        .expect("server task panicked");
}

async fn wait_readyz(addr: std::net::SocketAddr) {
    let http = reqwest::Client::new();
    for _ in 0..100 {
        if let Ok(resp) = http.get(format!("http://{addr}/readyz")).send().await {
            if resp.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server at {addr} did not become ready in time");
}

async fn fetch_snapshots_served(addr: std::net::SocketAddr) -> u64 {
    let http = reqwest::Client::new();
    let resp = http
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .expect("GET /metrics");
    assert!(resp.status().is_success());
    let body: serde_json::Value = resp.json().await.expect("parse metrics json");
    body["snapshots_served_total"]
        .as_u64()
        .expect("snapshots_served_total")
}

fn identity_auth_sqlite_schema() -> SchemaDef {
    SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("workspace_id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
            ],
            vec![],
        ),
        TableDef::new(
            "turns",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("thread_id", ColumnType::Text, false),
                ColumnDef::new("month", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![],
        ),
    ])
}

#[tokio::test]
async fn identity_jwt_slice_auth_sql_cold_sync_dynamic_subscribe_and_forbidden_slice() {
    let pg = TempPostgres::start_unmigrated().await;
    let pg_client = pg.pool.get().await.unwrap();

    pg_client
        .batch_execute(
            "CREATE TABLE memberships (
                user_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL,
                PRIMARY KEY (user_id, workspace_id)
            );
            CREATE TABLE thread_access (
                user_id TEXT NOT NULL,
                thread_id TEXT NOT NULL,
                month TEXT NOT NULL,
                PRIMARY KEY (user_id, thread_id, month)
            );
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT NOT NULL
            );
            CREATE TABLE turns (
                id TEXT PRIMARY KEY,
                thread_id TEXT NOT NULL,
                month TEXT NOT NULL,
                body TEXT NOT NULL
            );
            INSERT INTO memberships (user_id, workspace_id) VALUES ('alice', 'ws1');
            INSERT INTO thread_access (user_id, thread_id, month) VALUES ('alice', 't1', '2026-12');
            INSERT INTO tasks (id, workspace_id, title) VALUES
                ('ws1-1', 'ws1', 'Allowed WS1 Task 1'),
                ('ws1-2', 'ws1', 'Allowed WS1 Task 2'),
                ('ws2-secret', 'ws2', 'Forbidden WS2 Secret');
            INSERT INTO turns (id, thread_id, month, body) VALUES
                ('turn-ok', 't1', '2026-12', 'Allowed Composite Turn'),
                ('turn-secret', 't2', '2026-12', 'Forbidden Composite Turn');",
        )
        .await
        .unwrap();

    let jwt_secret = "identity-auth-e2e-secret";
    let app_json = json!({
        "database_url": pg.database_url(),
        "jwt_secret": jwt_secret,
        "auto_migrate": true,
        "auto_manage_triggers": true,
        "verify_triggers": true,
        "listen_notify": true,
        "fallback_poll_ms": 60000,
        "auth_cache_ttl_secs": 0,
        "prefix_slices": {
            "workspace": [
                {
                    "table": "tasks",
                    "id_column": "id",
                    "columns": ["id", "workspace_id", "title"],
                    "slice_column": "workspace_id"
                }
            ],
            "turn_month": [
                {
                    "table": "turns",
                    "id_column": "id",
                    "columns": ["id", "thread_id", "month", "body"],
                    "slice_columns": ["thread_id", "month"]
                }
            ]
        },
        "slice_auth_sql": {
            "workspace": "SELECT 1 FROM memberships WHERE user_id = $1 AND workspace_id = $2",
            "turn_month": "SELECT 1 FROM thread_access WHERE user_id = $1 AND thread_id = $2 AND month = $3"
        }
    });
    let app_cfg = AppConfig::from_json_str(&app_json.to_string()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        run_server_on_listener(app_cfg, listener, shutdown_rx)
            .await
            .expect("server exited cleanly");
    });
    wait_readyz(addr).await;

    let ws1 = SliceId::new("workspace:ws1");
    let ws2 = SliceId::new("workspace:ws2");
    let tm_ok = SliceId::new("turn_month:t1:2026-12");
    let tm_forbidden = SliceId::new("turn_month:t2:2026-12");

    // Sign an identity-only JWT (ZERO `slices` claim!).
    let auth = Hs256JwtAuth::new(jwt_secret);
    let identity_token = auth
        .sign_identity("alice", Duration::from_secs(3600))
        .unwrap();

    let token_provider = Arc::new(StaticTokenProvider::new(
        identity_token,
        vec![
            ws1.clone(),
            ws2.clone(),
            tm_ok.clone(),
            tm_forbidden.clone(),
        ],
    ));

    let client = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "alice-client-1"),
        identity_auth_sqlite_schema(),
        token_provider,
    )
    .await
    .expect("connect WarpSyncClient");

    client
        .wait_for_slice(&ws1, Duration::from_secs(5))
        .await
        .expect("ws1 synced");
    client
        .wait_for_slice(&tm_ok, Duration::from_secs(5))
        .await
        .expect("tm_ok synced");
    client
        .wait_for_priority(0, Duration::from_secs(5))
        .await
        .expect("priority 0 resolved after forbidden_slice rejections");

    // Verify ws1 and tm_ok rows synced, while ws2 and tm_forbidden rows NEVER appeared.
    let tasks = client
        .query("SELECT id, title FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0]["id"], json!("ws1-1"));
    assert_eq!(tasks[1]["id"], json!("ws1-2"));

    let turns = client
        .query("SELECT id, body FROM turns ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["id"], json!("turn-ok"));

    // Verify forbidden_slice error was reported for the rejected slices.
    let status = client.status();
    assert!(
        status
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("forbidden_slice")),
        "expected forbidden_slice in last_error, got {:?}",
        status.last_error
    );

    // Grant Alice membership in ws2 directly in Postgres — ZERO JWT refresh!
    pg_client
        .execute(
            "INSERT INTO memberships (user_id, workspace_id) VALUES ('alice', 'ws2')",
            &[],
        )
        .await
        .unwrap();

    // Dynamic subscribe in 1 RTT using the SAME identity-only WebSocket session.
    client
        .set_slices(vec![ws1.clone(), ws2.clone(), tm_ok.clone()])
        .await
        .unwrap();
    client
        .wait_for_slice(&ws2, Duration::from_secs(5))
        .await
        .expect("ws2 synced immediately after DB membership grant");

    let tasks_after = client
        .query("SELECT id, title FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(tasks_after.len(), 3);
    assert_eq!(tasks_after[2]["id"], json!("ws2-secret"));

    // Verify live delta on newly authorized ws2 arrives immediately over LISTEN/NOTIFY.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut sub = client
        .subscribe_query("SELECT id FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap();

    pg_client
        .execute(
            "INSERT INTO tasks (id, workspace_id, title) VALUES ('ws2-live', 'ws2', 'Live Delta')",
            &[],
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut saw_live = false;
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(rows)) =
            tokio::time::timeout(Duration::from_millis(500), sub.recv()).await
        {
            if rows.iter().any(|r| r["id"] == json!("ws2-live")) {
                saw_live = true;
                break;
            }
        }
    }
    assert!(saw_live, "expected live delta ws2-live on newly granted ws2");

    client.shutdown().await.unwrap();
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server shutdown timed out")
        .expect("server task panicked");
}

#[tokio::test]
async fn identity_jwt_offline_cache_survival_and_offline_revocation_on_reconnect() {
    let pg = TempPostgres::start_unmigrated().await;
    let pg_client = pg.pool.get().await.unwrap();

    pg_client
        .batch_execute(
            "CREATE TABLE memberships (
                user_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL,
                PRIMARY KEY (user_id, workspace_id)
            );
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                workspace_id TEXT NOT NULL,
                title TEXT NOT NULL
            );
            INSERT INTO memberships (user_id, workspace_id) VALUES
                ('alice', 'ws1'),
                ('alice', 'ws2');
            INSERT INTO tasks (id, workspace_id, title) VALUES
                ('ws1-initial', 'ws1', 'WS1 Cached Row'),
                ('ws2-initial', 'ws2', 'WS2 To Be Revoked');",
        )
        .await
        .unwrap();

    let jwt_secret = "identity-offline-reconnect-secret";
    let app_json = json!({
        "database_url": pg.database_url(),
        "jwt_secret": jwt_secret,
        "auto_migrate": true,
        "auto_manage_triggers": true,
        "verify_triggers": true,
        "listen_notify": true,
        "fallback_poll_ms": 60000,
        "auth_cache_ttl_secs": 0,
        "prefix_slices": {
            "workspace": [
                {
                    "table": "tasks",
                    "id_column": "id",
                    "columns": ["id", "workspace_id", "title"],
                    "slice_column": "workspace_id"
                }
            ]
        },
        "slice_auth_sql": {
            "workspace": "SELECT 1 FROM memberships WHERE user_id = $1 AND workspace_id = $2"
        }
    });
    let app_cfg = AppConfig::from_json_str(&app_json.to_string()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move {
        run_server_on_listener(app_cfg, listener, shutdown_rx)
            .await
            .expect("server exited cleanly");
    });
    wait_readyz(addr).await;

    let ws1 = SliceId::new("workspace:ws1");
    let ws2 = SliceId::new("workspace:ws2");
    let auth = Hs256JwtAuth::new(jwt_secret);

    let sqlite_dir = TempDir::new().expect("create sqlite tempdir");
    let db_path = sqlite_dir.path().join("alice-offline.db");

    // Phase 1: Initial online sync with identity-only JWT for both ws1 and ws2.
    let tok1 = auth
        .sign_identity("alice", Duration::from_secs(3600))
        .unwrap();
    let mut cfg1 = WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "alice-offline-1");
    cfg1.db_path = Some(db_path.clone());

    let client1 = WarpSyncClient::connect(
        cfg1,
        identity_auth_sqlite_schema(),
        Arc::new(StaticTokenProvider::new(
            tok1,
            vec![ws1.clone(), ws2.clone()],
        )),
    )
    .await
    .expect("connect client1");

    client1
        .wait_for_slice(&ws1, Duration::from_secs(5))
        .await
        .expect("ws1 synced");
    client1
        .wait_for_slice(&ws2, Duration::from_secs(5))
        .await
        .expect("ws2 synced");

    let ws1_cursor_before = client1
        .cursor(&ws1)
        .await
        .unwrap()
        .expect("ws1 cursor stored");
    assert!(client1.cursor(&ws2).await.unwrap().is_some());

    let initial_rows = client1
        .query("SELECT id FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(initial_rows.len(), 2);
    assert_eq!(initial_rows[0]["id"], json!("ws1-initial"));
    assert_eq!(initial_rows[1]["id"], json!("ws2-initial"));

    let snapshots_before_reconnect = fetch_snapshots_served(addr).await;
    assert_eq!(snapshots_before_reconnect, 2);

    // Go offline cleanly.
    client1.shutdown().await.unwrap();

    // Phase 2: While offline, revoke Alice from ws2 AND commit a new row on ws1.
    pg_client
        .execute(
            "DELETE FROM memberships WHERE user_id = 'alice' AND workspace_id = 'ws2'",
            &[],
        )
        .await
        .unwrap();
    pg_client
        .execute(
            "INSERT INTO tasks (id, workspace_id, title) VALUES ('ws1-delta', 'ws1', 'Offline Delta')",
            &[],
        )
        .await
        .unwrap();
    // Give Postgres LISTEN/NOTIFY a moment to pump the outbox row into the hub ring buffer.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Phase 3: Reconnect a fresh WarpSyncClient on the SAME SQLite DB with a fresh identity-only JWT.
    let tok2 = auth
        .sign_identity("alice", Duration::from_secs(3600))
        .unwrap();
    let mut cfg2 = WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "alice-offline-2");
    cfg2.db_path = Some(db_path);

    let client2 = WarpSyncClient::connect(
        cfg2,
        identity_auth_sqlite_schema(),
        Arc::new(StaticTokenProvider::new(
            tok2,
            vec![ws1.clone(), ws2.clone()],
        )),
    )
    .await
    .expect("connect client2");

    client2
        .wait_synced(Duration::from_secs(5))
        .await
        .expect("client2 synced after reconnect");

    // Wait briefly for incremental delta ws1-delta to be applied.
    let mut sub = client2
        .subscribe_query("SELECT id FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut final_rows = Vec::new();
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(rows)) =
            tokio::time::timeout(Duration::from_millis(300), sub.recv()).await
        {
            final_rows = rows;
            if final_rows.iter().any(|r| r["id"] == json!("ws1-delta"))
                && !final_rows.iter().any(|r| r["id"] == json!("ws2-initial"))
            {
                break;
            }
        }
    }

    // ws1 preserved its cached row AND caught up incrementally with ws1-delta;
    // ws2 was immediately wiped via SliceRevoked!
    assert_eq!(final_rows.len(), 2, "final rows: {final_rows:?}");
    assert_eq!(final_rows[0]["id"], json!("ws1-delta"));
    assert_eq!(final_rows[1]["id"], json!("ws1-initial"));

    let ws1_cursor_after = client2
        .cursor(&ws1)
        .await
        .unwrap()
        .expect("ws1 cursor preserved");
    assert!(
        ws1_cursor_after > ws1_cursor_before,
        "expected ws1 cursor to advance incrementally: before={ws1_cursor_before}, after={ws1_cursor_after}"
    );
    assert_eq!(
        client2.cursor(&ws2).await.unwrap(),
        None,
        "revoked ws2 cursor must be wiped"
    );
    assert_eq!(client2.active_slices().await.unwrap(), vec![ws1.clone()]);

    // Confirm ZERO new snapshots were served during reconnect (pure incremental cursor resume!).
    let snapshots_after_reconnect = fetch_snapshots_served(addr).await;
    assert_eq!(
        snapshots_after_reconnect, snapshots_before_reconnect,
        "ws1 should have resumed incrementally from cursor without a snapshot wipe"
    );

    client2.shutdown().await.unwrap();
    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server shutdown timed out")
        .expect("server task panicked");
}

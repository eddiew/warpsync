//! Full-stack end-to-end integration test:
//! Real Postgres 18 -> `warpsync-postgres` (`xmin`-gated `AsyncChangeSource` + snapshot reader)
//! -> `warpsync-server` (Axum WebSocket + JWT auth + `/internal/wakeup` + `/internal/revoke`)
//! -> `tokio-tungstenite` WebSocket client
//! -> `warpsync-sqlite` (typed SQLite WAL + copy-on-write optimistic overlay + reactive queries).

use deadpool_postgres::{Config, Pool, Runtime};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use warpsync_postgres::{
    migrate_pool, write_tx, PostgresChangeSource, SnapshotSchema, TableSnapshotSpec,
};
use warpsync_protocol::{
    ClientFrame, RequestId, RowMap, RowOp, ServerFrame, SliceId, PROTOCOL_VERSION,
};
use warpsync_server::{build_router, AsyncSyncHub, Hs256JwtAuth, HubConfig, ServerConfig};
use warpsync_sqlite::{
    ColumnDef, ColumnType, IndexDef, ReactiveSqliteClient, SchemaDef, SqlValue, SqliteClientStore,
    TableDef,
};

const JWT_SECRET: &str = "warpsync-e2e-jwt-secret";
const INTERNAL_SECRET: &str = "warpsync-e2e-internal-secret";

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
        let conn_str = format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            self.port
        );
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
    candidates.into_iter().find(|dir| has_pg_server_bins(dir))
}

fn sqlite_schema() -> SchemaDef {
    SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("workspace_id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
        ],
        vec![IndexDef::new(
            "idx_tasks_ws_done",
            vec!["workspace_id".into(), "done".into()],
            false,
        )],
    )])
}

fn task_row(id: &str, ws: &str, title: &str, done: bool) -> RowMap {
    let mut m = RowMap::new();
    m.insert("id".into(), json!(id));
    m.insert("workspace_id".into(), json!(ws));
    m.insert("title".into(), json!(title));
    m.insert("done".into(), json!(done));
    m
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn send_client_frame(ws: &mut WsStream, frame: &ClientFrame) {
    let text = serde_json::to_string(frame).unwrap();
    ws.send(WsMsg::Text(text.into())).await.unwrap();
}

async fn recv_server_frame(ws: &mut WsStream) -> ServerFrame {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timed out waiting for server frame")
            .expect("ws stream ended unexpectedly")
            .expect("ws read error");
        match next {
            WsMsg::Text(t) => return serde_json::from_str::<ServerFrame>(&t).unwrap(),
            WsMsg::Ping(p) => ws.send(WsMsg::Pong(p)).await.unwrap(),
            WsMsg::Pong(_) => continue,
            other => panic!("unexpected ws message: {other:?}"),
        }
    }
}

async fn post_wakeup(http: &reqwest::Client, addr: SocketAddr) {
    let resp = http
        .post(format!("http://{addr}/internal/wakeup"))
        .bearer_auth(INTERNAL_SECRET)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

async fn post_revoke(http: &reqwest::Client, addr: SocketAddr, slice: &str, client_id: Option<&str>) {
    let mut body = json!({ "slice": slice });
    if let Some(cid) = client_id {
        body["client_id"] = json!(cid);
    }
    let resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(INTERNAL_SECRET)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

async fn commit_task_upsert(
    pool: &Pool,
    slice: &SliceId,
    ws: &str,
    id: &str,
    title: &str,
    done: bool,
    request_id: Option<&RequestId>,
) -> u64 {
    let mut client = pool.get().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4)
         ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title, done = EXCLUDED.done",
        &[&id, &ws, &title, &done],
    )
    .await
    .unwrap();
    let xid = write_tx(
        &tx,
        slice,
        request_id,
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: id.into(),
            row: task_row(id, ws, title, done),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    xid
}

#[tokio::test]
async fn full_stack_postgres_ws_sqlite_end_to_end() {
    let pg = TempPostgres::start().await;

    // Create application table in Postgres.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .batch_execute(
                "CREATE TABLE tasks (
                    id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    done BOOLEAN NOT NULL DEFAULT FALSE
                 );",
            )
            .await
            .unwrap();
    }

    let ws_slice = SliceId::new("workspace:ws-1");

    // Seed 15 initial rows so snapshot produces 8 chunks (`snapshot_chunk_size = 2`),
    // deliberately EXCEEDING `client_queue_capacity = 4` to prove backpressure-safe streaming!
    for i in 0..15 {
        commit_task_upsert(
            &pg.pool,
            &ws_slice,
            "ws-1",
            &format!("t-{i:02}"),
            &format!("Initial {i}"),
            i % 2 == 0,
            None,
        )
        .await;
    }

    // Build PostgresChangeSource + AsyncSyncHub + Axum WebSocket server.
    let mut snap_schema = SnapshotSchema::new();
    snap_schema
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

    let pg_source = Arc::new(PostgresChangeSource::new(pg.pool.clone(), snap_schema));
    let hub = Arc::new(AsyncSyncHub::new(
        pg_source.clone(),
        HubConfig {
            ring_capacity: 64,
            ring_max_bytes: 1024 * 1024,
            snapshot_chunk_size: 2,
            client_queue_capacity: 4, // smaller than 8 snapshot chunks!
            fallback_poll_interval: Duration::from_secs(30),
            tail_batch_limit: 100,
        },
    ));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tailer = Arc::clone(&hub).spawn_tailer(shutdown_rx);

    let auth = Arc::new(Hs256JwtAuth::new(JWT_SECRET));
    let app = build_router(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(INTERNAL_SECRET.into()),
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let http = reqwest::Client::new();
    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    let token = auth
        .sign("user-1", std::slice::from_ref(&ws_slice), exp)
        .expect("sign jwt");

    // 1. Open file-backed typed SQLite client + register a reactive SQL subscription.
    let sqlite_dir = TempDir::new().unwrap();
    let db_path = sqlite_dir.path().join("client.sqlite");
    let store = SqliteClientStore::open(&db_path, sqlite_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    let (_sub_id, open_tasks_rx) = client
        .subscribe(
            "SELECT id, title, done FROM tasks WHERE workspace_id = ?1 AND done = 0 ORDER BY id ASC",
            vec![SqlValue::Text("ws-1".into())],
            None,
        )
        .unwrap();
    // Initial reactive emission: 0 rows before snapshot.
    assert_eq!(open_tasks_rx.recv().unwrap().len(), 0);

    // 2. Connect over real WebSocket, authenticate, subscribe -> stream 8-chunk snapshot > queue cap.
    let ws_url = format!("ws://{addr}/sync/ws");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    send_client_frame(
        &mut ws,
        &ClientFrame::Hello {
            token: token.clone(),
            client_id: "desktop-1".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;

    let ready = recv_server_frame(&mut ws).await;
    assert!(matches!(ready, ServerFrame::Ready { .. }));
    client.apply_frame(ready).unwrap();

    let subs = client.build_subscriptions(std::slice::from_ref(&ws_slice)).unwrap();
    assert_eq!(subs[0].cursor, None);
    send_client_frame(&mut ws, &ClientFrame::Subscribe { slices: subs }).await;

    let mut chunk_count = 0;
    loop {
        let frame = recv_server_frame(&mut ws).await;
        let is_end = matches!(frame, ServerFrame::SnapshotEnd { .. });
        if matches!(frame, ServerFrame::SnapshotChunk { .. }) {
            chunk_count += 1;
        }
        client.apply_frame(frame).unwrap();
        if is_end {
            break;
        }
    }
    let caught_up = recv_server_frame(&mut ws).await;
    assert!(matches!(caught_up, ServerFrame::CaughtUp { ref slice, .. } if slice == &ws_slice));
    client.apply_frame(caught_up).unwrap();
    assert!(chunk_count >= 8, "expected >=8 chunks, got {chunk_count}");
    assert_eq!(client.read_all_rows().unwrap().len(), 15);
    // Reactive query fired with the 7 open (odd-indexed) tasks!
    let snap_open = open_tasks_rx.recv().unwrap();
    assert_eq!(snap_open.len(), 7);

    // 3. Optimistic mutation -> instant reactive update -> Postgres commit + wakeup -> atomic reconcile!
    let opt_rid = RequestId::new("req-opt-1");
    client
        .mutate_optimistic(
            opt_rid.clone(),
            ws_slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-opt".into(),
                row: task_row("t-opt", "ws-1", "Optimistic Title", false),
            }],
        )
        .unwrap();
    assert_eq!(client.pending_count().unwrap(), 1);
    let after_opt = open_tasks_rx.recv().unwrap();
    assert_eq!(after_opt.len(), 8);
    assert!(after_opt
        .iter()
        .any(|r| r.get("id") == Some(&json!("t-opt")) && r.get("title") == Some(&json!("Optimistic Title"))));

    // Commit authoritative row in Postgres (with server-normalized title) and fire /internal/wakeup.
    commit_task_upsert(
        &pg.pool,
        &ws_slice,
        "ws-1",
        "t-opt",
        "Authoritative Title",
        false,
        Some(&opt_rid),
    )
    .await;
    post_wakeup(&http, addr).await;

    let live_frame = recv_server_frame(&mut ws).await;
    assert!(matches!(live_frame, ServerFrame::Tx(ref t) if t.request_id.as_ref() == Some(&opt_rid)));
    client.apply_frame(live_frame).unwrap();
    assert_eq!(client.pending_count().unwrap(), 0);
    let after_reconcile = open_tasks_rx.recv().unwrap();
    assert_eq!(after_reconcile.len(), 8);
    assert!(after_reconcile
        .iter()
        .any(|r| r.get("id") == Some(&json!("t-opt")) && r.get("title") == Some(&json!("Authoritative Title"))));

    // 4. Out-of-order concurrent Postgres commits: tx1 starts first and stays open while tx2 commits.
    let mut raw1 = pg.connect_raw().await;
    let mut raw2 = pg.connect_raw().await;
    let tx1 = raw1.transaction().await.unwrap();
    tx1.execute(
        "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4)",
        &[&"t-oo-1", &"ws-1", &"Older XID", &false],
    )
    .await
    .unwrap();
    let xid1 = write_tx(
        &tx1,
        &ws_slice,
        None,
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t-oo-1".into(),
            row: task_row("t-oo-1", "ws-1", "Older XID", false),
        }],
    )
    .await
    .unwrap();

    let tx2 = raw2.transaction().await.unwrap();
    tx2.execute(
        "INSERT INTO tasks (id, workspace_id, title, done) VALUES ($1, $2, $3, $4)",
        &[&"t-oo-2", &"ws-1", &"Newer XID", &false],
    )
    .await
    .unwrap();
    let xid2 = write_tx(
        &tx2,
        &ws_slice,
        None,
        &[RowOp::Upsert {
            table: "tasks".into(),
            id: "t-oo-2".into(),
            row: task_row("t-oo-2", "ws-1", "Newer XID", false),
        }],
    )
    .await
    .unwrap();
    assert!(xid1 < xid2);
    tx2.commit().await.unwrap();
    post_wakeup(&http, addr).await;

    // While tx1 is still open, already-committed tx2 delivers immediately (no HOL blocking!).
    let f1 = recv_server_frame(&mut ws).await;
    match &f1 {
        ServerFrame::Tx(a) => assert_eq!(a.tx_id, xid2),
        other => panic!("expected tx2 immediately without HOL blocking, got {other:?}"),
    }

    // Now commit older tx1 and wake up -> client receives tx1 right after tx2 (never skipped!).
    tx1.commit().await.unwrap();
    post_wakeup(&http, addr).await;

    let f2 = recv_server_frame(&mut ws).await;
    match (&f1, &f2) {
        (ServerFrame::Tx(a), ServerFrame::Tx(b)) => {
            assert_eq!(a.tx_id, xid2);
            assert_eq!(b.tx_id, xid1);
            assert!(a.cursor < b.cursor);
        }
        other => panic!("expected tx2 then tx1 in commit order, got {other:?}"),
    }
    client.apply_frame(f1).unwrap();
    client.apply_frame(f2).unwrap();
    assert_eq!(client.read_all_rows().unwrap().len(), 18);

    // 5. Simulate client disconnect + full app restart from disk + outbox prune -> ResyncRequired
    //    clearing a settled optimistic mutation across the restart!
    let offline_rid = RequestId::new("req-offline-1");
    client
        .mutate_optimistic(
            offline_rid.clone(),
            ws_slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-offline".into(),
                row: task_row("t-offline", "ws-1", "Offline Optimistic", false),
            }],
        )
        .unwrap();
    let _ = ws.close(None).await;
    drop(ws);
    drop(client);

    // Server commits the offline mutation AND prunes the outbox past the client's saved cursor.
    let _offline_xid = commit_task_upsert(
        &pg.pool,
        &ws_slice,
        "ws-1",
        "t-offline",
        "Offline Committed",
        false,
        Some(&offline_rid),
    )
    .await;
    let pruned_floor = pg_source.prune_up_to(u64::MAX).await.unwrap();
    assert!(pruned_floor > 0);

    // Reopen SQLite from disk: optimistic mutation & saved cursor survived restart!
    let reopened_store = SqliteClientStore::open(&db_path, sqlite_schema()).unwrap();
    let mut client2 = ReactiveSqliteClient::new(reopened_store);
    assert_eq!(client2.pending_count().unwrap(), 1);
    let (_sub2, live_rx2) = client2
        .subscribe(
            "SELECT id, title FROM tasks WHERE id = ?1",
            vec![SqlValue::Text("t-offline".into())],
            None,
        )
        .unwrap();
    assert_eq!(
        live_rx2.recv().unwrap()[0].get("title"),
        Some(&json!("Offline Optimistic"))
    );

    // Reconnect over WebSocket with persisted (now expired) cursor -> ResyncRequired + snapshot!
    let (mut ws2, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    send_client_frame(
        &mut ws2,
        &ClientFrame::Hello {
            token,
            client_id: "desktop-1".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    let ready2 = recv_server_frame(&mut ws2).await;
    client2.apply_frame(ready2).unwrap();

    let subs2 = client2.build_subscriptions(std::slice::from_ref(&ws_slice)).unwrap();
    assert!(subs2[0].cursor.is_some());
    send_client_frame(&mut ws2, &ClientFrame::Subscribe { slices: subs2 }).await;

    let mut saw_resync = false;
    loop {
        let frame = recv_server_frame(&mut ws2).await;
        if matches!(frame, ServerFrame::ResyncRequired { .. }) {
            saw_resync = true;
        }
        let is_end = matches!(frame, ServerFrame::SnapshotEnd { .. });
        client2.apply_frame(frame).unwrap();
        if is_end {
            break;
        }
    }
    let caught_up2 = recv_server_frame(&mut ws2).await;
    assert!(matches!(caught_up2, ServerFrame::CaughtUp { ref slice, .. } if slice == &ws_slice));
    client2.apply_frame(caught_up2).unwrap();
    assert!(saw_resync, "expected ResyncRequired after outbox prune");
    // Even though `sync_outbox` was pruned past `offline_xid`, `sync_settled_requests` kept
    // `offline_rid`, so `SnapshotEnd` cleared `_sync_pending` atomically and revealed the
    // authoritative Postgres row!
    assert_eq!(client2.pending_count().unwrap(), 0);
    let after_resync_rows = live_rx2.recv().unwrap();
    assert_eq!(
        after_resync_rows[0].get("title"),
        Some(&json!("Offline Committed"))
    );
    assert_eq!(client2.read_all_rows().unwrap().len(), 19);

    // 6. Revoke slice via /internal/revoke -> SliceRevoked clears all local rows immediately.
    post_revoke(&http, addr, &ws_slice.0, Some("desktop-1")).await;
    let revoked = recv_server_frame(&mut ws2).await;
    assert!(matches!(revoked, ServerFrame::SliceRevoked { ref slice } if slice == &ws_slice));
    client2.apply_frame(revoked).unwrap();
    assert_eq!(client2.read_all_rows().unwrap().len(), 0);
    assert_eq!(client2.pending_count().unwrap(), 0);
    assert_eq!(live_rx2.recv().unwrap().len(), 0);

    let _ = shutdown_tx.send(true);
    let _ = tailer.await;
    server_handle.abort();
}

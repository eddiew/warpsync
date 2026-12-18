//! Phase 4 operational & production integration tests:
//! - RS256 JWT verification (round-trip, expiry, wrong-key rejection, and live WS auth)
//! - Declarative JSON `AppConfig` loading & `run_server_on_listener` against real Postgres 18
//! - `/healthz`, `/readyz` (200 healthy + 503 failing readiness), and `/metrics`
//! - Time-based retention pruning (`prune_older_than` & `prune_settled_requests_older_than`)
//! - Graceful shutdown of Axum server, background tailer, and retention pruner

use deadpool_postgres::{Config, Pool, Runtime};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::io::Write;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use warpsync_core::InMemoryOutbox;
use warpsync_postgres::{write_tx, PostgresChangeSource};
use warpsync_protocol::{
    ClientFrame, RequestId, RowMap, RowOp, ServerFrame, SliceId, SliceSubscription,
    PROTOCOL_VERSION,
};
use warpsync_server::{
    build_router_with_readiness, run_server_on_listener, AppConfig, AsyncSyncHub, AuthError,
    ConfigError, Hs256JwtAuth, HubConfig, HubMetricsSnapshot, ReadinessCheck, Rs256JwtAuth,
    ServerConfig, ServerError, SyncSourceAdapter, TokenVerifier,
};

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

fn generate_rsa_keypair_pem() -> (Vec<u8>, Vec<u8>) {
    let gen = Command::new("openssl")
        .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"])
        .output()
        .expect("openssl genpkey must be available");
    assert!(
        gen.status.success(),
        "openssl genpkey failed: {}",
        String::from_utf8_lossy(&gen.stderr)
    );
    let priv_pem = gen.stdout;

    let mut pub_cmd = Command::new("openssl")
        .args(["pkey", "-pubout"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn openssl pkey -pubout");
    pub_cmd
        .stdin
        .as_mut()
        .unwrap()
        .write_all(&priv_pem)
        .unwrap();
    let pub_out = pub_cmd.wait_with_output().unwrap();
    assert!(
        pub_out.status.success(),
        "openssl pkey -pubout failed: {}",
        String::from_utf8_lossy(&pub_out.stderr)
    );
    (priv_pem, pub_out.stdout)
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

fn task_row(id: &str, ws: &str, title: &str) -> RowMap {
    let mut m = RowMap::new();
    m.insert("id".into(), json!(id));
    m.insert("workspace_id".into(), json!(ws));
    m.insert("title".into(), json!(title));
    m
}

async fn commit_task(
    pool: &Pool,
    slice: &SliceId,
    ws: &str,
    id: &str,
    title: &str,
    request_id: Option<&RequestId>,
) -> u64 {
    let mut client = pool.get().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "INSERT INTO tasks (id, workspace_id, title) VALUES ($1, $2, $3)
         ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title",
        &[&id, &ws, &title],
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
            row: task_row(id, ws, title),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    xid
}

#[test]
fn rs256_auth_roundtrip_expiry_and_wrong_key_rejected() {
    let (priv_a, pub_a) = generate_rsa_keypair_pem();
    let (_priv_b, pub_b) = generate_rsa_keypair_pem();

    let verifier_a = Rs256JwtAuth::from_public_key_pem(&pub_a).unwrap();
    let verifier_b = Rs256JwtAuth::from_public_key_pem(&pub_b).unwrap();

    let slices = vec![SliceId::new("workspace:w1"), SliceId::new("user:u1")];
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let token =
        Rs256JwtAuth::sign_with_private_key_pem(&priv_a, "alice", &slices, now + 600).unwrap();
    let claims = verifier_a.verify(&token).unwrap();
    assert_eq!(claims.subject, "alice");
    assert_eq!(claims.slices, slices);
    assert_eq!(claims.expires_at_ms, (now + 600) * 1000);

    // Wrong key rejected.
    assert!(matches!(
        verifier_b.verify(&token),
        Err(AuthError::InvalidToken(_))
    ));

    // Expired token rejected with default leeway = 0.
    let expired = Rs256JwtAuth::sign_with_private_key_pem(
        &priv_a,
        "alice",
        &slices,
        now.saturating_sub(10),
    )
    .unwrap();
    assert_eq!(verifier_a.verify(&expired), Err(AuthError::Expired));

    // Configurable leeway accepts slightly expired token.
    let with_leeway = verifier_a.with_leeway_secs(60);
    assert!(with_leeway.verify(&expired).is_ok());
}

#[tokio::test]
async fn readyz_returns_503_when_readiness_check_fails() {
    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(Arc::new(adapter), HubConfig::default()));
    let auth = Arc::new(Hs256JwtAuth::new("secret"));

    let failing_check: ReadinessCheck =
        Arc::new(|| Box::pin(async { Err("postgres connection refused".to_string()) }));

    let router = build_router_with_readiness(
        hub,
        auth,
        ServerConfig::default(),
        Some(failing_check),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();
    let resp = http
        .get(format!("http://{addr}/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body,
        json!({ "status": "not_ready", "error": "postgres connection refused" })
    );

    handle.abort();
}

#[tokio::test]
async fn run_server_rejects_missing_jwt_config_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_tx, rx) = watch::channel(false);
    let cfg = AppConfig {
        database_url: "postgres://postgres@127.0.0.1:5432/postgres".into(),
        ..AppConfig::default()
    };
    let err = run_server_on_listener(cfg, listener, rx)
        .await
        .unwrap_err();
    assert!(matches!(err, ServerError::Config(ConfigError::MissingJwtAuth)));
}

#[tokio::test]
async fn standalone_runner_postgres_metrics_rs256_pruning_and_graceful_shutdown() {
    let pg = TempPostgres::start_unmigrated().await;

    // Create the app table beforehand; leave sync_outbox tables unmigrated so `auto_migrate: true`
    // proves it runs migrations on startup!
    {
        let client = pg.pool.get().await.unwrap();
        client
            .batch_execute(
                "CREATE TABLE tasks (
                    id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    title TEXT NOT NULL
                 );",
            )
            .await
            .unwrap();
    }

    let (priv_pem, pub_pem) = generate_rsa_keypair_pem();
    let pub_pem_str = String::from_utf8(pub_pem).unwrap();

    // Write declarative JSON config file and load it via `AppConfig::from_file`.
    let cfg_dir = TempDir::new().unwrap();
    let cfg_path = cfg_dir.path().join("warpsync.json");
    let config_json = json!({
        "database_url": pg.database_url(),
        "jwt_public_key_pem": pub_pem_str,
        "internal_secret": "ops-internal-secret",
        "auto_migrate": true,
        "ring_capacity": 64,
        "snapshot_chunk_size": 10,
        "client_queue_capacity": 64,
        "fallback_poll_ms": 30000,
        "tail_batch_limit": 100,
        "outbox_retention_secs": 3600,
        "settled_request_retention_secs": 3600,
        "prune_interval_secs": 60,
        "prefix_slices": {
            "workspace": [
                {
                    "table": "tasks",
                    "id_column": "id",
                    "columns": ["id", "workspace_id", "title"],
                    "slice_column": "workspace_id"
                }
            ]
        }
    });
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&config_json).unwrap()).unwrap();

    let app_config = AppConfig::from_file(&cfg_path).unwrap();
    let schema = app_config.to_snapshot_schema().unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let server_task = tokio::spawn(run_server_on_listener(app_config, listener, shutdown_rx));

    let http = reqwest::Client::new();

    // Wait until the server has finished auto-migration and is serving /readyz.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(resp) = http.get(format!("http://{addr}/readyz")).send().await {
                if resp.status() == reqwest::StatusCode::OK {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("server should become ready");

    // 1. Verify /healthz -> 200, /readyz -> 200, /metrics -> initial zeros.
    let health = http
        .get(format!("http://{addr}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    assert_eq!(health.json::<serde_json::Value>().await.unwrap(), json!({ "status": "ok" }));

    let ready = http
        .get(format!("http://{addr}/readyz"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), reqwest::StatusCode::OK);
    assert_eq!(ready.json::<serde_json::Value>().await.unwrap(), json!({ "status": "ready" }));

    let initial_metrics: HubMetricsSnapshot = http
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial_metrics.connected_clients, 0);
    assert_eq!(initial_metrics.active_subscriptions, 0);
    assert_eq!(initial_metrics.ring_entries, 0);
    assert_eq!(initial_metrics.txs_pumped_total, 0);
    assert_eq!(initial_metrics.frames_sent_total, 0);
    assert_eq!(initial_metrics.slow_consumers_evicted_total, 0);
    assert_eq!(initial_metrics.snapshots_served_total, 0);
    assert_eq!(initial_metrics.resyncs_triggered_total, 0);
    assert_eq!(initial_metrics.revocations_total, 0);

    // 2. Seed one initial row, connect over WebSocket with RS256 JWT, receive snapshot + live tx + revoke.
    let slice = SliceId::new("workspace:ws-ops");
    let xid1 = commit_task(
        &pg.pool,
        &slice,
        "ws-ops",
        "t-1",
        "Seeded task",
        Some(&RequestId::new("req-1")),
    )
    .await;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let rs256_token = Rs256JwtAuth::sign_with_private_key_pem(
        &priv_pem,
        "ops-user",
        std::slice::from_ref(&slice),
        now + 600,
    )
    .unwrap();

    let ws_url = format!("ws://{addr}/sync/ws");
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    send_client_frame(
        &mut ws,
        &ClientFrame::Hello {
            token: rs256_token,
            client_id: "ops-client-1".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_server_frame(&mut ws).await, ServerFrame::Ready { .. }));

    send_client_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(slice.clone(), None)],
        },
    )
    .await;

    let mut saw_seed = false;
    loop {
        match recv_server_frame(&mut ws).await {
            ServerFrame::SnapshotBegin { .. } => {}
            ServerFrame::SnapshotChunk { rows, .. } => {
                if rows.iter().any(|(id, _)| id == "t-1") {
                    saw_seed = true;
                }
            }
            ServerFrame::SnapshotEnd { .. } => break,
            other => panic!("unexpected frame during snapshot: {other:?}"),
        }
    }
    assert!(saw_seed, "expected seeded row t-1 in snapshot");
    assert!(matches!(
        recv_server_frame(&mut ws).await,
        ServerFrame::CaughtUp { slice: ref s, .. } if s == &slice
    ));

    // Commit a live tx and wake up via /internal/wakeup.
    let xid2 = commit_task(
        &pg.pool,
        &slice,
        "ws-ops",
        "t-2",
        "Live task",
        Some(&RequestId::new("req-2")),
    )
    .await;
    let wakeup_resp = http
        .post(format!("http://{addr}/internal/wakeup"))
        .bearer_auth("ops-internal-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(wakeup_resp.status(), reqwest::StatusCode::OK);

    match recv_server_frame(&mut ws).await {
        ServerFrame::Tx(tx) => {
            assert_eq!(tx.slice, slice);
            assert_eq!(tx.tx_id, xid2);
            assert!(tx.cursor > 0);
            assert_eq!(tx.request_id, Some(RequestId::new("req-2")));
        }
        other => panic!("expected live Tx, got {other:?}"),
    }

    // Revoke via /internal/revoke.
    let revoke_resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth("ops-internal-secret")
        .json(&json!({ "slice": "workspace:ws-ops", "client_id": "ops-client-1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(revoke_resp.status(), reqwest::StatusCode::OK);

    assert_eq!(
        recv_server_frame(&mut ws).await,
        ServerFrame::SliceRevoked {
            slice: slice.clone()
        }
    );

    // 3. Verify GET /metrics reflects snapshot, live tx, frames sent, and revocation.
    let metrics: HubMetricsSnapshot = http
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(metrics.connected_clients, 1);
    assert_eq!(metrics.active_subscriptions, 0); // revoked
    assert!(
        metrics.snapshots_served_total >= 1,
        "expected snapshots_served_total >= 1, got {}",
        metrics.snapshots_served_total
    );
    assert!(
        metrics.txs_pumped_total >= 1,
        "expected txs_pumped_total >= 1, got {}",
        metrics.txs_pumped_total
    );
    assert!(
        metrics.frames_sent_total > 0,
        "expected frames_sent_total > 0, got {}",
        metrics.frames_sent_total
    );
    assert_eq!(metrics.revocations_total, 1);

    // 4. Test time-based retention pruning (`prune_older_than` & `prune_settled_requests_older_than`)
    //    against real Postgres 18 by backdating xid1 and keeping xid2 fresh.
    let pg_source = PostgresChangeSource::new(pg.pool.clone(), schema);
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "UPDATE sync_outbox SET created_at = now() - interval '3 hours' WHERE xid = $1",
                &[&(xid1 as i64)],
            )
            .await
            .unwrap();
        client
            .execute(
                "UPDATE sync_settled_requests SET created_at = now() - interval '3 hours' WHERE xid = $1",
                &[&(xid1 as i64)],
            )
            .await
            .unwrap();
    }

    let pruned_floor = pg_source
        .prune_older_than(3600)
        .await
        .unwrap()
        .expect("expected pruned floor for backdated xid1");
    assert_eq!(pg_source.retention_floor().await.unwrap(), pruned_floor);

    // Confirm xid1 was deleted while xid2 remains in sync_outbox.
    {
        let client = pg.pool.get().await.unwrap();
        let remaining_xids: Vec<i64> = client
            .query("SELECT xid FROM sync_outbox ORDER BY xid ASC", &[])
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(remaining_xids, vec![xid2 as i64]);
    }

    let settled_deleted = pg_source
        .prune_settled_requests_older_than(3600)
        .await
        .unwrap();
    assert_eq!(settled_deleted, 1);

    // Confirm req-1 was deleted while req-2 remains in sync_settled_requests.
    {
        let client = pg.pool.get().await.unwrap();
        let remaining_reqs: Vec<String> = client
            .query(
                "SELECT request_id FROM sync_settled_requests ORDER BY request_id ASC",
                &[],
            )
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(remaining_reqs, vec!["req-2".to_string()]);
    }

    // 5. Signal graceful shutdown (even while the WS client is still open!) and verify
    //    `run_server_on_listener` disconnects clients and exits cleanly with `Ok(())`.
    let _ = shutdown_tx.send(true);
    let server_res = tokio::time::timeout(Duration::from_secs(5), server_task)
        .await
        .expect("server should shut down promptly")
        .expect("server task should not panic");
    assert!(
        server_res.is_ok(),
        "expected clean Ok(()) shutdown, got {server_res:?}"
    );
    drop(ws);
}

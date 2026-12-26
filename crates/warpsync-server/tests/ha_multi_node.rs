//! Multi-node High Availability (Tier 1) integration tests against real PostgreSQL 18:
//! - Concurrent HA node startup (advisory-locked migrations & capture triggers)
//! - Single-leader publishing (`warpsync_wakeup`) + lock-free follower fan-out (`warpsync_published`)
//! - Follower `/internal/wakeup` forwarding when `notify_on_write: false`
//! - Cluster-wide `/internal/revoke` + `CachedSliceAuthorizer` invalidation via `sync_revocations`
//! - Graceful leader drain (`/readyz` -> `503`), automatic follower promotion, and client failover
//! - Freshly booted HA node seeding `watermark` from `last_published_seq` (no historical replay)

use deadpool_postgres::{Config, Pool, Runtime};
use futures_util::{SinkExt, StreamExt};
use std::collections::BTreeMap;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use warpsync_protocol::{
    ClientFrame, ServerFrame, SliceId, SliceSubscription, PROTOCOL_VERSION,
};
use warpsync_server::{
    run_server_on_listener, AppConfig, Hs256JwtAuth, HubMetricsSnapshot, TableConfig,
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

        let client = pool.get().await.expect("connect to temp postgres");
        client
            .batch_execute(
                r#"
                CREATE TABLE tasks (
                    id TEXT PRIMARY KEY,
                    workspace_id TEXT NOT NULL,
                    title TEXT NOT NULL
                );
                CREATE TABLE workspace_members (
                    user_id TEXT NOT NULL,
                    workspace_id TEXT NOT NULL,
                    PRIMARY KEY (user_id, workspace_id)
                );
                "#,
            )
            .await
            .expect("create test tables");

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
            .arg("stop")
            .output();
    }
}

fn find_postgres_bin_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("PG_BIN_DIR") {
        let p = PathBuf::from(dir);
        if p.join("initdb").is_file() && p.join("pg_ctl").is_file() {
            return Some(p);
        }
    }
    let candidates = [
        "/opt/homebrew/opt/postgresql@18/bin",
        "/opt/homebrew/opt/postgresql@17/bin",
        "/opt/homebrew/opt/postgresql@16/bin",
        "/opt/homebrew/bin",
        "/usr/local/opt/postgresql@18/bin",
        "/usr/local/opt/postgresql@17/bin",
        "/usr/local/bin",
        "/usr/lib/postgresql/18/bin",
        "/usr/lib/postgresql/17/bin",
        "/usr/lib/postgresql/16/bin",
    ];
    for dir in candidates {
        let p = Path::new(dir);
        if p.join("initdb").is_file() && p.join("pg_ctl").is_file() {
            return Some(p.to_path_buf());
        }
    }
    None
}

fn pick_free_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn send_client_frame(ws: &mut WsStream, frame: &ClientFrame) {
    let json = serde_json::to_string(frame).unwrap();
    ws.send(WsMsg::Text(json.into())).await.unwrap();
}

async fn recv_server_frame(ws: &mut WsStream) -> ServerFrame {
    let deadline = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMsg::Text(text))) => {
                    return serde_json::from_str::<ServerFrame>(&text).unwrap();
                }
                Some(Ok(WsMsg::Ping(_))) | Some(Ok(WsMsg::Pong(_))) => continue,
                other => panic!("unexpected ws message: {other:?}"),
            }
        }
    })
    .await;
    deadline.expect("timed out waiting for server frame")
}

fn build_ha_config(
    database_url: String,
    notify_on_write: bool,
    shutdown_drain_ms: u64,
    auto_manage_triggers: bool,
) -> AppConfig {
    let mut prefix_slices = BTreeMap::new();
    prefix_slices.insert(
        "workspace".into(),
        vec![TableConfig {
            table: "tasks".into(),
            id_column: Some("id".into()),
            id_columns: None,
            columns: vec!["id".into(), "workspace_id".into(), "title".into()],
            slice_column: Some("workspace_id".into()),
            slice_columns: None,
            filter_sql: None,
            static_slice_value: None,
            target_table: None,
            column_expressions: BTreeMap::new(),
        }],
    );

    let mut slice_auth_sql = BTreeMap::new();
    slice_auth_sql.insert(
        "workspace".into(),
        "SELECT 1 FROM workspace_members WHERE user_id = $1 AND workspace_id = $2".into(),
    );

    AppConfig {
        bind_addr: "127.0.0.1:0".into(),
        database_url,
        jwt_secret: Some("ha-test-secret".into()),
        internal_secret: Some("ha-internal-secret".into()),
        auto_migrate: true,
        auto_manage_triggers,
        verify_triggers: false,
        listen_notify: true,
        notify_on_write,
        ha_mode: true,
        shutdown_drain_ms,
        leader_retry_ms: 80,
        // Deliberately long fallback poll (30s) so tests fail fast if LISTEN/NOTIFY
        // (`warpsync_wakeup`, `warpsync_published`, `warpsync_control`) ever breaks.
        fallback_poll_ms: 30_000,
        auth_cache_ttl_secs: 60,
        auth_cache_max_entries: 1000,
        prefix_slices,
        slice_auth_sql,
        ..AppConfig::default()
    }
}

async fn wait_ready(http: &reqwest::Client, base_url: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = http.get(format!("{base_url}/readyz")).send().await {
            if resp.status().is_success() {
                return;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "server at {base_url} never became ready"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn connect_and_subscribe(
    base_url: &str,
    token: &str,
    client_id: &str,
    slice: &SliceId,
    cursor: Option<u64>,
) -> (WsStream, u64) {
    let ws_url = format!("{}/sync/ws", base_url.replace("http://", "ws://"));
    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    send_client_frame(
        &mut ws,
        &ClientFrame::Hello {
            token: token.into(),
            client_id: client_id.into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    let ready = recv_server_frame(&mut ws).await;
    assert!(matches!(ready, ServerFrame::Ready { .. }));

    send_client_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(slice.clone(), cursor)],
        },
    )
    .await;

    // Identity JWT grants dynamically -> server emits updated Ready before Snapshot/Tx.
    let updated_ready = recv_server_frame(&mut ws).await;
    assert!(matches!(updated_ready, ServerFrame::Ready { .. }));

    if let Some(c) = cursor {
        (ws, c)
    } else {
        let snap_cursor = loop {
            match recv_server_frame(&mut ws).await {
                ServerFrame::SnapshotBegin { .. } | ServerFrame::SnapshotChunk { .. } => {}
                ServerFrame::SnapshotEnd { cursor, .. } => break cursor,
                other => panic!("expected snapshot frame, got {other:?}"),
            }
        };
        assert!(matches!(
            recv_server_frame(&mut ws).await,
            ServerFrame::CaughtUp { .. }
        ));
        (ws, snap_cursor)
    }
}

#[tokio::test]
async fn ha_two_nodes_live_fanout_cluster_revoke_failover_and_boot_watermark() {
    let pg = TempPostgres::start().await;
    let http = reqwest::Client::new();
    let ws_slice = SliceId::new("workspace:ws1");

    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO workspace_members (user_id, workspace_id) VALUES ('alice', 'ws1'), ('bob', 'ws1')",
                &[],
            )
            .await
            .unwrap();
    }

    // 1. Boot TWO HA nodes concurrently against the same Postgres 18 DB (tests advisory-locked
    //    auto_migrate + auto_manage_triggers with zero DDL race/deadlock).
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap();
    let base1 = format!("http://{addr1}");

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap();
    let base2 = format!("http://{addr2}");

    let (stop1_tx, stop1_rx) = watch::channel(false);
    let (stop2_tx, stop2_rx) = watch::channel(false);

    let cfg1 = build_ha_config(pg.database_url(), true, 300, true);
    let cfg2 = build_ha_config(pg.database_url(), true, 0, true);

    let task1 = tokio::spawn(run_server_on_listener(cfg1, l1, stop1_rx));
    let task2 = tokio::spawn(run_server_on_listener(cfg2, l2, stop2_rx));

    wait_ready(&http, &base1).await;
    wait_ready(&http, &base2).await;
    // Give both HA coordinators a moment to settle leader/follower roles.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let signer = Hs256JwtAuth::new("ha-test-secret");
    let alice_tok = signer
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();
    let bob_tok = signer
        .sign_identity("bob", Duration::from_secs(300))
        .unwrap();

    // Connect Alice to Node 1 and Bob to Node 2.
    let (mut ws_alice, _) =
        connect_and_subscribe(&base1, &alice_tok, "alice-dev", &ws_slice, None).await;
    let (mut ws_bob, _) =
        connect_and_subscribe(&base2, &bob_tok, "bob-dev", &ws_slice, None).await;

    // 2. Commit a row in Postgres -> BOTH leader and follower deliver the exact same Tx rapidly
    //    (well under the 30s fallback poll interval, proving `warpsync_wakeup` -> leader ->
    //    `warpsync_published` -> follower works end-to-end).
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title) VALUES ('t1', 'ws1', 'Hello HA')",
                &[],
            )
            .await
            .unwrap();
    }

    let (f_alice, f_bob) = tokio::join!(
        recv_server_frame(&mut ws_alice),
        recv_server_frame(&mut ws_bob)
    );
    let tx1_cursor = match (&f_alice, &f_bob) {
        (ServerFrame::Tx(a), ServerFrame::Tx(b)) => {
            assert_eq!(a.cursor, b.cursor);
            assert_eq!(a.slice, ws_slice);
            assert_eq!(a.ops.len(), 1);
            assert_eq!(a.ops, b.ops);
            a.cursor
        }
        other => panic!("expected matching Tx on both HA nodes, got {other:?}"),
    };

    // 3. Cluster-wide revocation: remove Bob's membership in Postgres, then POST /internal/revoke
    //    to Node 1 ONLY. Verify BOTH Alice (Node 1) and Bob (Node 2) receive SliceRevoked AND
    //    Node 2's 60s auth cache is invalidated immediately.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "DELETE FROM workspace_members WHERE user_id = 'bob' AND workspace_id = 'ws1'",
                &[],
            )
            .await
            .unwrap();
    }

    let rev_resp = http
        .post(format!("{base1}/internal/revoke"))
        .bearer_auth("ha-internal-secret")
        .json(&serde_json::json!({ "slice": "workspace:ws1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rev_resp.status(), reqwest::StatusCode::OK);

    let (rev_a, rev_b) = tokio::join!(
        recv_server_frame(&mut ws_alice),
        recv_server_frame(&mut ws_bob)
    );
    assert_eq!(
        rev_a,
        ServerFrame::SliceRevoked {
            slice: ws_slice.clone()
        }
    );
    assert_eq!(
        rev_b,
        ServerFrame::SliceRevoked {
            slice: ws_slice.clone()
        }
    );

    // Bob tries to re-subscribe on Node 2 -> must be denied immediately (auth cache cleared!).
    send_client_frame(
        &mut ws_bob,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(ws_slice.clone(), Some(tx1_cursor))],
        },
    )
    .await;
    let bob_denied = recv_server_frame(&mut ws_bob).await;
    assert_eq!(
        bob_denied,
        ServerFrame::SliceRevoked {
            slice: ws_slice.clone()
        }
    );

    // Alice (still a member) re-subscribes on Node 1 AND opens a second session on Node 2.
    send_client_frame(
        &mut ws_alice,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(ws_slice.clone(), Some(tx1_cursor))],
        },
    )
    .await;
    assert!(matches!(
        recv_server_frame(&mut ws_alice).await,
        ServerFrame::Ready { .. }
    ));
    assert!(matches!(
        recv_server_frame(&mut ws_alice).await,
        ServerFrame::CaughtUp { .. }
    ));

    let (mut ws_alice_n2, _) =
        connect_and_subscribe(&base2, &alice_tok, "alice-n2", &ws_slice, Some(tx1_cursor)).await;
    assert!(matches!(
        recv_server_frame(&mut ws_alice_n2).await,
        ServerFrame::CaughtUp { .. }
    ));

    // 4. Graceful leader shutdown + failover: shut down Node 1 (with 300ms drain).
    //    Verify `/readyz` flips to 503 during drain, leadership fails over cleanly to Node 2,
    //    and a new Postgres commit is published & delivered by Node 2 immediately.
    let _ = stop1_tx.send(true);
    tokio::time::sleep(Duration::from_millis(40)).await;
    let draining_readyz = http.get(format!("{base1}/readyz")).send().await;
    if let Ok(resp) = draining_readyz {
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "draining node should report 503 on /readyz"
        );
    }

    // Wait for Node 1 to finish draining and exit cleanly, and for Node 2 to hold leadership.
    task1.await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Commit 15 rows while only Node 2 is running -> Node 2 must publish and deliver all 15.
    let mut last_cursor = tx1_cursor;
    for i in 2..=16 {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title) VALUES ($1, 'ws1', $2)",
                &[&format!("t{i}"), &format!("Post-failover {i}")],
            )
            .await
            .unwrap();
        match recv_server_frame(&mut ws_alice_n2).await {
            ServerFrame::Tx(tx) => {
                assert!(tx.cursor > last_cursor);
                last_cursor = tx.cursor;
            }
            other => panic!("expected Tx after failover, got {other:?}"),
        }
    }
    assert!(last_cursor >= 16);

    // 5. Boot Node 3 after 16 commits are already published in `sync_outbox`:
    //    Verify Node 3 seeds `watermark >= last_cursor` at startup and skips replaying historical
    //    outbox rows (`txs_pumped_total == 0`), while a reconnecting client with an old cursor
    //    (`tx1_cursor`) still catches up all 15 missed transactions cleanly via `read_changes_published`.
    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr3 = l3.local_addr().unwrap();
    let base3 = format!("http://{addr3}");
    let (stop3_tx, stop3_rx) = watch::channel(false);
    let cfg3 = build_ha_config(pg.database_url(), true, 0, false);
    let task3 = tokio::spawn(run_server_on_listener(cfg3, l3, stop3_rx));
    wait_ready(&http, &base3).await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    let m3: HubMetricsSnapshot = http
        .get(format!("{base3}/metrics"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        m3.watermark >= last_cursor,
        "expected Node 3 startup watermark >= {last_cursor}, got {}",
        m3.watermark
    );
    assert_eq!(
        m3.txs_pumped_total, 0,
        "freshly booted Node 3 must not replay already-published historical outbox rows"
    );

    // Client fails over to Node 3 with its old cursor `tx1_cursor` and receives all 15 missed txs.
    let (mut ws_catchup, _) =
        connect_and_subscribe(&base3, &alice_tok, "alice-n3", &ws_slice, Some(tx1_cursor)).await;
    let mut prev = tx1_cursor;
    for _ in 2..=16 {
        match recv_server_frame(&mut ws_catchup).await {
            ServerFrame::Tx(tx) => {
                assert!(tx.cursor > prev);
                prev = tx.cursor;
            }
            other => panic!("expected catch-up Tx on Node 3, got {other:?}"),
        }
    }
    assert_eq!(prev, last_cursor);
    assert_eq!(
        recv_server_frame(&mut ws_catchup).await,
        ServerFrame::CaughtUp {
            slice: ws_slice.clone(),
            cursor: last_cursor,
        }
    );

    let _ = stop2_tx.send(true);
    let _ = stop3_tx.send(true);
    task2.await.unwrap().unwrap();
    task3.await.unwrap().unwrap();
}

#[tokio::test]
async fn ha_follower_internal_wakeup_nudges_leader_when_notify_on_write_is_false() {
    let pg = TempPostgres::start().await;
    let http = reqwest::Client::new();
    let ws_slice = SliceId::new("workspace:ws1");

    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO workspace_members (user_id, workspace_id) VALUES ('alice', 'ws1')",
                &[],
            )
            .await
            .unwrap();
    }

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base1 = format!("http://{}", l1.local_addr().unwrap());
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base2 = format!("http://{}", l2.local_addr().unwrap());

    let (stop1_tx, stop1_rx) = watch::channel(false);
    let (stop2_tx, stop2_rx) = watch::channel(false);

    // Start Node 1 first so Node 1 becomes leader, then Node 2 as follower, both with
    // `notify_on_write: false` and 30s fallback poll.
    let cfg1 = build_ha_config(pg.database_url(), false, 0, true);
    let task1 = tokio::spawn(run_server_on_listener(cfg1, l1, stop1_rx));
    wait_ready(&http, &base1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let cfg2 = build_ha_config(pg.database_url(), false, 0, false);
    let task2 = tokio::spawn(run_server_on_listener(cfg2, l2, stop2_rx));
    wait_ready(&http, &base2).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let signer = Hs256JwtAuth::new("ha-test-secret");
    let tok = signer
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();

    let (mut ws1, _) = connect_and_subscribe(&base1, &tok, "c-leader", &ws_slice, None).await;
    let (mut ws2, _) = connect_and_subscribe(&base2, &tok, "c-follower", &ws_slice, None).await;

    // Insert row (trigger emits NO pg_notify because notify_on_write = false).
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title) VALUES ('t-nw', 'ws1', 'No trigger notify')",
                &[],
            )
            .await
            .unwrap();
    }

    // Send POST /internal/wakeup to Node 2 (the FOLLOWER) ONLY.
    // Follower forwards `NOTIFY warpsync_wakeup` -> Leader publishes + emits `warpsync_published`
    // -> BOTH Leader and Follower deliver the Tx immediately!
    let resp = http
        .post(format!("{base2}/internal/wakeup"))
        .bearer_auth("ha-internal-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let (f1, f2) = tokio::join!(recv_server_frame(&mut ws1), recv_server_frame(&mut ws2));
    match (f1, f2) {
        (ServerFrame::Tx(a), ServerFrame::Tx(b)) => {
            assert_eq!(a.cursor, b.cursor);
            assert_eq!(a.ops, b.ops);
        }
        other => panic!("expected both nodes to deliver Tx after follower wakeup, got {other:?}"),
    }

    let _ = stop1_tx.send(true);
    let _ = stop2_tx.send(true);
    task1.await.unwrap().unwrap();
    task2.await.unwrap().unwrap();
}

async fn expect_ws_closed(ws: &mut WsStream) {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMsg::Close(_))) | Some(Err(_)) | None => return,
                Some(Ok(WsMsg::Ping(_))) | Some(Ok(WsMsg::Pong(_))) => continue,
                Some(Ok(other)) => panic!("expected WebSocket close, got {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for WebSocket close");
}

#[tokio::test]
async fn ha_subject_slice_and_full_subject_revocation_propagate_across_nodes() {
    let pg = TempPostgres::start().await;
    let http = reqwest::Client::new();
    let ws1 = SliceId::new("workspace:ws1");
    let ws2 = SliceId::new("workspace:ws2");

    // Pre-create a legacy `sync_revocations` table (slice NOT NULL, no subject column) to prove
    // MIGRATION_SQL upgrades existing databases cleanly in place.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .batch_execute(
                r#"
                CREATE TABLE sync_revocations (
                    seq BIGSERIAL PRIMARY KEY,
                    slice TEXT NOT NULL,
                    client_id TEXT,
                    origin_node TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                );
                INSERT INTO workspace_members (user_id, workspace_id)
                VALUES ('alice', 'ws1'), ('alice', 'ws2'), ('bob', 'ws1');
                "#,
            )
            .await
            .unwrap();
    }

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base1 = format!("http://{}", l1.local_addr().unwrap());
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base2 = format!("http://{}", l2.local_addr().unwrap());

    let (stop1_tx, stop1_rx) = watch::channel(false);
    let (stop2_tx, stop2_rx) = watch::channel(false);

    let cfg1 = build_ha_config(pg.database_url(), true, 0, true);
    let cfg2 = build_ha_config(pg.database_url(), true, 0, false);

    let task1 = tokio::spawn(run_server_on_listener(cfg1, l1, stop1_rx));
    wait_ready(&http, &base1).await;
    let task2 = tokio::spawn(run_server_on_listener(cfg2, l2, stop2_rx));
    wait_ready(&http, &base2).await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    let signer = Hs256JwtAuth::new("ha-test-secret");
    let alice_tok = signer
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();
    let bob_tok = signer
        .sign_identity("bob", Duration::from_secs(300))
        .unwrap();

    // Alice connects on BOTH Node 1 and Node 2; Bob connects on Node 2.
    let (mut ws_alice_n1, _) =
        connect_and_subscribe(&base1, &alice_tok, "alice-n1", &ws1, None).await;
    let (mut ws_alice_n2, _) =
        connect_and_subscribe(&base2, &alice_tok, "alice-n2", &ws1, None).await;
    let (mut ws_bob_n2, _) =
        connect_and_subscribe(&base2, &bob_tok, "bob-n2", &ws1, None).await;

    // Also subscribe both Alice sessions to ws2 so we can verify full subject disconnect revokes it.
    for ws in [&mut ws_alice_n1, &mut ws_alice_n2] {
        send_client_frame(
            ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(ws2.clone(), Some(0))],
            },
        )
        .await;
        assert!(matches!(recv_server_frame(ws).await, ServerFrame::Ready { .. }));
        assert!(matches!(
            recv_server_frame(ws).await,
            ServerFrame::CaughtUp { .. }
        ));
    }

    // 1. Per-subject slice revocation on Node 1 ONLY -> immediately revokes ws1 on BOTH Alice
    //    sessions (Node 1 + Node 2) and busts Node 2's (ws1, alice) auth cache, while Bob on Node 2
    //    stays connected and receives live updates on ws1.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "DELETE FROM workspace_members WHERE user_id = 'alice' AND workspace_id = 'ws1'",
                &[],
            )
            .await
            .unwrap();
    }

    let rev_slice_sub = http
        .post(format!("{base1}/internal/revoke"))
        .bearer_auth("ha-internal-secret")
        .json(&serde_json::json!({ "slice": "workspace:ws1", "subject": "alice" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rev_slice_sub.status(), reqwest::StatusCode::OK);

    let (rev_a1, rev_a2) = tokio::join!(
        recv_server_frame(&mut ws_alice_n1),
        recv_server_frame(&mut ws_alice_n2)
    );
    assert_eq!(rev_a1, ServerFrame::SliceRevoked { slice: ws1.clone() });
    assert_eq!(rev_a2, ServerFrame::SliceRevoked { slice: ws1.clone() });

    // Commit to ws1 -> Bob on Node 2 receives it uninterrupted.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title) VALUES ('t-bob-1', 'ws1', 'Bob keeps ws1')",
                &[],
            )
            .await
            .unwrap();
    }
    match recv_server_frame(&mut ws_bob_n2).await {
        ServerFrame::Tx(tx) => assert_eq!(tx.slice, ws1),
        other => panic!("expected bob on Node 2 to receive ws1 Tx, got {other:?}"),
    }

    // Alice trying to re-subscribe to ws1 on Node 2 is immediately denied (auth cache busted!).
    send_client_frame(
        &mut ws_alice_n2,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(ws1.clone(), Some(1))],
        },
    )
    .await;
    assert_eq!(
        recv_server_frame(&mut ws_alice_n2).await,
        ServerFrame::SliceRevoked { slice: ws1.clone() }
    );

    // 2. Full subject revocation on Node 1 ONLY -> disconnects BOTH Alice sessions (Node 1 + Node 2)
    //    with SliceRevoked(ws2) + session_revoked Error + close, invalidates Alice's auth cache on
    //    Node 2, and leaves Bob on Node 2 live.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "DELETE FROM workspace_members WHERE user_id = 'alice' AND workspace_id = 'ws2'",
                &[],
            )
            .await
            .unwrap();
    }

    let rev_sub = http
        .post(format!("{base1}/internal/revoke"))
        .bearer_auth("ha-internal-secret")
        .json(&serde_json::json!({ "subject": "alice" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rev_sub.status(), reqwest::StatusCode::OK);

    for ws in [&mut ws_alice_n1, &mut ws_alice_n2] {
        assert_eq!(
            recv_server_frame(ws).await,
            ServerFrame::SliceRevoked { slice: ws2.clone() }
        );
        match recv_server_frame(ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "session_revoked"),
            other => panic!("expected session_revoked on HA subject revoke, got {other:?}"),
        }
        expect_ws_closed(ws).await;
    }

    // Reconnecting as Alice on Node 2 cannot subscribe to ws2 (subject cache cleared on Node 2!).
    let ws_url2 = format!("{}/sync/ws", base2.replace("http://", "ws://"));
    let (mut ws_alice_retry, _) = tokio_tungstenite::connect_async(&ws_url2).await.unwrap();
    send_client_frame(
        &mut ws_alice_retry,
        &ClientFrame::Hello {
            token: alice_tok.clone(),
            client_id: "alice-retry".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(
        recv_server_frame(&mut ws_alice_retry).await,
        ServerFrame::Ready { .. }
    ));
    send_client_frame(
        &mut ws_alice_retry,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(ws2.clone(), Some(0))],
        },
    )
    .await;
    assert_eq!(
        recv_server_frame(&mut ws_alice_retry).await,
        ServerFrame::SliceRevoked { slice: ws2.clone() }
    );
    let _ = ws_alice_retry.close(None).await;

    // Bob on Node 2 is still live and receives another commit on ws1.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO tasks (id, workspace_id, title) VALUES ('t-bob-2', 'ws1', 'Bob still live')",
                &[],
            )
            .await
            .unwrap();
    }
    match recv_server_frame(&mut ws_bob_n2).await {
        ServerFrame::Tx(tx) => assert_eq!(tx.slice, ws1),
        other => panic!("expected bob on Node 2 to stay live, got {other:?}"),
    }

    // 3. Single-client disconnect `{ "client_id": "bob-n2" }` on Node 1 ONLY -> disconnects Bob on Node 2.
    let rev_cid = http
        .post(format!("{base1}/internal/revoke"))
        .bearer_auth("ha-internal-secret")
        .json(&serde_json::json!({ "client_id": "bob-n2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rev_cid.status(), reqwest::StatusCode::OK);

    assert_eq!(
        recv_server_frame(&mut ws_bob_n2).await,
        ServerFrame::SliceRevoked { slice: ws1.clone() }
    );
    match recv_server_frame(&mut ws_bob_n2).await {
        ServerFrame::Error { code, .. } => assert_eq!(code, "session_revoked"),
        other => panic!("expected session_revoked for bob-n2, got {other:?}"),
    }
    expect_ws_closed(&mut ws_bob_n2).await;

    let _ = stop1_tx.send(true);
    let _ = stop2_tx.send(true);
    task1.await.unwrap().unwrap();
    task2.await.unwrap().unwrap();
}

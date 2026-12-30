use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use warpsync_client::{
    AuthSession, ClientError, ConnectionState, FnTokenProvider, LocalClientConfig,
    MutationOutcome, QuerySubscription, SliceOptions, StaticTokenProvider, SyncSessionConfig,
    TableChangeEvent, WarpSyncClient, WarpSyncClientConfig,
};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    AsyncChangeSource, BoxFuture, CommittedTx, Cursor, RequestId, RowMap, RowOp, SliceId,
    SliceSnapshot, SourceError,
};
use warpsync_server::{
    build_router, AsyncSyncHub, Hs256JwtAuth, HubConfig, InMemorySourceAdapter, ServerConfig,
    SyncSourceAdapter,
};
use warpsync_sqlite::{ColumnDef, ColumnType, IndexDef, SchemaDef, SqliteError, TableDef};

const JWT_SECRET: &str = "warpsync-phase4-client-test-secret";

struct TestServer {
    addr: SocketAddr,
    hub: Arc<AsyncSyncHub>,
    tailer_shutdown: watch::Sender<bool>,
    tailer_handle: JoinHandle<()>,
    server_shutdown: watch::Sender<bool>,
    server_handle: JoinHandle<()>,
}

impl TestServer {
    async fn start(
        addr: SocketAddr,
        adapter: InMemorySourceAdapter,
        auth: Hs256JwtAuth,
    ) -> Self {
        Self::start_with_source(addr, Arc::new(adapter), auth).await
    }

    async fn start_with_source(
        addr: SocketAddr,
        source: Arc<dyn AsyncChangeSource>,
        auth: Hs256JwtAuth,
    ) -> Self {
        let hub = Arc::new(AsyncSyncHub::new(
            source,
            HubConfig {
                fallback_poll_interval: Duration::from_millis(50),
                ..HubConfig::default()
            },
        ));
        let (tailer_shutdown, tailer_rx) = watch::channel(false);
        let tailer_handle = Arc::clone(&hub).spawn_tailer(tailer_rx);

        let router = build_router(Arc::clone(&hub), Arc::new(auth), ServerConfig::default());

        let listener = bind_with_retry(addr).await;
        let bound_addr = listener.local_addr().expect("local_addr");

        let (server_shutdown, mut server_rx) = watch::channel(false);
        let server_handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = server_rx.wait_for(|&stop| stop).await;
                })
                .await
                .expect("axum serve failed");
        });

        Self {
            addr: bound_addr,
            hub,
            tailer_shutdown,
            tailer_handle,
            server_shutdown,
            server_handle,
        }
    }

    fn ws_url(&self) -> String {
        format!("ws://{}/sync/ws", self.addr)
    }

    async fn shutdown(self, client_ids: &[&str]) {
        for cid in client_ids {
            self.hub.disconnect_client(cid);
        }
        let _ = self.server_shutdown.send(true);
        let _ = self.tailer_shutdown.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), self.server_handle).await;
        let _ = tokio::time::timeout(Duration::from_secs(3), self.tailer_handle).await;
    }
}

async fn bind_with_retry(addr: SocketAddr) -> TcpListener {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match TcpListener::bind(addr).await {
            Ok(listener) => return listener,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("failed to bind {addr}: {err}"),
        }
    }
}

fn tasks_schema() -> SchemaDef {
    SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
        ],
        vec![IndexDef::new("idx_tasks_done", vec!["done".into()], false)],
    )])
}

fn task_row(id: &str, title: &str, done: bool) -> RowMap {
    let mut m = RowMap::new();
    m.insert("id".into(), json!(id));
    m.insert("title".into(), json!(title));
    m.insert("done".into(), json!(done));
    m
}

async fn recv_until(
    sub: &mut QuerySubscription,
    timeout: Duration,
    mut predicate: impl FnMut(&[RowMap]) -> bool,
) -> Vec<RowMap> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let rows = tokio::time::timeout(remaining, sub.recv())
            .await
            .expect("timed out waiting for reactive subscription update")
            .expect("reactive subscription closed unexpectedly");
        if predicate(&rows) {
            return rows;
        }
    }
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for condition"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn cold_sync_live_delta_and_reactive_subscription() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:ws1");

    // Seed initial snapshot row before client connects.
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: task_row("t1", "Initial task", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration("user-1", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    let config = WarpSyncClientConfig {
        ws_url: server.ws_url(),
        client_id: "client-cold-sync".into(),
        db_path: Some(db_path.clone()),
        ..WarpSyncClientConfig::default()
    };

    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert!(db_path.exists());

    // Verify initial snapshot via direct SQL query.
    let rows = client
        .query("SELECT id, title, done FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], json!("t1"));
    assert_eq!(rows[0]["title"], json!("Initial task"));
    assert_eq!(rows[0]["done"], json!(0));

    // Register reactive QuerySubscription and verify immediate initial emission.
    let mut sub = client
        .subscribe_query("SELECT id, title, done FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0]["id"], json!("t1"));

    // Commit live transaction and nudge hub tailer.
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t2".into(),
            row: task_row("t2", "Live delta task", true),
        }],
    );
    server.hub.notify_wakeup();

    // Reactive subscription receives updated rows immediately.
    let updated = recv_until(&mut sub, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(updated[1]["id"], json!("t2"));
    assert_eq!(updated[1]["title"], json!("Live delta task"));
    assert_eq!(updated[1]["done"], json!(1));

    // Verify helper inspection APIs and optimistic rejection rollback.
    assert_eq!(client.active_slices().await.unwrap(), vec![slice.clone()]);
    assert_eq!(client.read_all_rows().await.unwrap().len(), 2);

    let rejected_req = RequestId::new("req-reject-1");
    client
        .mutate_optimistic(
            rejected_req.clone(),
            slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-temp".into(),
                row: task_row("t-temp", "Will be rolled back", false),
            }],
        )
        .await
        .unwrap();
    let with_temp = recv_until(&mut sub, Duration::from_secs(2), |rows| rows.len() == 3).await;
    assert!(with_temp.iter().any(|r| r["id"] == json!("t-temp")));
    assert_eq!(client.pending_count().await.unwrap(), 1);

    client.reject_mutation(&rejected_req).await.unwrap();
    let rolled_back = recv_until(&mut sub, Duration::from_secs(2), |rows| rows.len() == 2).await;
    assert!(!rolled_back.iter().any(|r| r["id"] == json!("t-temp")));
    assert_eq!(client.pending_count().await.unwrap(), 0);

    // Drop subscription cleanly and shut down client.
    drop(sub);
    client.shutdown().await.unwrap();
    assert_eq!(client.status().state, ConnectionState::Disconnected);

    server.shutdown(&["client-cold-sync"]).await;
}

#[tokio::test]
async fn server_restart_offline_optimistic_and_auto_reconnect() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:restart");

    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: task_row("t1", "Before restart", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server1 = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;
    let addr = server1.addr;

    let token = auth
        .sign_for_duration("user-restart", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let dir = TempDir::new().unwrap();
    let config = WarpSyncClientConfig {
        ws_url: server1.ws_url(),
        client_id: "client-restart".into(),
        db_path: Some(dir.path().join("restart.sqlite")),
        initial_backoff: Duration::from_millis(40),
        max_backoff: Duration::from_millis(200),
        ..WarpSyncClientConfig::default()
    };

    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(client.cursor(&slice).await.unwrap(), Some(1));

    let mut sub = client
        .subscribe_query("SELECT id, title, done FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.len(), 1);

    // Completely shut down Axum server #1.
    let mut status_rx = client.subscribe_status();
    server1.shutdown(&["client-restart"]).await;

    // Wait for client to detect disconnection.
    tokio::time::timeout(Duration::from_secs(3), status_rx.wait_for(|s| !s.connected))
        .await
        .expect("timed out waiting for disconnect status")
        .unwrap();
    assert!(!client.status().connected);

    // Queue a local optimistic mutation while offline.
    let req_id = RequestId::new("req-offline-1");
    client
        .mutate_optimistic(
            req_id.clone(),
            slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-opt".into(),
                row: task_row("t-opt", "Optimistic draft", false),
            }],
        )
        .await
        .unwrap();

    assert_eq!(client.pending_count().await.unwrap(), 1);
    assert_eq!(client.status().pending_mutations, 1);

    // Local query and reactive subscription immediately show the optimistic row while disconnected.
    let offline_rows = client
        .query("SELECT id, title, done FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(offline_rows.len(), 2);
    assert_eq!(offline_rows[0]["id"], json!("t-opt"));
    assert_eq!(offline_rows[0]["title"], json!("Optimistic draft"));

    let sub_offline = recv_until(&mut sub, Duration::from_secs(2), |rows| rows.len() == 2).await;
    assert_eq!(sub_offline[0]["id"], json!("t-opt"));
    assert_eq!(sub_offline[0]["title"], json!("Optimistic draft"));

    // Commit BOTH a missed server tx AND the authoritative tx reconciling `req-offline-1`.
    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-missed".into(),
                row: task_row("t-missed", "Missed while offline", true),
            }],
        );
        outbox.commit_immediate(
            slice.clone(),
            Some(req_id.clone()),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-opt".into(),
                row: task_row("t-opt", "Authoritative confirmed", true),
            }],
        );
    }

    // Restart Axum server #2 on the EXACT same TCP port.
    let server2 = TestServer::start(addr, adapter.clone(), auth.clone()).await;

    // Wait for auto-reconnect + catch-up + optimistic reconciliation.
    let reconciled = recv_until(&mut sub, Duration::from_secs(5), |rows| {
        rows.len() == 3
            && rows
                .iter()
                .any(|r| r["id"] == json!("t-missed") && r["title"] == json!("Missed while offline"))
            && rows.iter().any(|r| {
                r["id"] == json!("t-opt")
                    && r["title"] == json!("Authoritative confirmed")
                    && r["done"] == json!(1)
            })
    })
    .await;
    assert_eq!(reconciled.len(), 3);

    assert_eq!(client.pending_count().await.unwrap(), 0);
    assert_eq!(client.cursor(&slice).await.unwrap(), Some(3));
    client.wait_synced(Duration::from_secs(3)).await.unwrap();
    let final_status = client.status();
    assert_eq!(final_status.state, ConnectionState::Synced);
    assert!(final_status.connected);
    assert_eq!(final_status.pending_mutations, 0);

    client.shutdown().await.unwrap();
    server2.shutdown(&["client-restart"]).await;
}

#[tokio::test]
async fn proactive_token_refresh_on_short_lived_jwt() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:jwt-refresh");

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    let fetch_count = Arc::new(AtomicUsize::new(0));
    let provider_fetches = Arc::clone(&fetch_count);
    let provider_auth = auth.clone();
    let provider_slice = slice.clone();

    let token_provider = Arc::new(FnTokenProvider::new(move || {
        let fetches = Arc::clone(&provider_fetches);
        let auth = provider_auth.clone();
        let slice = provider_slice.clone();
        async move {
            fetches.fetch_add(1, Ordering::SeqCst);
            let token = auth
                .sign_for_duration("user-refresh", std::slice::from_ref(&slice), Duration::from_secs(2))
                .map_err(|e| ClientError::Auth(e.to_string()))?;
            Ok(AuthSession::new(token, vec![slice]))
        }
    }));

    let config = WarpSyncClientConfig {
        ws_url: server.ws_url(),
        client_id: "client-jwt-refresh".into(),
        db_path: None,
        initial_backoff: Duration::from_millis(50),
        max_backoff: Duration::from_millis(200),
        refresh_before_expiry: Duration::from_secs(1),
        ..WarpSyncClientConfig::default()
    };

    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(fetch_count.load(Ordering::SeqCst), 1);

    // Commit transactions continuously across the proactive token refresh boundary.
    let total_commits = 10usize;
    for i in 0..total_commits {
        let id = format!("task-{i:02}");
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: id.clone(),
                row: task_row(&id, &format!("Task {i}"), i % 2 == 0),
            }],
        );
        server.hub.notify_wakeup();
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // Verify token provider was called automatically >= 2 times before expiry.
    wait_until(Duration::from_secs(4), || {
        fetch_count.load(Ordering::SeqCst) >= 2
    })
    .await;
    assert!(fetch_count.load(Ordering::SeqCst) >= 2);

    // Verify every single commit across the refresh boundary arrived with zero dropped ops.
    let mut sub = client
        .subscribe_query("SELECT id FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let rows = recv_until(&mut sub, Duration::from_secs(5), |rows| {
        rows.len() == total_commits
    })
    .await;
    for (i, row) in rows.iter().enumerate().take(total_commits) {
        assert_eq!(row["id"], json!(format!("task-{i:02}")));
    }

    client.wait_synced(Duration::from_secs(3)).await.unwrap();
    let final_status = client.status();
    assert_eq!(final_status.state, ConnectionState::Synced);
    assert_eq!(final_status.last_error, None);

    client.shutdown().await.unwrap();
    server.shutdown(&["client-jwt-refresh"]).await;
}

#[tokio::test]
async fn dynamic_set_slices_and_graceful_shutdown() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice_a = SliceId::new("slice:a");
    let slice_b = SliceId::new("slice:b");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a1".into(),
                row: task_row("a1", "Slice A initial", false),
            }],
        );
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b1".into(),
                row: task_row("b1", "Slice B initial", false),
            }],
        );
    }

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    // JWT grants both slices, but initial session starts subscribed only to `slice:a`.
    let token = auth
        .sign_for_duration(
            "user-slices",
            &[slice_a.clone(), slice_b.clone()],
            Duration::from_secs(300),
        )
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice_a.clone()]));

    let config = WarpSyncClientConfig {
        ws_url: server.ws_url(),
        client_id: "client-dynamic-slices".into(),
        db_path: None,
        ..WarpSyncClientConfig::default()
    };

    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(server.hub.connected_client_count(), 1);

    let initial_rows = client
        .query("SELECT id FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(initial_rows.len(), 1);
    assert_eq!(initial_rows[0]["id"], json!("a1"));
    assert_eq!(client.status().active_slices, vec![slice_a.clone()]);

    let mut sub = client
        .subscribe_query("SELECT id, title FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();

    // Dynamically add `slice:b` -> receives `slice:b` snapshot + live deltas.
    client
        .set_slices(vec![slice_a.clone(), slice_b.clone()])
        .await
        .unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(
        client.status().active_slices,
        vec![slice_a.clone(), slice_b.clone()]
    );

    let after_add = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b1"))
    })
    .await;
    assert_eq!(after_add.len(), 2);

    adapter.write().commit_immediate(
        slice_b.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "b2".into(),
            row: task_row("b2", "Slice B live", true),
        }],
    );
    server.hub.notify_wakeup();

    let after_b_live = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b2"))
    })
    .await;
    assert_eq!(after_b_live.len(), 3);

    // Dynamically unsubscribe `slice:a` (keep only `slice:b`).
    client.set_slices(vec![slice_b.clone()]).await.unwrap();
    assert_eq!(client.status().active_slices, vec![slice_b.clone()]);
    assert_eq!(client.status().synced_slices, vec![slice_b.clone()]);

    // Wait briefly for server to process Unsubscribe before committing to both slices.
    tokio::time::sleep(Duration::from_millis(50)).await;

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a2-ignored".into(),
                row: task_row("a2-ignored", "Should not arrive", false),
            }],
        );
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b3".into(),
                row: task_row("b3", "Slice B after unsub", true),
            }],
        );
    }
    server.hub.notify_wakeup();

    // `b3` arrives, proving the tailer pumped both commits, while `a2-ignored` was NOT delivered.
    let after_unsub = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b3"))
    })
    .await;
    assert!(
        !after_unsub.iter().any(|r| r["id"] == json!("a2-ignored")),
        "unsubscribed slice:a delta should not be delivered"
    );

    // Graceful shutdown disconnects cleanly from the hub.
    client.shutdown().await.unwrap();
    wait_until(Duration::from_secs(3), || {
        server.hub.connected_client_count() == 0
    })
    .await;
    assert_eq!(server.hub.connected_client_count(), 0);
    assert_eq!(client.status().state, ConnectionState::Disconnected);
    assert!(matches!(
        client.query("SELECT id FROM tasks", vec![]).await,
        Err(ClientError::Closed)
    ));

    server.shutdown(&[]).await;
}

#[tokio::test]
async fn breaking_schema_change_triggers_automatic_resubscribe() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:schema-resync");

    let mut row = task_row("t1", "Needs priority", false);
    row.insert("priority".into(), json!(42));
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row,
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration("user-schema", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let config = WarpSyncClientConfig::new(server.ws_url(), "client-schema-resync");
    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Breaking schema change: add a NOT NULL `priority` column without a default -> triggers resync.
    let v2_schema = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
            ColumnDef::new("priority", ColumnType::Integer, false),
        ],
        vec![],
    )]);

    let report = client.apply_schema(v2_schema).await.unwrap();
    assert!(report.resync_triggered);

    // Wait for automatic re-subscribe + fresh snapshot with the new column populated.
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let rows = client
        .query("SELECT id, title, priority FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], json!("t1"));
    assert_eq!(rows[0]["priority"], json!(42));

    client.shutdown().await.unwrap();
    server.shutdown(&["client-schema-resync"]).await;
}

struct InstrumentedSource {
    inner: InMemorySourceAdapter,
    snapshot_calls: Arc<Mutex<Vec<SliceId>>>,
    snapshot_delays: BTreeMap<SliceId, Duration>,
}

impl InstrumentedSource {
    fn new(inner: InMemorySourceAdapter) -> Self {
        Self {
            inner,
            snapshot_calls: Arc::new(Mutex::new(Vec::new())),
            snapshot_delays: BTreeMap::new(),
        }
    }

    fn with_delay(mut self, slice: SliceId, delay: Duration) -> Self {
        self.snapshot_delays.insert(slice, delay);
        self
    }

    fn snapshot_calls(&self) -> Vec<SliceId> {
        self.snapshot_calls.lock().unwrap().clone()
    }

    fn snapshot_count(&self, slice: &SliceId) -> usize {
        self.snapshot_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|s| *s == slice)
            .count()
    }
}

impl AsyncChangeSource for InstrumentedSource {
    fn read_changes<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        self.inner.read_changes(slice, after_cursor, limit)
    }

    fn read_snapshot<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
        let delay = self.snapshot_delays.get(slice).copied();
        self.snapshot_calls.lock().unwrap().push(slice.clone());
        Box::pin(async move {
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            self.inner.read_snapshot(slice).await
        })
    }

    fn tail_committed<'a>(
        &'a self,
        after_watermark: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
        self.inner.tail_committed(after_watermark, limit)
    }
}

#[tokio::test]
async fn sliced_schema_rebuild_only_resyncs_affected_slices() {
    let adapter = SyncSourceAdapter::in_memory();
    let ws_slice = SliceId::new("workspace:w1");
    let notes_slice = SliceId::new("notes:n1");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            ws_slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: task_row("t1", "Unchanged task", false),
            }],
        );
        let mut note = RowMap::new();
        note.insert("id".into(), json!("n1"));
        note.insert("body".into(), json!("Hello notes"));
        note.insert("pinned".into(), json!(true));
        outbox.commit_immediate(
            notes_slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "notes".into(),
                id: "n1".into(),
                row: note,
            }],
        );
    }

    let source = Arc::new(InstrumentedSource::new(adapter.clone()));
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start_with_source(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&source) as Arc<dyn AsyncChangeSource>,
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration(
            "user-sliced-rebuild",
            &[ws_slice.clone(), notes_slice.clone()],
            Duration::from_secs(300),
        )
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(
        token,
        vec![ws_slice.clone(), notes_slice.clone()],
    ));

    let v1_schema = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
            ],
            vec![],
        ),
        TableDef::new(
            "notes",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![],
        ),
    ]);

    let mut slice_tables = BTreeMap::new();
    slice_tables.insert("workspace".to_string(), vec!["tasks".to_string()]);
    slice_tables.insert("notes".to_string(), vec!["notes".to_string()]);

    let config = WarpSyncClientConfig::new(server.ws_url(), "client-sliced-rebuild")
        .with_slice_tables(slice_tables);

    let client = WarpSyncClient::connect(config, v1_schema, token_provider)
        .await
        .unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    assert_eq!(source.snapshot_count(&ws_slice), 1);
    assert_eq!(source.snapshot_count(&notes_slice), 1);
    // `workspace:w1` last changed at 1, but the server said it is current up to 2.
    assert_eq!(client.cursor(&ws_slice).await.unwrap(), Some(2));
    assert_eq!(client.cursor(&notes_slice).await.unwrap(), Some(2));

    // Breaking rebuild on `notes` only (adding non-null `pinned` without default).
    let v2_schema = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
            ],
            vec![],
        ),
        TableDef::new(
            "notes",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
                ColumnDef::new("pinned", ColumnType::Boolean, false),
            ],
            vec![],
        ),
    ]);

    let report = client.apply_schema(v2_schema).await.unwrap();
    assert!(report.resync_triggered);
    assert_eq!(report.rebuilt_tables, vec!["notes".to_string()]);

    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Only `notes:n1` re-synced; `workspace:w1` kept its cursor and was never re-snapshotted.
    assert_eq!(source.snapshot_count(&ws_slice), 1);
    assert_eq!(source.snapshot_count(&notes_slice), 2);

    let notes = client
        .query("SELECT id, body, pinned FROM notes ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0]["pinned"], json!(1));

    let tasks = client
        .query("SELECT id, title FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0]["id"], json!("t1"));

    client.shutdown().await.unwrap();
    server.shutdown(&["client-sliced-rebuild"]).await;
}

#[tokio::test]
async fn additive_nullable_column_backfills_existing_rows_on_affected_slice_only() {
    let adapter = SyncSourceAdapter::in_memory();
    let space_slice = SliceId::new("space:s1");
    let notes_slice = SliceId::new("notes:n1");

    {
        let mut outbox = adapter.write();
        let mut item = RowMap::new();
        item.insert("id".into(), json!("item-1"));
        item.insert("kind".into(), json!("custom"));
        item.insert("file_type".into(), json!("matter/sheet"));
        outbox.commit_immediate(
            space_slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "items".into(),
                id: "item-1".into(),
                row: item,
            }],
        );

        let mut note = RowMap::new();
        note.insert("id".into(), json!("note-1"));
        note.insert("body".into(), json!("Keep me warm"));
        outbox.commit_immediate(
            notes_slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "notes".into(),
                id: "note-1".into(),
                row: note,
            }],
        );
    }

    let source = Arc::new(InstrumentedSource::new(adapter.clone()));
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start_with_source(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&source) as Arc<dyn AsyncChangeSource>,
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration(
            "user-additive-backfill",
            &[space_slice.clone(), notes_slice.clone()],
            Duration::from_secs(300),
        )
        .unwrap();

    let v1_schema = SchemaDef::new(vec![
        TableDef::new(
            "items",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("kind", ColumnType::Text, false),
            ],
            vec![],
        ),
        TableDef::new(
            "notes",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![],
        ),
    ]);

    let v2_schema = SchemaDef::new(vec![
        TableDef::new(
            "items",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("kind", ColumnType::Text, false),
                ColumnDef::new("fileType", ColumnType::Text, true).with_source_name("file_type"),
            ],
            vec![],
        ),
        TableDef::new(
            "notes",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![],
        ),
    ]);

    let mut slice_tables = BTreeMap::new();
    slice_tables.insert("space".to_string(), vec!["items".to_string()]);
    slice_tables.insert("notes".to_string(), vec!["notes".to_string()]);

    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("upgrade-backfill.db");

    // 1. Old app build syncs both slices on v1 schema (dropping unknown `file_type`).
    {
        let token_provider = Arc::new(StaticTokenProvider::new(
            token.clone(),
            vec![space_slice.clone(), notes_slice.clone()],
        ));
        let mut config = WarpSyncClientConfig::new(server.ws_url(), "client-additive-v1")
            .with_slice_tables(slice_tables.clone());
        config.db_path = Some(db_path.clone());
        let client = WarpSyncClient::connect(config, v1_schema, token_provider)
            .await
            .unwrap();
        client.wait_synced(Duration::from_secs(5)).await.unwrap();
        assert_eq!(source.snapshot_count(&space_slice), 1);
        assert_eq!(source.snapshot_count(&notes_slice), 1);
        client.shutdown().await.unwrap();
    }

    // 2. Upgraded app build reopens the same SQLite DB with v2 schema (nullable `fileType` added):
    //    only `space:s1` re-snapshots and backfills `fileType = "matter/sheet"`; `notes:n1` stays warm.
    {
        let token_provider = Arc::new(StaticTokenProvider::new(
            token,
            vec![space_slice.clone(), notes_slice.clone()],
        ));
        let mut config = WarpSyncClientConfig::new(server.ws_url(), "client-additive-v2")
            .with_slice_tables(slice_tables);
        config.db_path = Some(db_path.clone());
        let client = WarpSyncClient::connect(config, v2_schema, token_provider)
            .await
            .unwrap();
        client.wait_synced(Duration::from_secs(5)).await.unwrap();

        assert_eq!(source.snapshot_count(&space_slice), 2);
        assert_eq!(source.snapshot_count(&notes_slice), 1);

        let items = client
            .query("SELECT id, kind, fileType FROM items ORDER BY id", vec![])
            .await
            .unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["id"], json!("item-1"));
        assert_eq!(items[0]["kind"], json!("custom"));
        assert_eq!(items[0]["fileType"], json!("matter/sheet"));

        let notes = client
            .query("SELECT id, body FROM notes ORDER BY id", vec![])
            .await
            .unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0]["body"], json!("Keep me warm"));

        client.shutdown().await.unwrap();
    }

    server
        .shutdown(&["client-additive-v1", "client-additive-v2"])
        .await;
}

#[tokio::test]
async fn subscribe_slice_refcounting_and_ttl_grace_eviction() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice_a = SliceId::new("slice:pinned");
    let slice_b = SliceId::new("slice:ephemeral");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a1".into(),
                row: task_row("a1", "Pinned task", false),
            }],
        );
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b1".into(),
                row: task_row("b1", "Ephemeral task", false),
            }],
        );
    }

    let source = Arc::new(InstrumentedSource::new(adapter.clone()));
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start_with_source(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&source) as Arc<dyn AsyncChangeSource>,
        auth.clone(),
    )
    .await;

    // JWT grants both slices, but only `slice:pinned` is subscribed by default.
    let token = auth
        .sign_for_duration(
            "user-ttl",
            &[slice_a.clone(), slice_b.clone()],
            Duration::from_secs(300),
        )
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice_a.clone()]));
    let config = WarpSyncClientConfig::new(server.ws_url(), "client-ttl");
    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_for_slice(&slice_a, Duration::from_secs(5)).await.unwrap();
    assert_eq!(client.status().active_slices, vec![slice_a.clone()]);

    // Ref-count 2 handles on `slice_b` with different TTLs -> effective TTL is max(150ms, 50ms) = 150ms.
    let h1 = client
        .subscribe_slice(
            slice_b.clone(),
            SliceOptions::default()
                .with_priority(2)
                .with_ttl(Duration::from_millis(150)),
        )
        .await
        .unwrap();
    let h2 = client
        .subscribe_slice(
            slice_b.clone(),
            SliceOptions::default()
                .with_priority(0)
                .with_ttl(Duration::from_millis(50)),
        )
        .await
        .unwrap();

    client.wait_for_slice(&slice_b, Duration::from_secs(5)).await.unwrap();
    assert_eq!(source.snapshot_count(&slice_b), 1);
    assert_eq!(client.cursor(&slice_b).await.unwrap(), Some(2));

    // Unsubscribing h1 leaves refcount == 1 -> slice stays subscribed indefinitely.
    h1.unsubscribe().await;
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert!(client.status().active_slices.contains(&slice_b));
    assert_eq!(client.cursor(&slice_b).await.unwrap(), Some(2));

    // Unsubscribing h2 drops refcount to 0 -> enters 150ms TTL grace window.
    h2.unsubscribe().await;
    tokio::time::sleep(Duration::from_millis(75)).await;
    assert!(
        client.status().active_slices.contains(&slice_b),
        "slice_b must remain active during 150ms TTL grace window"
    );
    assert_eq!(client.cursor(&slice_b).await.unwrap(), Some(2));
    let rows_during_grace = client
        .query("SELECT id FROM tasks WHERE id = 'b1'", vec![])
        .await
        .unwrap();
    assert_eq!(rows_during_grace.len(), 1);

    // Re-subscribe before 150ms elapses with ttl = 60ms -> cancels eviction with zero round-trip!
    let h3 = client
        .subscribe_slice(
            slice_b.clone(),
            SliceOptions::default()
                .with_priority(0)
                .with_ttl(Duration::from_millis(60)),
        )
        .await
        .unwrap();
    assert_eq!(
        source.snapshot_count(&slice_b),
        1,
        "re-subscribing during TTL grace must not trigger a new snapshot round-trip"
    );

    // Wait past the original 150ms deadline while holding h3 -> still active & hot.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(client.status().active_slices.contains(&slice_b));
    assert_eq!(client.cursor(&slice_b).await.unwrap(), Some(2));

    // Drop h3 (testing Drop path as well) with 60ms TTL -> evicts after ~60ms.
    let release_at = Instant::now();
    drop(h3);

    wait_until(Duration::from_secs(2), || {
        !client.status().active_slices.contains(&slice_b)
    })
    .await;
    assert!(
        release_at.elapsed() >= Duration::from_millis(45),
        "slice should not evict before its 60ms TTL grace window elapses"
    );
    assert_eq!(client.cursor(&slice_b).await.unwrap(), None);
    let evicted_rows = client
        .query("SELECT id FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(evicted_rows.len(), 1);
    assert_eq!(evicted_rows[0]["id"], json!("a1"));

    // Confirm server also unsubscribed `slice_b`: commit to both slices and verify only `a2` arrives.
    tokio::time::sleep(Duration::from_millis(40)).await;
    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b2".into(),
                row: task_row("b2", "Should not arrive while unsubscribed", false),
            }],
        );
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a2".into(),
                row: task_row("a2", "Pinned live delta", true),
            }],
        );
    }
    server.hub.notify_wakeup();

    let mut sub = client
        .subscribe_query("SELECT id FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let after_evict = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("a2"))
    })
    .await;
    assert!(!after_evict.iter().any(|r| r["id"] == json!("b2")));

    // Re-subscribing after full eviction on the same WS session works cleanly and receives `b1` + `b2`.
    let h4 = client
        .subscribe_slice(slice_b.clone(), SliceOptions::default())
        .await
        .unwrap();
    client.wait_for_slice(&slice_b, Duration::from_secs(5)).await.unwrap();
    let rehydrated = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b2"))
    })
    .await;
    assert!(rehydrated.iter().any(|r| r["id"] == json!("b1")));
    assert!(rehydrated.iter().any(|r| r["id"] == json!("b2")));
    assert_eq!(source.snapshot_count(&slice_b), 2);

    // Explicitly unsubscribing and evicting immediately unsubscribes and wipes local cursor + rows.
    h4.unsubscribe_and_evict().await;
    assert!(!client.status().active_slices.contains(&slice_b));
    assert_eq!(client.cursor(&slice_b).await.unwrap(), None);

    client.shutdown().await.unwrap();
    server.shutdown(&["client-ttl"]).await;
}

#[tokio::test]
async fn priority_ordering_wait_for_priority_and_wait_for_slice() {
    let adapter = SyncSourceAdapter::in_memory();
    // Choose lexicographically inverted names so priority (0 vs 3) overrides alphabetical order.
    let slice_low = SliceId::new("slice:a_history_low");
    let slice_high = SliceId::new("slice:z_workspace_high");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_low.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "low-1".into(),
                row: task_row("low-1", "Background history", false),
            }],
        );
        outbox.commit_immediate(
            slice_high.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "high-1".into(),
                row: task_row("high-1", "Active workspace", false),
            }],
        );
    }

    // Delay only the low-priority slice snapshot so we can prove `wait_for_priority(0)` resolves
    // well before the priority-3 history slice completes.
    let source = Arc::new(
        InstrumentedSource::new(adapter.clone())
            .with_delay(slice_low.clone(), Duration::from_millis(350)),
    );
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start_with_source(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&source) as Arc<dyn AsyncChangeSource>,
        auth.clone(),
    )
    .await;

    // Gate token fetch until both handles are registered so both slices travel in one Subscribe frame.
    let gate = Arc::new(Notify::new());
    let provider_gate = Arc::clone(&gate);
    let token = auth
        .sign_for_duration(
            "user-prio",
            &[slice_low.clone(), slice_high.clone()],
            Duration::from_secs(300),
        )
        .unwrap();
    let token_provider = Arc::new(FnTokenProvider::new(move || {
        let g = Arc::clone(&provider_gate);
        let tok = token.clone();
        async move {
            g.notified().await;
            Ok(AuthSession::new(tok, vec![]))
        }
    }));

    let config = WarpSyncClientConfig::new(server.ws_url(), "client-prio");
    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    // Register low-priority slice first, then high-priority slice.
    let _h_low = client
        .subscribe_slice(slice_low.clone(), SliceOptions::default().with_priority(3))
        .await
        .unwrap();
    let _h_high = client
        .subscribe_slice(slice_high.clone(), SliceOptions::default().with_priority(0))
        .await
        .unwrap();

    // Release handshake.
    let started = Instant::now();
    gate.notify_one();

    // `wait_for_priority(0)` must complete as soon as `slice_high` finishes, BEFORE `slice_low` (350ms).
    client
        .wait_for_priority(0, Duration::from_secs(5))
        .await
        .unwrap();
    let p0_elapsed = started.elapsed();
    let st_after_p0 = client.status();
    assert!(st_after_p0.synced_slices.contains(&slice_high));
    assert!(
        !st_after_p0.synced_slices.contains(&slice_low),
        "priority-3 slice should still be streaming when wait_for_priority(0) returns (elapsed={p0_elapsed:?})"
    );

    // Confirm high-priority slice was snapshotted before low-priority slice.
    let calls = source.snapshot_calls();
    assert!(!calls.is_empty());
    assert_eq!(
        calls[0], slice_high,
        "priority 0 slice must be streamed before priority 3 slice, got {calls:?}"
    );

    // `wait_for_slice` on an unsubscribed slice times out cleanly.
    let missing_slice = SliceId::new("slice:not-subscribed");
    let timeout_err = client
        .wait_for_slice(&missing_slice, Duration::from_millis(50))
        .await;
    assert!(matches!(timeout_err, Err(ClientError::Timeout)));

    // `wait_for_slice` on the priority-3 slice resolves once its delayed snapshot finishes.
    client
        .wait_for_slice(&slice_low, Duration::from_secs(5))
        .await
        .unwrap();
    let final_rows = client
        .query("SELECT id FROM tasks ORDER BY id", vec![])
        .await
        .unwrap();
    assert_eq!(final_rows.len(), 2);
    assert_eq!(final_rows[0]["id"], json!("high-1"));
    assert_eq!(final_rows[1]["id"], json!("low-1"));

    // After shutdown, `wait_for_slice` returns `Err(ClientError::Closed)`.
    client.shutdown().await.unwrap();
    assert!(matches!(
        client
            .wait_for_slice(&slice_high, Duration::from_secs(1))
            .await,
        Err(ClientError::Closed)
    ));

    server.shutdown(&["client-prio"]).await;
}

#[tokio::test]
async fn execute_local_fts5_join_reactivity_and_protected_table_guard() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:local-writes");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice.clone(),
            None,
            vec![
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t1".into(),
                    row: task_row("t1", "Build WarpSync runtime", false),
                },
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t2".into(),
                    row: task_row("t2", "Ship release notes", false),
                },
            ],
        );
    }

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration("user-local", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));
    let config = WarpSyncClientConfig::new(server.ws_url(), "client-local");
    let client = WarpSyncClient::connect(config, tasks_schema(), token_provider)
        .await
        .unwrap();

    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Create a co-located local table + FTS5 virtual table in one batch.
    let ddl_res = client
        .execute_local_batch(
            "CREATE TABLE local_notes (task_id TEXT PRIMARY KEY NOT NULL, note TEXT NOT NULL);
             CREATE VIRTUAL TABLE notes_fts USING fts5(task_id UNINDEXED, body);",
        )
        .await
        .unwrap();
    assert!(ddl_res.touched_tables.contains("local_notes"));

    // Populate both local tables via parameterized `execute_local`.
    let ins_res = client
        .execute_local(
            "INSERT INTO local_notes (task_id, note) VALUES (?1, ?2)",
            vec![json!("t1"), json!("local draft v1")],
        )
        .await
        .unwrap();
    assert_eq!(ins_res.rows_affected, 1);
    assert!(ins_res.touched_tables.contains("local_notes"));

    client
        .execute_local(
            "INSERT INTO notes_fts (task_id, body) VALUES (?1, ?2)",
            vec![json!("t1"), json!("warpsync offline first sqlite")],
        )
        .await
        .unwrap();

    // Query FTS5 joined with synced `tasks`.
    let fts_rows = client
        .query(
            "SELECT t.id, t.title
             FROM tasks t
             JOIN notes_fts f ON f.task_id = t.id
             WHERE notes_fts MATCH 'warpsync'",
            vec![],
        )
        .await
        .unwrap();
    assert_eq!(fts_rows.len(), 1);
    assert_eq!(fts_rows[0]["id"], json!("t1"));

    // Subscribe to a reactive JOIN query spanning synced `tasks` and local `local_notes`.
    let mut join_sub = client
        .subscribe_query(
            "SELECT t.id, t.title, n.note
             FROM tasks t
             JOIN local_notes n ON n.task_id = t.id
             ORDER BY t.id",
            vec![],
            None,
        )
        .await
        .unwrap();

    let initial = tokio::time::timeout(Duration::from_secs(2), join_sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0]["note"], json!("local draft v1"));

    // Updating the local table immediately triggers the reactive JOIN subscription.
    client
        .execute_local(
            "UPDATE local_notes SET note = ?1 WHERE task_id = ?2",
            vec![json!("local draft v2"), json!("t1")],
        )
        .await
        .unwrap();
    let after_local = recv_until(&mut join_sub, Duration::from_secs(2), |rows| {
        rows.len() == 1 && rows[0]["note"] == json!("local draft v2")
    })
    .await;
    assert_eq!(after_local[0]["title"], json!("Build WarpSync runtime"));

    // Updating the synced table from the server also fires the same reactive JOIN subscription.
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: task_row("t1", "Build WarpSync runtime v2", true),
        }],
    );
    server.hub.notify_wakeup();
    let after_server = recv_until(&mut join_sub, Duration::from_secs(3), |rows| {
        rows.len() == 1 && rows[0]["title"] == json!("Build WarpSync runtime v2")
    })
    .await;
    assert_eq!(after_server[0]["note"], json!("local draft v2"));

    // Authorizer guard rejects direct INSERT / DELETE on synced tables and internal `_sync_*` tables.
    let insert_err = client
        .execute_local(
            "INSERT INTO tasks (id, title, done) VALUES (?1, ?2, ?3)",
            vec![json!("illegal"), json!("nope"), json!(0)],
        )
        .await;
    assert!(
        matches!(
            insert_err,
            Err(ClientError::Sqlite(SqliteError::ProtectedTableWrite { ref table, .. }))
            if table == "tasks"
        ),
        "expected ProtectedTableWrite on tasks INSERT, got {insert_err:?}"
    );

    let delete_err = client
        .execute_local("DELETE FROM tasks WHERE id = ?1", vec![json!("t1")])
        .await;
    assert!(
        matches!(
            delete_err,
            Err(ClientError::Sqlite(SqliteError::ProtectedTableWrite { ref table, .. }))
            if table == "tasks"
        ),
        "expected ProtectedTableWrite on tasks DELETE, got {delete_err:?}"
    );

    let internal_err = client
        .execute_local_batch("DELETE FROM _sync_cursors;")
        .await;
    assert!(
        matches!(
            internal_err,
            Err(ClientError::Sqlite(SqliteError::ProtectedTableWrite { .. }))
        ),
        "expected ProtectedTableWrite on _sync_cursors, got {internal_err:?}"
    );

    drop(join_sub);
    client.shutdown().await.unwrap();
    server.shutdown(&["client-local"]).await;
}

#[tokio::test]
async fn subscribe_tables_filtered_and_unfiltered_events() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:table-events");

    let mut comment_row = RowMap::new();
    comment_row.insert("id".into(), json!("c1"));
    comment_row.insert("body".into(), json!("First comment"));

    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![
            RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: task_row("t1", "Initial task", false),
            },
            RowOp::Upsert {
                table: "comments".into(),
                id: "c1".into(),
                row: comment_row,
            },
        ],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;

    // Start connected with zero initial slices so table listeners are attached before snapshot.
    let token = auth
        .sign_for_duration("user-tables", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![]));

    let multi_schema = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("done", ColumnType::Boolean, false).with_default("0"),
            ],
            vec![],
        ),
        TableDef::new(
            "comments",
            vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![],
        ),
    ]);

    let config = WarpSyncClientConfig::new(server.ws_url(), "client-table-events");
    let client = WarpSyncClient::connect(config, multi_schema, token_provider)
        .await
        .unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let mut all_sub = client.subscribe_tables(None).await.unwrap();
    let mut tasks_sub = client
        .subscribe_tables(Some(BTreeSet::from(["tasks".to_string()])))
        .await
        .unwrap();
    let mut local_sub = client
        .subscribe_tables(Some(BTreeSet::from(["drafts".to_string()])))
        .await
        .unwrap();

    // 1. Snapshot touches both `tasks` and `comments`.
    let _slice_handle = client
        .subscribe_slice(slice.clone(), SliceOptions::default())
        .await
        .unwrap();
    client.wait_for_slice(&slice, Duration::from_secs(5)).await.unwrap();

    let snap_all = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        snap_all,
        TableChangeEvent {
            tables: BTreeSet::from(["comments".to_string(), "tasks".to_string()]),
        }
    );
    let snap_tasks = tokio::time::timeout(Duration::from_secs(2), tasks_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        snap_tasks,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    // 2. Live delta on `comments` only: fires unfiltered `all_sub`, NOT `tasks_sub`.
    let mut comment2 = RowMap::new();
    comment2.insert("id".into(), json!("c2"));
    comment2.insert("body".into(), json!("Second comment"));
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "comments".into(),
            id: "c2".into(),
            row: comment2,
        }],
    );
    server.hub.notify_wakeup();

    let delta_comments = tokio::time::timeout(Duration::from_secs(3), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delta_comments,
        TableChangeEvent {
            tables: BTreeSet::from(["comments".to_string()]),
        }
    );
    assert!(tasks_sub.try_next().is_err());

    // 3. Live delta on `tasks`: fires both `all_sub` and `tasks_sub`.
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t2".into(),
            row: task_row("t2", "Live task", true),
        }],
    );
    server.hub.notify_wakeup();

    let delta_all = tokio::time::timeout(Duration::from_secs(3), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delta_all,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );
    let delta_tasks = tokio::time::timeout(Duration::from_secs(3), tasks_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delta_tasks,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    // 4. Optimistic mutation on `tasks`: fires both `all_sub` and `tasks_sub`.
    let req_id = RequestId::new("req-table-event-opt");
    client
        .mutate_optimistic(
            req_id.clone(),
            slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-opt".into(),
                row: task_row("t-opt", "Optimistic", false),
            }],
        )
        .await
        .unwrap();
    let opt_all = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        opt_all,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );
    let opt_tasks = tokio::time::timeout(Duration::from_secs(2), tasks_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        opt_tasks,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    // 5. Rejecting the optimistic mutation fires both `all_sub` and `tasks_sub`.
    client.reject_mutation(&req_id).await.unwrap();
    let rej_all = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rej_all,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );
    let rej_tasks = tokio::time::timeout(Duration::from_secs(2), tasks_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rej_tasks,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    // 6. `execute_local` / `execute_local_batch` on local table `drafts` fires `all_sub` and `local_sub`.
    client
        .execute_local_batch("CREATE TABLE drafts (id TEXT PRIMARY KEY NOT NULL, body TEXT);")
        .await
        .unwrap();
    let ddl_all = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert!(ddl_all.tables.contains("drafts"));
    let ddl_local = tokio::time::timeout(Duration::from_secs(2), local_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ddl_local,
        TableChangeEvent {
            tables: BTreeSet::from(["drafts".to_string()]),
        }
    );

    client
        .execute_local(
            "INSERT INTO drafts (id, body) VALUES (?1, ?2)",
            vec![json!("d1"), json!("hello")],
        )
        .await
        .unwrap();
    let ins_all = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ins_all,
        TableChangeEvent {
            tables: BTreeSet::from(["drafts".to_string()]),
        }
    );
    let ins_local = tokio::time::timeout(Duration::from_secs(2), local_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ins_local,
        TableChangeEvent {
            tables: BTreeSet::from(["drafts".to_string()]),
        }
    );
    assert!(tasks_sub.try_next().is_err());

    // Dropping `local_sub` unsubscribes cleanly without affecting remaining listeners.
    drop(local_sub);
    client
        .execute_local(
            "INSERT INTO drafts (id, body) VALUES (?1, ?2)",
            vec![json!("d2"), json!("after drop")],
        )
        .await
        .unwrap();
    let after_drop = tokio::time::timeout(Duration::from_secs(2), all_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_drop,
        TableChangeEvent {
            tables: BTreeSet::from(["drafts".to_string()]),
        }
    );

    // Shutting down closes active table subscriptions cleanly (`next()` returns `None`).
    client.shutdown().await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), all_sub.next())
            .await
            .unwrap(),
        None
    );

    server.shutdown(&["client-table-events"]).await;
}

#[tokio::test]
async fn unsubscribe_keeps_cache_for_incremental_catchup_and_evict_slice_wipes_local_rows() {
    let adapter = SyncSourceAdapter::in_memory();
    let slice_a = SliceId::new("slice:pinned-cache");
    let slice_b = SliceId::new("slice:warm-cache");

    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a1".into(),
                row: task_row("a1", "Pinned task", false),
            }],
        );
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b1".into(),
                row: task_row("b1", "Cached slice initial row", false),
            }],
        );
    }

    let source = Arc::new(InstrumentedSource::new(adapter.clone()));
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start_with_source(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&source) as Arc<dyn AsyncChangeSource>,
        auth.clone(),
    )
    .await;

    let token = auth
        .sign_for_duration(
            "user-cache-evict",
            &[slice_a.clone(), slice_b.clone()],
            Duration::from_secs(300),
        )
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice_a.clone()]));
    let client = WarpSyncClient::connect(
        WarpSyncClientConfig::new(server.ws_url(), "client-cache-evict"),
        tasks_schema(),
        token_provider,
    )
    .await
    .unwrap();

    client
        .wait_for_slice(&slice_a, Duration::from_secs(5))
        .await
        .unwrap();

    let mut sub = client
        .subscribe_query("SELECT id, title FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    let mut table_sub = client
        .subscribe_tables(Some(BTreeSet::from(["tasks".to_string()])))
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0]["id"], json!("a1"));

    // 1. Subscribe to `slice_b` with `ttl: None` -> snapshot_count == 1, rows + cursor present.
    let h1 = client
        .subscribe_slice(slice_b.clone(), SliceOptions::default())
        .await
        .unwrap();
    assert_eq!(h1.slice(), &slice_b);
    client
        .wait_for_slice(&slice_b, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(source.snapshot_count(&slice_b), 1);
    let cursor_after_first = client.cursor(&slice_b).await.unwrap();
    assert_eq!(cursor_after_first, Some(2));
    let with_b1 = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b1"))
    })
    .await;
    assert_eq!(with_b1.len(), 2);
    let _ = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();

    // 2. Call `h1.unsubscribe().await` -> stops live WS updates while KEEPING local rows + cursor warm!
    h1.unsubscribe().await;
    assert!(!client.status().active_slices.contains(&slice_b));
    assert!(!client.status().synced_slices.contains(&slice_b));
    assert_eq!(
        client.cursor(&slice_b).await.unwrap(),
        cursor_after_first,
        "plain unsubscribe must preserve local cursor for incremental catch-up"
    );
    let cached_rows = client
        .query("SELECT id FROM tasks WHERE id = 'b1'", vec![])
        .await
        .unwrap();
    assert_eq!(
        cached_rows.len(),
        1,
        "plain unsubscribe must keep local SQLite rows warm"
    );

    // 3. Commit a new delta to `slice_b` (and a probe delta to `slice_a`) while unsubscribed.
    tokio::time::sleep(Duration::from_millis(40)).await;
    {
        let mut outbox = adapter.write();
        outbox.commit_immediate(
            slice_b.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b2-missed".into(),
                row: task_row("b2-missed", "Committed while unsubscribed", true),
            }],
        );
        outbox.commit_immediate(
            slice_a.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a2".into(),
                row: task_row("a2", "Pinned probe delta", false),
            }],
        );
    }
    server.hub.notify_wakeup();

    // `a2` arrives immediately, proving tailer pumped both commits, while `b2-missed` is NOT delivered yet.
    let while_unsub = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("a2"))
    })
    .await;
    assert!(
        !while_unsub.iter().any(|r| r["id"] == json!("b2-missed")),
        "delta on unsubscribed slice_b must not arrive while unsubscribed"
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();

    // 4. Re-subscribe to `slice_b` -> catches up INCREMENTALLY from saved cursor with ZERO second snapshot!
    let h2 = client
        .subscribe_slice(slice_b.clone(), SliceOptions::default())
        .await
        .unwrap();
    client
        .wait_for_slice(&slice_b, Duration::from_secs(5))
        .await
        .unwrap();
    let caught_up = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b2-missed"))
    })
    .await;
    assert!(caught_up.iter().any(|r| r["id"] == json!("b1")));
    assert!(caught_up.iter().any(|r| r["id"] == json!("b2-missed")));
    assert_eq!(
        source.snapshot_count(&slice_b),
        1,
        "re-subscribing after plain unsubscribe must catch up incrementally with ZERO second snapshot"
    );
    assert!(
        client.cursor(&slice_b).await.unwrap().unwrap() > cursor_after_first.unwrap(),
        "cursor should advance incrementally on catch-up"
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();

    // 5a. Call `h2.unsubscribe_and_evict().await` -> deletes local rows & cursor and fires reactive queries + table listeners!
    h2.unsubscribe_and_evict().await;
    assert!(!client.status().active_slices.contains(&slice_b));
    assert_eq!(client.cursor(&slice_b).await.unwrap(), None);
    let after_unsub_evict = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        !rows.iter().any(|r| r["id"] == json!("b1"))
            && !rows.iter().any(|r| r["id"] == json!("b2-missed"))
    })
    .await;
    assert_eq!(after_unsub_evict.len(), 2); // only a1, a2 remain
    let evict_event = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        evict_event,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    // 5b. Re-subscribe (cold snapshot #2 since it was evicted) and test explicit `client.evict_slice(&slice_b).await`!
    let _h3 = client
        .subscribe_slice(slice_b.clone(), SliceOptions::default())
        .await
        .unwrap();
    client
        .wait_for_slice(&slice_b, Duration::from_secs(5))
        .await
        .unwrap();
    let rehydrated = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        rows.iter().any(|r| r["id"] == json!("b1"))
            && rows.iter().any(|r| r["id"] == json!("b2-missed"))
    })
    .await;
    assert_eq!(rehydrated.len(), 4);
    assert_eq!(source.snapshot_count(&slice_b), 2);
    let _ = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();

    client.evict_slice(&slice_b).await.unwrap();
    assert!(!client.status().active_slices.contains(&slice_b));
    assert_eq!(client.cursor(&slice_b).await.unwrap(), None);
    let after_explicit_evict = recv_until(&mut sub, Duration::from_secs(3), |rows| {
        !rows.iter().any(|r| r["id"] == json!("b1"))
            && !rows.iter().any(|r| r["id"] == json!("b2-missed"))
    })
    .await;
    assert_eq!(after_explicit_evict.len(), 2);
    let evict_event_2 = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        evict_event_2,
        TableChangeEvent {
            tables: BTreeSet::from(["tasks".to_string()]),
        }
    );

    drop(_h3);
    drop(sub);
    drop(table_sub);
    client.shutdown().await.unwrap();
    server.shutdown(&["client-cache-evict"]).await;
}

// ============================================================================
// Stage 1 (v0.2.0): Offline-First open_local / connect_sync / disconnect_sync,
// Interactive Read/Write Transactions, Pooled Reads, and Torture Stress Test
// ============================================================================

#[tokio::test]
async fn offline_open_local_tx_lifecycle_connect_disconnect_reconnect() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("offline_first.sqlite");

    // 1. Open completely offline with file-backed WAL DB and ReadPool.
    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(db_path.clone()),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 4,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    assert_eq!(client.status().state, ConnectionState::Disconnected);
    assert!(!client.status().connected);
    assert!(db_path.exists());

    // Offline local DDL + execute_local_many + execute_unchecked.
    client
        .execute_local_batch(
            "CREATE TABLE local_commands (
                id TEXT PRIMARY KEY NOT NULL,
                payload TEXT NOT NULL,
                retries INTEGER NOT NULL DEFAULT 0
             );",
        )
        .await
        .unwrap();

    let mut table_sub = client
        .subscribe_tables(Some(BTreeSet::from(["local_commands".to_string()])))
        .await
        .unwrap();

    let many = client
        .execute_local_many(
            "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
            vec![
                vec![json!("c1"), json!("first"), json!(0)],
                vec![json!("c2"), json!("second"), json!(1)],
            ],
        )
        .await
        .unwrap();
    assert_eq!(many.rows_affected, 2);
    let ev = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev.tables, BTreeSet::from(["local_commands".to_string()]));

    // 2. Interactive write tx: commit, explicit rollback, and drop-without-commit rollback!
    let wtx_commit = client.begin_write_tx().await.unwrap();
    wtx_commit
        .execute_local(
            "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
            &[json!("c3"), json!("from-tx"), json!(2)],
        )
        .await
        .unwrap();
    let inside_tx = wtx_commit
        .query("SELECT id FROM local_commands ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(inside_tx.len(), 3);
    // ReadPool outside uncommitted tx still sees only committed rows (2)!
    let outside_before = client
        .query_rows("SELECT id FROM local_commands ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(outside_before.len(), 2);
    wtx_commit.commit().await.unwrap();

    let ev_commit = tokio::time::timeout(Duration::from_secs(2), table_sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_commit.tables, BTreeSet::from(["local_commands".to_string()]));

    // Explicit rollback emits zero notifications and leaves DB untouched.
    let wtx_rb = client.begin_write_tx().await.unwrap();
    wtx_rb
        .execute_local(
            "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
            &[json!("c-rb"), json!("never"), json!(0)],
        )
        .await
        .unwrap();
    wtx_rb.rollback().await.unwrap();

    // Drop without commit automatically rolls back and never deadlocks subsequent writes!
    {
        let wtx_drop = client.begin_write_tx().await.unwrap();
        wtx_drop
            .execute_local(
                "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
                &[json!("c-drop"), json!("dropped"), json!(0)],
            )
            .await
            .unwrap();
        // drop wtx_drop without commit or rollback
    }

    // Verify neither rolled-back row exists AND actor is completely healthy.
    let raw_cmds = client
        .query_raw(
            "SELECT id, payload, retries FROM local_commands ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(raw_cmds.column_names, vec!["id", "payload", "retries"]);
    assert_eq!(raw_cmds.rows.len(), 3);
    assert!(table_sub.try_next().is_err());

    // 3. Interactive read tx snapshot isolation on ReadPool.
    let rtx = client.begin_read_tx().await.unwrap();
    let snap_before = rtx
        .query_raw("SELECT COUNT(*) FROM local_commands", &[])
        .await
        .unwrap();
    assert_eq!(snap_before.rows, vec![vec![json!(3)]]);

    // Concurrent write commits while read tx holds its snapshot!
    client
        .execute_local(
            "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
            vec![json!("c4"), json!("while-reading"), json!(0)],
        )
        .await
        .unwrap();

    // Read tx still sees snapshot count = 3!
    let snap_during = rtx
        .query("SELECT COUNT(*) AS cnt FROM local_commands", &[])
        .await
        .unwrap();
    assert_eq!(snap_during[0]["cnt"], json!(3));
    rtx.finish().await.unwrap();

    // Fresh query sees count = 4!
    let after_rtx = client
        .query_raw("SELECT COUNT(*) FROM local_commands", &[])
        .await
        .unwrap();
    assert_eq!(after_rtx.rows, vec![vec![json!(4)]]);

    // 4. Attach live sync via `connect_sync`!
    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:offline-life");
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: task_row("t1", "Server task 1", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;
    let token = auth
        .sign_for_duration("user-offline", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let mut sync_cfg = SyncSessionConfig::new(
        server.ws_url(),
        "client-offline-life",
        token_provider.clone(),
    );
    sync_cfg.initial_slices = vec![slice.clone()];

    let mut sub = client
        .subscribe_query("SELECT id, title FROM tasks ORDER BY id", vec![], None)
        .await
        .unwrap();
    assert!(sub.recv().await.unwrap().is_empty());

    client.connect_sync(sync_cfg.clone()).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let synced_rows = recv_until(&mut sub, Duration::from_secs(3), |rows| rows.len() == 1).await;
    assert_eq!(synced_rows[0]["title"], json!("Server task 1"));

    // 5. `disconnect_sync` stops ONLY the WS supervisor; local reads/writes stay alive!
    client.disconnect_sync().await.unwrap();
    assert_eq!(client.status().state, ConnectionState::Disconnected);
    assert!(!client.status().connected);

    // Local writes + pooled reads keep working offline!
    client
        .execute_local(
            "INSERT INTO local_commands (id, payload, retries) VALUES (?1, ?2, ?3)",
            vec![json!("c5"), json!("after-disconnect"), json!(0)],
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .query_raw("SELECT COUNT(*) FROM local_commands", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![json!(5)]]
    );

    // Server commits a new delta while client is disconnected.
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t2".into(),
            row: task_row("t2", "Server task 2", true),
        }],
    );

    // 6. Reconnect via `connect_sync` and catch up incrementally!
    client.connect_sync(sync_cfg).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let caught_up = recv_until(&mut sub, Duration::from_secs(3), |rows| rows.len() == 2).await;
    assert_eq!(caught_up[1]["id"], json!("t2"));
    assert_eq!(caught_up[1]["title"], json!("Server task 2"));

    // Also test `:memory:` open_local + begin_read_tx + execute_unchecked_many!
    let mem_client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: None,
        schema: tasks_schema(),
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();
    mem_client
        .execute_unchecked_many(
            "INSERT INTO tasks (id, title, done) VALUES (?1, ?2, ?3)",
            vec![
                vec![json!("m1"), json!("Mem 1"), json!(false)],
                vec![json!("m2"), json!("Mem 2"), json!(true)],
            ],
        )
        .await
        .unwrap();
    let mem_rtx = mem_client.begin_read_tx().await.unwrap();
    let mem_rows = mem_rtx
        .query_raw("SELECT id, done FROM tasks ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(
        mem_rows.rows,
        vec![vec![json!("m1"), json!(0)], vec![json!("m2"), json!(1)]]
    );
    mem_rtx.finish().await.unwrap();
    mem_client.shutdown().await.unwrap();

    drop(sub);
    drop(table_sub);
    client.shutdown().await.unwrap();
    server.shutdown(&["client-offline-life"]).await;
}

#[tokio::test]
async fn concurrent_wal_torture_stress_test_preserves_sqlite_integrity() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("torture.sqlite");

    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(db_path.clone()),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 4,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    // Create local_commands + _ws_diff + diff triggers on synced `tasks` table.
    client
        .execute_local_batch(
            "CREATE TABLE local_commands (
                id TEXT PRIMARY KEY NOT NULL,
                worker INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                payload TEXT NOT NULL
             );
             CREATE TABLE _ws_diff (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                op TEXT NOT NULL,
                row_id TEXT NOT NULL
             );
             CREATE TRIGGER diff_tasks_ins AFTER INSERT ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id) VALUES ('ins', NEW.id);
             END;
             CREATE TRIGGER diff_tasks_upd AFTER UPDATE ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id) VALUES ('upd', NEW.id);
             END;
             CREATE TRIGGER diff_tasks_del AFTER DELETE ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id) VALUES ('del', OLD.id);
             END;",
        )
        .await
        .unwrap();

    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:torture");
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "seed-0".into(),
            row: task_row("seed-0", "Seed", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;
    let token = auth
        .sign_for_duration("user-torture", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let mut sync_cfg = SyncSessionConfig::new(server.ws_url(), "client-torture", token_provider);
    sync_cfg.initial_slices = vec![slice.clone()];

    client.connect_sync(sync_cfg).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Stream 240 live server delta transactions concurrently with 4 write-tx workers and 4 read workers!
    const TOTAL_DELTAS: usize = 240;
    const WRITE_WORKERS: usize = 4;
    const TXS_PER_WRITER: usize = 35;
    const READ_WORKERS: usize = 4;
    const READ_ITERS: usize = 60;

    let adapter_streamer = adapter.clone();
    let slice_streamer = slice.clone();
    let streamer = tokio::spawn(async move {
        for i in 1..=TOTAL_DELTAS {
            let id = format!("live-{i:04}");
            let op = if i % 10 == 0 {
                // Patch an earlier row to exercise AFTER UPDATE diff trigger.
                RowOp::Patch {
                    table: "tasks".into(),
                    id: format!("live-{:04}", i - 1),
                    fields: {
                        let mut m = RowMap::new();
                        m.insert("done".into(), json!(true));
                        m
                    },
                }
            } else {
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: id.clone(),
                    row: task_row(&id, &format!("Live task {i}"), false),
                }
            };
            adapter_streamer
                .write()
                .commit_immediate(slice_streamer.clone(), None, vec![op]);
            if i % 15 == 0 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    });

    let mut writer_handles = Vec::new();
    for worker in 0..WRITE_WORKERS {
        let c = client.clone();
        writer_handles.push(tokio::spawn(async move {
            let mut committed_rows = 0usize;
            for seq in 0..TXS_PER_WRITER {
                let wtx = c.begin_write_tx().await.unwrap();
                let id_a = format!("w{worker}-s{seq}-a");
                let id_b = format!("w{worker}-s{seq}-b");
                wtx.execute_local(
                    "INSERT INTO local_commands (id, worker, seq, payload) VALUES (?1, ?2, ?3, ?4)",
                    &[json!(id_a), json!(worker as i64), json!(seq as i64), json!("single")],
                )
                .await
                .unwrap();
                wtx.execute_local_many(
                    "INSERT INTO local_commands (id, worker, seq, payload) VALUES (?1, ?2, ?3, ?4)",
                    vec![vec![
                        json!(id_b),
                        json!(worker as i64),
                        json!(seq as i64),
                        json!("many"),
                    ]],
                )
                .await
                .unwrap();
                let _ = wtx
                    .query_raw(
                        "SELECT COUNT(*) FROM local_commands WHERE worker = ?1",
                        &[json!(worker as i64)],
                    )
                    .await
                    .unwrap();

                if seq % 11 == 9 {
                    // Explicit rollback
                    wtx.rollback().await.unwrap();
                } else if seq % 11 == 10 {
                    // Implicit drop-rollback
                    drop(wtx);
                } else {
                    wtx.commit().await.unwrap();
                    committed_rows += 2;
                }
            }
            committed_rows
        }));
    }

    let mut reader_handles = Vec::new();
    for _ in 0..READ_WORKERS {
        let c = client.clone();
        reader_handles.push(tokio::spawn(async move {
            for iter in 0..READ_ITERS {
                let rows = c
                    .query_rows("SELECT id, title, done FROM tasks ORDER BY id LIMIT 10", &[])
                    .await
                    .unwrap();
                assert!(!rows.is_empty());

                let raw = c
                    .query_raw(
                        "SELECT COUNT(*) FROM local_commands WHERE seq >= ?1",
                        &[json!(0)],
                    )
                    .await
                    .unwrap();
                assert_eq!(raw.rows.len(), 1);

                if iter % 4 == 0 {
                    let rtx = c.begin_read_tx().await.unwrap();
                    let t_cnt_1 = rtx
                        .query_raw("SELECT COUNT(*) FROM tasks", &[])
                        .await
                        .unwrap();
                    let d_cnt = rtx
                        .query("SELECT COUNT(*) AS cnt FROM _ws_diff", &[])
                        .await
                        .unwrap();
                    let t_cnt_2 = rtx
                        .query_raw("SELECT COUNT(*) FROM tasks", &[])
                        .await
                        .unwrap();
                    // Snapshot consistency inside read tx!
                    assert_eq!(t_cnt_1.rows, t_cnt_2.rows);
                    assert!(d_cnt[0]["cnt"].as_i64().unwrap() >= 1);
                    if iter % 8 == 0 {
                        drop(rtx);
                    } else {
                        rtx.finish().await.unwrap();
                    }
                }
            }
        }));
    }

    streamer.await.unwrap();
    let mut expected_local_rows = 0usize;
    for h in writer_handles {
        expected_local_rows += h.await.unwrap();
    }
    for h in reader_handles {
        h.await.unwrap();
    }

    // Wait until all 240 live server deltas have been applied locally (cursor == 1 + 240 = 241).
    let expected_cursor = (1 + TOTAL_DELTAS) as u64;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if client.cursor(&slice).await.unwrap() == Some(expected_cursor) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for cursor {expected_cursor}, got {:?}",
            client.cursor(&slice).await.unwrap()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify exact committed local_commands count, synced tasks count, and diff trigger rows.
    let local_count = client
        .query_raw("SELECT COUNT(*) FROM local_commands", &[])
        .await
        .unwrap();
    assert_eq!(local_count.rows, vec![vec![json!(expected_local_rows as i64)]]);

    let expected_tasks = 1 + TOTAL_DELTAS - (TOTAL_DELTAS / 10);
    let task_count = client
        .query_raw("SELECT COUNT(*) FROM tasks", &[])
        .await
        .unwrap();
    assert_eq!(task_count.rows, vec![vec![json!(expected_tasks as i64)]]);

    let diff_count = client
        .query_raw("SELECT COUNT(*) FROM _ws_diff", &[])
        .await
        .unwrap();
    assert!(
        diff_count.rows[0][0].as_i64().unwrap() >= (1 + TOTAL_DELTAS) as i64,
        "diff triggers must fire for seed + every live delta; got {:?}",
        diff_count.rows
    );

    // Strictly assert SQLite database integrity!
    let integrity = client
        .query_raw("PRAGMA integrity_check;", &[])
        .await
        .unwrap();
    assert_eq!(integrity.rows, vec![vec![json!("ok")]]);

    client.shutdown().await.unwrap();
    server.shutdown(&["client-torture"]).await;
}

// ---------------------------------------------------------------------------------------------
// A resumed slice is not "synced" until the server's backlog has been applied.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn wait_synced_after_reconnect_waits_for_the_backlog() {
    const BACKLOG: usize = 400;

    let dir = TempDir::new().unwrap();
    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(dir.path().join("catch_up.sqlite")),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 2,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new("workspace:catch-up");
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "seed".into(),
            row: task_row("seed", "Seed", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start("127.0.0.1:0".parse().unwrap(), adapter.clone(), auth.clone())
        .await;
    let token = auth
        .sign_for_duration("user-catch-up", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let mut sync_cfg = SyncSessionConfig::new(
        server.ws_url(),
        "client-catch-up",
        Arc::new(StaticTokenProvider::new(token, vec![slice.clone()])),
    );
    sync_cfg.initial_slices = vec![slice.clone()];

    let count_tasks = |client: WarpSyncClient| async move {
        client
            .query_raw("SELECT COUNT(*) FROM tasks", &[])
            .await
            .unwrap()
            .rows[0][0]
            .as_i64()
            .unwrap()
    };

    // Cold sync: one row.
    client.connect_sync(sync_cfg.clone()).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(count_tasks(client.clone()).await, 1);

    // Go offline and let the server move well ahead.
    client.disconnect_sync().await.unwrap();
    for i in 0..BACKLOG {
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: format!("b{i}"),
                row: task_row(&format!("b{i}"), "Backlog", false),
            }],
        );
    }

    // Reconnect. The slice resumes from its cursor, so no snapshot marks the end of catch-up.
    // `wait_synced` must still hold until every missed change is in local SQLite.
    client.connect_sync(sync_cfg).await.unwrap();
    client.wait_synced(Duration::from_secs(10)).await.unwrap();
    assert_eq!(count_tasks(client.clone()).await, 1 + BACKLOG as i64);
    assert_eq!(client.status().synced_slices, vec![slice.clone()]);

    client.shutdown().await.unwrap();
    server.shutdown(&["client-catch-up"]).await;
}

/// Forwards connections to `target`, dropping each one after `limit` bytes from the server.
/// Returns its address and how many connections it has dropped.
async fn proxy_dropping_after(target: SocketAddr, limit: u64) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let drops = Arc::clone(&dropped);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let drops = Arc::clone(&drops);
            tokio::spawn(async move {
                let mut server = TcpStream::connect(target).await.unwrap();
                let (mut from_client, mut to_client) = client.split();
                let (from_server, mut to_server) = server.split();
                let mut from_server = from_server.take(limit);
                tokio::select! {
                    _ = tokio::io::copy(&mut from_client, &mut to_server) => {}
                    _ = tokio::io::copy(&mut from_server, &mut to_client) => {
                        drops.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    (addr, dropped)
}

#[tokio::test]
async fn a_snapshot_larger_than_any_connection_survives_completes_in_parts() {
    const ROWS: usize = 600;
    let slice = SliceId::new("workspace:large");
    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new().with_snapshot_part_rows(50));
    for i in 0..ROWS {
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: format!("t{i:04}"),
                row: task_row(&format!("t{i:04}"), &"x".repeat(2000), false),
            }],
        );
    }
    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start("127.0.0.1:0".parse().unwrap(), adapter, auth.clone()).await;
    // The slice is 1.2 MB, and no connection gets more than a third of it.
    let (proxy, dropped) = proxy_dropping_after(server.addr, 400_000).await;

    let dir = TempDir::new().unwrap();
    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(dir.path().join("large.sqlite")),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 2,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();
    let token = auth
        .sign_for_duration("user-large", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let mut config = SyncSessionConfig::new(
        format!("ws://{proxy}/sync/ws"),
        "client-large",
        Arc::new(StaticTokenProvider::new(token, vec![slice.clone()])),
    );
    config.initial_slices = vec![slice];
    client.connect_sync(config).await.unwrap();
    client.wait_synced(Duration::from_secs(30)).await.unwrap();

    let count = client.query_raw("SELECT COUNT(*) FROM tasks", &[]).await.unwrap();
    assert_eq!(count.rows[0][0], json!(ROWS));
    let dropped = dropped.load(Ordering::Relaxed);
    assert!((2..=5).contains(&dropped), "{dropped} connections dropped");

    client.shutdown().await.unwrap();
    server.shutdown(&["client-large"]).await;
}

/// A local client, a server holding one seeded task, and the config that connects them.
async fn send_queue_fixture(
    name: &str,
) -> (
    TempDir,
    WarpSyncClient,
    InMemorySourceAdapter,
    TestServer,
    SyncSessionConfig,
    SliceId,
) {
    let dir = TempDir::new().unwrap();
    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(dir.path().join("send_queue.sqlite")),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 2,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    let adapter = SyncSourceAdapter::in_memory();
    let slice = SliceId::new(format!("workspace:{name}"));
    adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "seed".into(),
            row: task_row("seed", "Seed", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start("127.0.0.1:0".parse().unwrap(), adapter.clone(), auth.clone())
        .await;
    let token = auth
        .sign_for_duration(name, std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let mut sync_cfg = SyncSessionConfig::new(
        server.ws_url(),
        name,
        Arc::new(StaticTokenProvider::new(token, vec![slice.clone()])),
    );
    sync_cfg.initial_slices = vec![slice.clone()];
    (dir, client, adapter, server, sync_cfg, slice)
}

fn rename(id: &str, title: &str) -> Vec<RowOp> {
    let mut fields = RowMap::new();
    fields.insert("title".into(), json!(title));
    vec![RowOp::Patch {
        table: "tasks".into(),
        id: id.into(),
        fields,
    }]
}

async fn title_of(client: &WarpSyncClient, id: &str) -> serde_json::Value {
    client
        .query_raw("SELECT title FROM tasks WHERE id = ?1", &[json!(id)])
        .await
        .unwrap()
        .rows[0][0]
        .clone()
}

#[tokio::test]
async fn offline_mutation_is_sent_only_after_the_slice_catches_up() {
    const BACKLOG: usize = 300;
    let (_dir, client, adapter, server, sync_cfg, slice) = send_queue_fixture("send-offline").await;

    client.connect_sync(sync_cfg.clone()).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    client.disconnect_sync().await.unwrap();

    // Offline, the user renames the task. Meanwhile someone else renames it on the server,
    // followed by a long run of other changes.
    client
        .mutate(
            RequestId::new("rename-1"),
            slice.clone(),
            rename("seed", "Mine"),
            Some(json!({"op": "rename", "to": "Mine"})),
        )
        .await
        .unwrap();
    assert_eq!(title_of(&client, "seed").await, json!("Mine"));
    adapter
        .write()
        .commit_immediate(slice.clone(), None, rename("seed", "Theirs"));
    for i in 0..BACKLOG {
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: format!("b{i}"),
                row: task_row(&format!("b{i}"), "Backlog", false),
            }],
        );
    }

    // Nothing is handed out while offline.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), client.next_mutation())
            .await
            .is_err()
    );

    client.connect_sync(sync_cfg).await.unwrap();
    let out = tokio::time::timeout(Duration::from_secs(10), client.next_mutation())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // By the time the mutation comes out, every missed change is already local.
    let count = client
        .query_raw("SELECT COUNT(*) FROM tasks", &[])
        .await
        .unwrap()
        .rows[0][0]
        .as_i64()
        .unwrap();
    assert_eq!(count, 1 + BACKLOG as i64);

    assert_eq!(out.mutation.request_id, RequestId::new("rename-1"));
    assert_eq!(out.mutation.payload, Some(json!({"op": "rename", "to": "Mine"})));
    let title = |value: &str| {
        let mut fields = RowMap::new();
        fields.insert("title".into(), json!(value));
        Some(vec![Some(fields)])
    };
    // The sender can see the conflict: the user edited "Seed", the server now says "Theirs".
    assert_eq!(out.mutation.before, title("Seed"));
    assert_eq!(out.current, title("Theirs"));
    // The user's own edit is still what they see.
    assert_eq!(title_of(&client, "seed").await, json!("Mine"));

    // The app's server refuses the stale write, and the edit is rolled back.
    client
        .complete_mutation(&out.mutation.request_id, MutationOutcome::Rejected)
        .await
        .unwrap();
    assert_eq!(title_of(&client, "seed").await, json!("Theirs"));
    assert_eq!(client.status().pending_mutations, 0);
    assert!(client.pending_mutations().await.unwrap().is_empty());

    client.shutdown().await.unwrap();
    server.shutdown(&["send-offline"]).await;
}

#[tokio::test]
async fn send_queue_hands_out_one_at_a_time_retries_and_settles() {
    let (_dir, client, adapter, server, sync_cfg, slice) = send_queue_fixture("send-order").await;
    client.connect_sync(sync_cfg).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let first = RequestId::new("first");
    let second = RequestId::new("second");
    client
        .mutate(first.clone(), slice.clone(), rename("seed", "One"), Some(json!(1)))
        .await
        .unwrap();
    client
        .mutate(second.clone(), slice.clone(), rename("seed", "Two"), Some(json!(2)))
        .await
        .unwrap();

    let next = |client: WarpSyncClient| async move {
        tokio::time::timeout(Duration::from_secs(5), client.next_mutation())
            .await
            .expect("timed out waiting for the next mutation")
            .unwrap()
    };
    let held_back = |client: WarpSyncClient| async move {
        tokio::time::timeout(Duration::from_millis(150), client.next_mutation())
            .await
            .is_err()
    };

    let out = next(client.clone()).await.unwrap();
    assert_eq!(out.mutation.request_id, first);
    // The second waits until the first is completed.
    assert!(held_back(client.clone()).await);

    // The send fails. The same mutation comes out again, after a pause.
    let started = Instant::now();
    client
        .complete_mutation(&first, MutationOutcome::Retry)
        .await
        .unwrap();
    let out = next(client.clone()).await.unwrap();
    assert_eq!(out.mutation.request_id, first);
    assert!(started.elapsed() >= Duration::from_millis(450));

    // The server takes it. The edit stays visible and pending, but is not sent again.
    client
        .complete_mutation(&first, MutationOutcome::Accepted)
        .await
        .unwrap();
    let pending = client.pending_mutations().await.unwrap();
    assert_eq!(
        pending.iter().map(|m| m.acked).collect::<Vec<_>>(),
        [true, false]
    );
    assert_eq!(client.status().pending_mutations, 2);

    let out = next(client.clone()).await.unwrap();
    assert_eq!(out.mutation.request_id, second);
    // It edits the row the first one edited, so the server's copy is not known yet.
    assert_eq!(out.current, None);

    // Both writes sync back. The second settles before the app reports on it, which is fine.
    adapter
        .write()
        .commit_immediate(slice.clone(), Some(first.clone()), rename("seed", "One"));
    adapter
        .write()
        .commit_immediate(slice.clone(), Some(second.clone()), rename("seed", "Two"));
    let status_client = client.clone();
    wait_until(Duration::from_secs(5), move || {
        status_client.status().pending_mutations == 0
    })
    .await;
    client
        .complete_mutation(&second, MutationOutcome::Accepted)
        .await
        .unwrap();
    assert_eq!(title_of(&client, "seed").await, json!("Two"));

    // The queue is empty. A waiting sender is released by `stop_sending`.
    let waiter = tokio::spawn({
        let client = client.clone();
        async move { client.next_mutation().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished());
    client.stop_sending();
    assert!(waiter.await.unwrap().unwrap().is_none());

    // A waiting sender also ends when the client shuts down.
    let waiter = tokio::spawn({
        let client = client.clone();
        async move { client.next_mutation().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.shutdown().await.unwrap();
    assert!(matches!(waiter.await.unwrap(), Err(ClientError::Closed)));
    server.shutdown(&["send-order"]).await;
}

#[tokio::test]
async fn wait_for_requests_observes_snapshot_and_live_deltas() {
    let dir = TempDir::new().unwrap();
    let slice = SliceId::new("workspace:req-obs");
    let adapter = SyncSourceAdapter::in_memory();
    let snap_req = RequestId::new("req-from-snapshot");
    let live_req = RequestId::new("req-from-live-delta");

    // Commit one request before the client connects so it arrives via SnapshotEnd.settled_request_ids.
    adapter.write().commit_immediate(
        slice.clone(),
        Some(snap_req.clone()),
        vec![RowOp::Upsert {
            table: "tasks".to_string(),
            id: "t1".to_string(),
            row: task_row("t1", "From snapshot", false),
        }],
    );

    let auth = Hs256JwtAuth::new(JWT_SECRET);
    let server = TestServer::start(
        "127.0.0.1:0".parse().unwrap(),
        adapter.clone(),
        auth.clone(),
    )
    .await;
    let token = auth
        .sign_for_duration("user-req-obs", std::slice::from_ref(&slice), Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![slice.clone()]));

    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(dir.path().join("req_obs.sqlite")),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 2,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    // Empty request list returns immediately.
    client
        .wait_for_requests(&[], Duration::from_millis(50))
        .await
        .unwrap();
    assert!(!client.is_request_settled(&snap_req.0));

    let mut sync_cfg = SyncSessionConfig::new(server.ws_url(), "req-obs-client", token_provider);
    sync_cfg.initial_slices = vec![slice.clone()];
    client.connect_sync(sync_cfg).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Snapshot settled request is already recorded and returns immediately.
    assert!(client.is_request_settled(&snap_req.0));
    client
        .wait_for_requests(std::slice::from_ref(&snap_req.0), Duration::from_millis(100))
        .await
        .unwrap();

    // Unknown request times out cleanly.
    assert!(matches!(
        client
            .wait_for_requests(&["req-never".to_string()], Duration::from_millis(60))
            .await,
        Err(ClientError::Timeout)
    ));

    // Wait for a live delta request ID that arrives asynchronously (without using mutate_optimistic).
    let waiter = tokio::spawn({
        let client = client.clone();
        let req_id = live_req.0.clone();
        async move {
            client
                .wait_for_requests(&[req_id], Duration::from_secs(5))
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    adapter.write().commit_immediate(
        slice.clone(),
        Some(live_req.clone()),
        vec![RowOp::Upsert {
            table: "tasks".to_string(),
            id: "t2".to_string(),
            row: task_row("t2", "From live delta", false),
        }],
    );
    waiter.await.unwrap().unwrap();
    assert!(client.is_request_settled(&live_req.0));
    assert_eq!(title_of(&client, "t2").await, json!("From live delta"));

    // Waiting request returns Closed on shutdown.
    let closed_waiter = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .wait_for_requests(&["req-after-close".to_string()], Duration::from_secs(5))
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    client.shutdown().await.unwrap();
    assert!(matches!(closed_waiter.await.unwrap(), Err(ClientError::Closed)));
    server.shutdown(&["req-obs-client"]).await;
}

#[tokio::test]
async fn identity_mode_warm_reconnect_preserves_unsubscribed_higher_slices_and_skips_resnapshot() {
    struct AllowAll;
    impl warpsync_server::SliceAuthorizer for AllowAll {
        fn authorize<'a>(
            &'a self,
            _subject: &'a str,
            _slice: &'a SliceId,
        ) -> BoxFuture<'a, Result<bool, warpsync_server::AuthError>> {
            Box::pin(async { Ok(true) })
        }
    }

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("identity_warm.sqlite");
    let s_p0 = SliceId::new("workspace:p0");
    let s_p1 = SliceId::new("workspace:p1");

    let adapter = SyncSourceAdapter::in_memory();
    adapter.write().commit_immediate(
        s_p0.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t-p0".into(),
            row: task_row("t-p0", "Pinned P0 task", false),
        }],
    );
    adapter.write().commit_immediate(
        s_p1.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t-p1".into(),
            row: task_row("t-p1", "Higher P1 task", false),
        }],
    );

    let hub = Arc::new(AsyncSyncHub::new(
        Arc::new(adapter.clone()),
        HubConfig {
            fallback_poll_interval: Duration::from_millis(50),
            ..HubConfig::default()
        },
    ));
    let (tailer_shutdown, tailer_rx) = watch::channel(false);
    let tailer_handle = Arc::clone(&hub).spawn_tailer(tailer_rx);

    let auth = Arc::new(Hs256JwtAuth::new(JWT_SECRET));
    let router = warpsync_server::ServerBuilder::new(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig::default(),
    )
    .with_slice_authorizer(Some(Arc::new(AllowAll)))
    .build();

    let listener = bind_with_retry("127.0.0.1:0".parse().unwrap()).await;
    let addr = listener.local_addr().unwrap();
    let (server_shutdown, mut server_rx) = watch::channel(false);
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = server_rx.wait_for(|&stop| stop).await;
            })
            .await
            .unwrap();
    });

    let ws_url = format!("ws://{addr}/sync/ws");
    let token = auth
        .sign_identity("user-identity", Duration::from_secs(300))
        .unwrap();
    let token_provider = Arc::new(StaticTokenProvider::new(token, vec![]));

    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: Some(db_path),
        schema: tasks_schema(),
        slice_tables: std::collections::HashMap::new(),
        read_pool_size: 2,
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    // Session 1: connect with pinned P0, then subscribe P1 dynamically.
    let mut cfg1 = SyncSessionConfig::new(ws_url.clone(), "identity-warm-client", token_provider.clone());
    cfg1.initial_slices = vec![s_p0.clone()];
    client.connect_sync(cfg1).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    let p1_handle = client
        .subscribe_slice(s_p1.clone(), SliceOptions::default())
        .await
        .unwrap();
    client
        .wait_for_slice(&s_p1, Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(title_of(&client, "t-p0").await, json!("Pinned P0 task"));
    assert_eq!(title_of(&client, "t-p1").await, json!("Higher P1 task"));
    assert_eq!(hub.metrics().snapshots_served_total, 2);

    // Drop the dynamic handle and disconnect (simulating app restart where P1 will be
    // re-subscribed by a slice controller shortly after `connect_sync`).
    drop(p1_handle);
    client.disconnect_sync().await.unwrap();

    // Session 2a: reconnect with NO initial_slices at all -> cached local rows must survive!
    let cfg_empty = SyncSessionConfig::new(ws_url.clone(), "identity-warm-client", token_provider.clone());
    client.connect_sync(cfg_empty).await.unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();
    assert_eq!(title_of(&client, "t-p0").await, json!("Pinned P0 task"));
    assert_eq!(title_of(&client, "t-p1").await, json!("Higher P1 task"));
    client.disconnect_sync().await.unwrap();

    // Session 2b: reconnect with ONLY `s_p0` in `initial_slices` -> incremental Ready([s_p0])
    // must NOT wipe `s_p1`'s rows or cursor!
    let mut cfg2 = SyncSessionConfig::new(ws_url, "identity-warm-client", token_provider);
    cfg2.initial_slices = vec![s_p0.clone()];
    client.connect_sync(cfg2).await.unwrap();
    client
        .wait_for_slice(&s_p0, Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(title_of(&client, "t-p0").await, json!("Pinned P0 task"));
    assert_eq!(title_of(&client, "t-p1").await, json!("Higher P1 task"));
    assert!(client.cursor(&s_p1).await.unwrap().is_some());

    // Now dynamically subscribe `s_p1`: it must catch up from its preserved cursor with ZERO
    // extra snapshots served!
    let _p1_handle_2 = client
        .subscribe_slice(s_p1.clone(), SliceOptions::default())
        .await
        .unwrap();
    client
        .wait_for_slice(&s_p1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(hub.metrics().snapshots_served_total, 2);

    // Explicit SliceRevoked in identity mode still drops only the revoked slice's rows/cursor.
    assert_eq!(hub.revoke_slice_all(&s_p1), 1);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if client.cursor(&s_p1).await.unwrap().is_none() {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting for SliceRevoked to clear s_p1");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(title_of(&client, "t-p0").await, json!("Pinned P0 task"));
    let remaining = client
        .query_rows("SELECT id FROM tasks ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["id"], json!("t-p0"));

    client.shutdown().await.unwrap();
    hub.disconnect_client("identity-warm-client");
    let _ = server_shutdown.send(true);
    let _ = tailer_shutdown.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), server_handle).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), tailer_handle).await;
}

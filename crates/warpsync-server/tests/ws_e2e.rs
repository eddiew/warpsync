use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    AsyncChangeSource, BoxFuture, ClientFrame, CommittedTx, Cursor, RequestId, RowMap, RowOp,
    ServerFrame, SliceId, SliceSnapshot, SliceSubscription, SourceError, PROTOCOL_VERSION,
};
use warpsync_server::{
    build_router, build_router_with_authorizer, AsyncSyncHub, AuthError, CachedSliceAuthorizer,
    Hs256JwtAuth, HubConfig, ServerConfig, SliceAuthorizer, SyncSourceAdapter,
};

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct TestServer {
    addr: SocketAddr,
    adapter: SyncSourceAdapter<InMemoryOutbox>,
    hub: Arc<AsyncSyncHub>,
    auth: Arc<Hs256JwtAuth>,
    internal_secret: String,
    shutdown_tx: watch::Sender<bool>,
    tailer_handle: JoinHandle<()>,
    server_handle: JoinHandle<()>,
}

impl TestServer {
    async fn start(hub_config: HubConfig) -> Self {
        let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
        Self::start_with_source(adapter.clone(), Arc::new(adapter), hub_config).await
    }

    async fn start_with_source(
        adapter: SyncSourceAdapter<InMemoryOutbox>,
        source: Arc<dyn AsyncChangeSource>,
        hub_config: HubConfig,
    ) -> Self {
        let hub = Arc::new(AsyncSyncHub::new(source, hub_config));
        let auth = Arc::new(Hs256JwtAuth::new("test-jwt-secret"));
        let internal_secret = "internal-test-secret".to_string();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tailer_handle = Arc::clone(&hub).spawn_tailer(shutdown_rx);

        let router = build_router(
            Arc::clone(&hub),
            auth.clone(),
            ServerConfig {
                internal_secret: Some(internal_secret.clone()),
            },
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            addr,
            adapter,
            hub,
            auth,
            internal_secret,
            shutdown_tx,
            tailer_handle,
            server_handle,
        }
    }

    fn ws_url(&self) -> String {
        format!("ws://{}/sync/ws", self.addr)
    }

    fn http_url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }

    async fn connect_ws(&self) -> WsStream {
        let (ws, _) = tokio_tungstenite::connect_async(self.ws_url())
            .await
            .expect("connect websocket");
        ws
    }

    async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.tailer_handle.await;
        self.server_handle.abort();
    }
}

fn make_row(id: &str, title: &str) -> RowMap {
    let mut row = RowMap::new();
    row.insert("id".into(), json!(id));
    row.insert("title".into(), json!(title));
    row
}

async fn send_frame(ws: &mut WsStream, frame: &ClientFrame) {
    let text = serde_json::to_string(frame).unwrap();
    ws.send(WsMessage::Text(text.into())).await.unwrap();
}

async fn recv_frame(ws: &mut WsStream) -> ServerFrame {
    let msg = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Text(text))) => {
                    return serde_json::from_str::<ServerFrame>(text.as_str()).unwrap();
                }
                Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => continue,
                other => panic!("unexpected websocket message while waiting for frame: {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for ServerFrame");
    msg
}

async fn expect_closed(ws: &mut WsStream) {
    tokio::time::timeout(Duration::from_secs(5), async {
        match ws.next().await {
            Some(Ok(WsMessage::Close(_))) | None => {}
            Some(Err(_)) => {}
            other => panic!("expected close, got {other:?}"),
        }
    })
    .await
    .expect("timed out waiting for websocket close");
}

#[tokio::test]
async fn jwt_auth_protocol_checks_and_forbidden_slice() {
    let server = TestServer::start(HubConfig::default()).await;
    let http = reqwest::Client::new();

    // 1. Healthz check.
    let health = http
        .get(server.http_url("/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    let body: serde_json::Value = health.json().await.unwrap();
    assert_eq!(body, json!({"status": "ok"}));

    // 2. Internal endpoints require bearer secret.
    let unauth_wakeup = http
        .post(server.http_url("/internal/wakeup"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_wakeup.status(), 401);

    let ws1 = SliceId::new("workspace:ws1");
    let ws2 = SliceId::new("workspace:ws2");

    // 3. Invalid JWT signature -> Error + close.
    {
        let mut ws = server.connect_ws().await;
        let bad_auth = Hs256JwtAuth::new("wrong-secret");
        let bad_token = bad_auth
            .sign_for_duration("u1", std::slice::from_ref(&ws1), Duration::from_secs(60))
            .unwrap();
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: bad_token,
                client_id: "c-bad".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        match recv_frame(&mut ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "unauthorized"),
            other => panic!("expected unauthorized error, got {other:?}"),
        }
        expect_closed(&mut ws).await;
    }

    // 4. Expired JWT -> Error + close.
    {
        let mut ws = server.connect_ws().await;
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let expired_token = server
            .auth
            .sign("u1", std::slice::from_ref(&ws1), now_secs.saturating_sub(10))
            .unwrap();
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: expired_token,
                client_id: "c-expired".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        match recv_frame(&mut ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "token_expired"),
            other => panic!("expected token_expired error, got {other:?}"),
        }
        expect_closed(&mut ws).await;
    }

    // 5. Unsupported protocol version -> Error + close.
    {
        let mut ws = server.connect_ws().await;
        let token = server
            .auth
            .sign_for_duration("u1", std::slice::from_ref(&ws1), Duration::from_secs(60))
            .unwrap();
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token,
                client_id: "c-ver".into(),
                protocol_version: PROTOCOL_VERSION + 99,
            },
        )
        .await;
        match recv_frame(&mut ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "unsupported_protocol"),
            other => panic!("expected unsupported_protocol error, got {other:?}"),
        }
        expect_closed(&mut ws).await;
    }

    // 6. Valid JWT -> Ready, and subscribing to ungranted slice returns forbidden_slice.
    {
        let mut ws = server.connect_ws().await;
        let token = server
            .auth
            .sign_for_duration("u1", std::slice::from_ref(&ws1), Duration::from_secs(60))
            .unwrap();
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token,
                client_id: "c-ok".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        match recv_frame(&mut ws).await {
            ServerFrame::Ready {
                slices_granted,
                expires_at_ms,
            } => {
                assert_eq!(slices_granted, vec![ws1.clone()]);
                assert!(expires_at_ms > 0);
            }
            other => panic!("expected Ready, got {other:?}"),
        }

        // Subscribe to ungranted ws2 -> forbidden_slice error.
        send_frame(
            &mut ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(ws2.clone(), None)],
            },
        )
        .await;
        match recv_frame(&mut ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "forbidden_slice"),
            other => panic!("expected forbidden_slice error, got {other:?}"),
        }

        let _ = ws.close(None).await;
    }

    // Wait briefly for socket teardown and verify hub cleaned up client count.
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.hub.connected_client_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("client count should drop to 0 after close");

    server.shutdown().await;
}

#[tokio::test]
async fn cold_snapshot_chunking_and_fast_wakeup_live_delivery() {
    let server = TestServer::start(HubConfig {
        snapshot_chunk_size: 2,
        // Deliberately long fallback poll so wakeup MUST be what triggers live delivery.
        fallback_poll_interval: Duration::from_secs(30),
        ..HubConfig::default()
    })
    .await;

    let slice = SliceId::new("workspace:ws1");

    // Seed 5 rows across one transaction with a request_id.
    let ops: Vec<RowOp> = (1..=5)
        .map(|i| RowOp::Upsert {
            table: "tasks".into(),
            id: format!("t{i}"),
            row: make_row(&format!("t{i}"), &format!("Task {i}")),
        })
        .collect();
    let seed_cursor =
        server
            .adapter
            .write()
            .commit_immediate(slice.clone(), Some(RequestId::new("req-seed")), ops);

    let mut ws = server.connect_ws().await;
    let token = server
        .auth
        .sign_for_duration("u1", std::slice::from_ref(&slice), Duration::from_secs(60))
        .unwrap();
    send_frame(
        &mut ws,
        &ClientFrame::Hello {
            token,
            client_id: "c-snap".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

    // Cold subscribe (cursor: None) -> expect SnapshotBegin + 3 chunks (2, 2, 1) + SnapshotEnd.
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(slice.clone(), None)],
        },
    )
    .await;

    match recv_frame(&mut ws).await {
        ServerFrame::SnapshotBegin {
            slice: s,
            cursor: c,
            resumed: false,
        } => {
            assert_eq!(s, slice);
            assert_eq!(c, seed_cursor);
        }
        other => panic!("expected SnapshotBegin, got {other:?}"),
    }

    let mut chunk_sizes = Vec::new();
    let mut total_rows = 0;
    loop {
        match recv_frame(&mut ws).await {
            ServerFrame::SnapshotChunk {
                slice: s,
                table,
                rows,
            } => {
                assert_eq!(s, slice);
                assert_eq!(table, "tasks");
                chunk_sizes.push(rows.len());
                total_rows += rows.len();
            }
            ServerFrame::SnapshotEnd {
                slice: s,
                cursor,
                settled_request_ids,
            } => {
                assert_eq!(s, slice);
                assert_eq!(cursor, seed_cursor);
                assert_eq!(settled_request_ids, vec![RequestId::new("req-seed")]);
                break;
            }
            other => panic!("unexpected frame during snapshot: {other:?}"),
        }
    }
    assert_eq!(chunk_sizes, vec![2, 2, 1]);
    assert_eq!(total_rows, 5);
    assert_eq!(
        recv_frame(&mut ws).await,
        ServerFrame::CaughtUp {
            slice: slice.clone(),
            cursor: seed_cursor,
        }
    );

    // Perform a live commit and nudge via POST /internal/wakeup; assert < 200ms delivery.
    let live_cursor = server.adapter.write().commit_immediate(
        slice.clone(),
        Some(RequestId::new("req-live")),
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t6".into(),
            row: make_row("t6", "Live Task"),
        }],
    );

    let start = Instant::now();
    let http = reqwest::Client::new();
    let resp = http
        .post(server.http_url("/internal/wakeup"))
        .bearer_auth(&server.internal_secret)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.json::<serde_json::Value>().await.unwrap(), json!({"ok": true}));

    match recv_frame(&mut ws).await {
        ServerFrame::Tx(tx) => {
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_millis(200),
                "expected wakeup delivery < 200ms, took {elapsed:?}"
            );
            assert_eq!(tx.slice, slice);
            assert_eq!(tx.cursor, live_cursor);
            assert_eq!(tx.request_id, Some(RequestId::new("req-live")));
        }
        other => panic!("expected live Tx, got {other:?}"),
    }

    let _ = ws.close(None).await;
    server.shutdown().await;
}

#[tokio::test]
async fn reconnect_catchup_via_ring_db_fallback_and_expired_cursor_resync() {
    let server = TestServer::start(HubConfig {
        ring_capacity: 2,
        snapshot_chunk_size: 10,
        fallback_poll_interval: Duration::from_secs(30),
        ..HubConfig::default()
    })
    .await;

    let slice = SliceId::new("workspace:ws1");
    let token = server
        .auth
        .sign_for_duration("u1", std::slice::from_ref(&slice), Duration::from_secs(60))
        .unwrap();

    // Commit c1 and c2, pump into ring buffer (ring holds [c1, c2]).
    let c1 = server.adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: make_row("t1", "v1"),
        }],
    );
    let c2 = server.adapter.write().commit_immediate(
        slice.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t2".into(),
            row: make_row("t2", "v2"),
        }],
    );
    server.hub.pump_once().await.unwrap();

    // 1. Reconnect with saved cursor c1 -> served straight from ring buffer ([c2]).
    {
        let mut ws = server.connect_ws().await;
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: token.clone(),
                client_id: "c-reconn".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

        send_frame(
            &mut ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(slice.clone(), Some(c1))],
            },
        )
        .await;

        match recv_frame(&mut ws).await {
            ServerFrame::Tx(tx) => assert_eq!(tx.cursor, c2),
            other => panic!("expected ring catch-up Tx({c2}), got {other:?}"),
        }
        let _ = ws.close(None).await;
    }

    // Commit 4 more transactions so ring buffer (capacity 2) evicts c2, c3, c4 and only keeps [c5, c6].
    let mut later_cursors = Vec::new();
    for i in 3..=6 {
        let c = server.adapter.write().commit_immediate(
            slice.clone(),
            Some(RequestId::new(format!("req-{i}"))),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: format!("t{i}"),
                row: make_row(&format!("t{i}"), &format!("v{i}")),
            }],
        );
        later_cursors.push(c);
    }
    server.hub.pump_once().await.unwrap();

    // 2. Reconnect with saved cursor c2 (older than ring front) -> DB fallback delivers c3..=c6.
    {
        let mut ws = server.connect_ws().await;
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: token.clone(),
                client_id: "c-reconn".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

        send_frame(
            &mut ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(slice.clone(), Some(c2))],
            },
        )
        .await;

        for expected_c in &later_cursors {
            match recv_frame(&mut ws).await {
                ServerFrame::Tx(tx) => assert_eq!(tx.cursor, *expected_c),
                other => panic!("expected DB fallback Tx({expected_c}), got {other:?}"),
            }
        }
        let _ = ws.close(None).await;
    }

    // 3. Prune outbox before c5, then reconnect with stale cursor c2 -> ResyncRequired + snapshot.
    let c5 = later_cursors[2];
    let c6 = later_cursors[3];
    server.adapter.write().prune_before(c5);

    {
        let mut ws = server.connect_ws().await;
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: token.clone(),
                client_id: "c-reconn".into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

        send_frame(
            &mut ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(slice.clone(), Some(c2))],
            },
        )
        .await;

        assert_eq!(
            recv_frame(&mut ws).await,
            ServerFrame::ResyncRequired {
                slice: slice.clone()
            }
        );
        match recv_frame(&mut ws).await {
            ServerFrame::SnapshotBegin { slice: s, cursor, resumed: false } => {
                assert_eq!(s, slice);
                assert_eq!(cursor, c6);
            }
            other => panic!("expected SnapshotBegin after ResyncRequired, got {other:?}"),
        }
        let mut snap_rows = 0;
        loop {
            match recv_frame(&mut ws).await {
                ServerFrame::SnapshotChunk { rows, .. } => snap_rows += rows.len(),
                ServerFrame::SnapshotEnd { cursor, .. } => {
                    assert_eq!(cursor, c6);
                    break;
                }
                other => panic!("unexpected frame during resync snapshot: {other:?}"),
            }
        }
        assert_eq!(snap_rows, 6);
        let _ = ws.close(None).await;
    }

    server.shutdown().await;
}

#[tokio::test]
async fn internal_revoke_delivers_slice_revoked_immediately() {
    let server = TestServer::start(HubConfig {
        fallback_poll_interval: Duration::from_secs(30),
        ..HubConfig::default()
    })
    .await;

    let ws1 = SliceId::new("workspace:ws1");
    let ws2 = SliceId::new("workspace:ws2");
    let slices = vec![ws1.clone(), ws2.clone()];

    let token = server
        .auth
        .sign_for_duration("u1", &slices, Duration::from_secs(60))
        .unwrap();

    // Connect two clients and subscribe both to ws1 and ws2.
    let mut c1 = server.connect_ws().await;
    let mut c2 = server.connect_ws().await;

    for (cid, ws) in [("c1", &mut c1), ("c2", &mut c2)] {
        send_frame(
            ws,
            &ClientFrame::Hello {
                token: token.clone(),
                client_id: cid.into(),
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        assert!(matches!(recv_frame(ws).await, ServerFrame::Ready { .. }));
        send_frame(
            ws,
            &ClientFrame::Subscribe {
                slices: vec![
                    SliceSubscription::new(ws1.clone(), Some(0)),
                    SliceSubscription::new(ws2.clone(), Some(0)),
                ],
            },
        )
        .await;
        for slice in [&ws1, &ws2] {
            assert_eq!(
                recv_frame(ws).await,
                ServerFrame::CaughtUp {
                    slice: slice.clone(),
                    cursor: 0,
                }
            );
        }
    }

    // Give subscribe a brief moment to register on server before revoking.
    tokio::time::sleep(Duration::from_millis(30)).await;

    let http = reqwest::Client::new();

    // 1. Revoke ws1 for c1 only.
    let resp = http
        .post(server.http_url("/internal/revoke"))
        .bearer_auth(&server.internal_secret)
        .json(&json!({ "slice": "workspace:ws1", "client_id": "c1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    assert_eq!(
        recv_frame(&mut c1).await,
        ServerFrame::SliceRevoked { slice: ws1.clone() }
    );

    // Write to ws1 + wakeup: c2 receives Tx, c1 does NOT.
    let cur = server.adapter.write().commit_immediate(
        ws1.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: make_row("t1", "secret"),
        }],
    );
    http.post(server.http_url("/internal/wakeup"))
        .bearer_auth(&server.internal_secret)
        .send()
        .await
        .unwrap();

    match recv_frame(&mut c2).await {
        ServerFrame::Tx(tx) => {
            assert_eq!(tx.slice, ws1);
            assert_eq!(tx.cursor, cur);
        }
        other => panic!("expected c2 to receive ws1 Tx, got {other:?}"),
    }

    // 2. Revoke ws2 globally (client_id omitted) -> BOTH c1 and c2 receive SliceRevoked(ws2)
    //    (and c1 never saw the revoked ws1 Tx!).
    let resp_all = http
        .post(server.http_url("/internal/revoke"))
        .bearer_auth(&server.internal_secret)
        .json(&json!({ "slice": "workspace:ws2" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_all.status(), 200);

    assert_eq!(
        recv_frame(&mut c1).await,
        ServerFrame::SliceRevoked { slice: ws2.clone() }
    );
    assert_eq!(
        recv_frame(&mut c2).await,
        ServerFrame::SliceRevoked { slice: ws2.clone() }
    );

    let _ = c1.close(None).await;
    let _ = c2.close(None).await;
    server.shutdown().await;
}

#[tokio::test]
async fn cached_authorizer_concurrent_multi_slice_and_revoke_cache_invalidation() {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::RwLock;

    struct SlowMutableAuthorizer {
        delay: Duration,
        allowed: RwLock<HashSet<SliceId>>,
        fail_slice: SliceId,
        calls: AtomicUsize,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    impl SliceAuthorizer for SlowMutableAuthorizer {
        fn authorize<'a>(
            &'a self,
            _subject: &'a str,
            slice: &'a SliceId,
        ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(self.delay).await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                if slice == &self.fail_slice {
                    return Err(AuthError::AuthorizerFailed("db timeout".into()));
                }
                let ok = self.allowed.read().unwrap().contains(slice);
                Ok(ok)
            })
        }
    }

    let s1 = SliceId::new("workspace:s1");
    let s2 = SliceId::new("workspace:s2");
    let s3 = SliceId::new("workspace:s3");
    let s4 = SliceId::new("workspace:s4");
    let s_denied_cold = SliceId::new("workspace:denied-cold");
    let s_denied_cursor = SliceId::new("workspace:denied-cursor");
    let s_err = SliceId::new("workspace:err");

    let inner = Arc::new(SlowMutableAuthorizer {
        delay: Duration::from_millis(60),
        allowed: RwLock::new(HashSet::from([
            s1.clone(),
            s2.clone(),
            s3.clone(),
            s4.clone(),
        ])),
        fail_slice: s_err.clone(),
        calls: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
    });
    let cached = Arc::new(CachedSliceAuthorizer::new(
        inner.clone(),
        Duration::from_secs(60),
        1000,
    ));

    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(
        Arc::new(adapter.clone()),
        HubConfig {
            fallback_poll_interval: Duration::from_secs(30),
            ..HubConfig::default()
        },
    ));
    let auth = Arc::new(Hs256JwtAuth::new("concurrent-auth-secret"));
    let internal_secret = "internal-cache-secret".to_string();
    let router = build_router_with_authorizer(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(internal_secret.clone()),
        },
        None,
        Some(cached.clone()),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let token = auth
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();

    // 1. Subscribe to 7 ungranted slices in one frame; verify concurrent execution and all outcomes.
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws"))
        .await
        .unwrap();
    send_frame(
        &mut ws,
        &ClientFrame::Hello {
            token: token.clone(),
            client_id: "c-concurrent".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

    let t0 = Instant::now();
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![
                SliceSubscription::new(s1.clone(), None),
                SliceSubscription::new(s2.clone(), None),
                SliceSubscription::new(s3.clone(), None),
                SliceSubscription::new(s4.clone(), None),
                SliceSubscription::new(s_denied_cold.clone(), None),
                SliceSubscription::new(s_denied_cursor.clone(), Some(5)),
                SliceSubscription::new(s_err.clone(), None),
            ],
        },
    )
    .await;

    let mut saw_ready = false;
    let mut saw_revoked_cursor = false;
    let mut saw_auth_error = false;
    let mut saw_forbidden_cold = false;
    let mut snap_ends = 0usize;

    // Expected frames: Ready (with s1..s4), SliceRevoked(s_denied_cursor), Error(auth_error),
    // 4x (SnapshotBegin + SnapshotEnd), and Error(forbidden_slice for s_denied_cold).
    let mut caught_ups = 0;
    while !(saw_ready
        && saw_revoked_cursor
        && saw_auth_error
        && saw_forbidden_cold
        && snap_ends == 4
        && caught_ups == 4)
    {
        match recv_frame(&mut ws).await {
            ServerFrame::Ready { slices_granted, .. } => {
                assert_eq!(slices_granted.len(), 4);
                saw_ready = true;
            }
            ServerFrame::SliceRevoked { slice } if slice == s_denied_cursor => {
                saw_revoked_cursor = true;
            }
            ServerFrame::Error { code, .. } if code == "auth_error" => {
                saw_auth_error = true;
            }
            ServerFrame::Error { code, .. } if code == "forbidden_slice" => {
                saw_forbidden_cold = true;
            }
            ServerFrame::SnapshotBegin { .. } => {}
            ServerFrame::SnapshotEnd { .. } => {
                snap_ends += 1;
            }
            ServerFrame::CaughtUp { .. } => {
                caught_ups += 1;
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    let elapsed = t0.elapsed();

    // 7 checks x 60ms serially would take >= 420ms; concurrent join_all runs all 7 in parallel.
    assert!(
        inner.max_in_flight.load(Ordering::SeqCst) >= 4,
        "expected concurrent auth_sql execution, max_in_flight was {}",
        inner.max_in_flight.load(Ordering::SeqCst)
    );
    assert!(
        elapsed < Duration::from_millis(350),
        "expected concurrent multi-slice auth (<350ms), took {elapsed:?}"
    );
    assert_eq!(inner.calls.load(Ordering::SeqCst), 7);

    // 2. Reconnect a second session for the same subject and subscribe to s1 -> MUST hit cache (0 DB calls!).
    let (mut ws2, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws"))
        .await
        .unwrap();
    send_frame(
        &mut ws2,
        &ClientFrame::Hello {
            token: token.clone(),
            client_id: "c-cached".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut ws2).await, ServerFrame::Ready { .. }));

    send_frame(
        &mut ws2,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(s1.clone(), Some(0))],
        },
    )
    .await;
    match recv_frame(&mut ws2).await {
        ServerFrame::Ready { slices_granted, .. } => assert_eq!(slices_granted, vec![s1.clone()]),
        other => panic!("expected cached Ready for s1, got {other:?}"),
    }
    assert_eq!(
        recv_frame(&mut ws2).await,
        ServerFrame::CaughtUp {
            slice: s1.clone(),
            cursor: 0,
        }
    );
    assert_eq!(
        inner.calls.load(Ordering::SeqCst),
        7,
        "second session subscribing to cached s1 should not call inner authorizer"
    );

    // 3. Revoke s1 in backing store + POST /internal/revoke -> cache is immediately invalidated!
    inner.allowed.write().unwrap().remove(&s1);
    let http = reqwest::Client::new();
    let revoke_resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "slice": "workspace:s1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(revoke_resp.status(), 200);

    assert_eq!(
        recv_frame(&mut ws2).await,
        ServerFrame::SliceRevoked { slice: s1.clone() }
    );

    // Now re-subscribing to s1 with a cursor MUST bypass the busted cache, re-query inner, and get SliceRevoked!
    send_frame(
        &mut ws2,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(s1.clone(), Some(0))],
        },
    )
    .await;
    assert_eq!(
        recv_frame(&mut ws2).await,
        ServerFrame::SliceRevoked { slice: s1.clone() }
    );
    assert_eq!(
        inner.calls.load(Ordering::SeqCst),
        8,
        "revocation must bust auth cache so re-subscribe queries inner authorizer"
    );

    let _ = ws.close(None).await;
    let _ = ws2.close(None).await;
    server_handle.abort();
}

#[tokio::test]
async fn inflight_subscribe_racing_with_internal_revoke_does_not_grant_revoked_slice() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    struct RacingAuthorizer {
        allow: AtomicBool,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        pause_first: AtomicBool,
    }

    impl SliceAuthorizer for RacingAuthorizer {
        fn authorize<'a>(
            &'a self,
            _subject: &'a str,
            _slice: &'a SliceId,
        ) -> warpsync_protocol::BoxFuture<'a, Result<bool, AuthError>> {
            Box::pin(async move {
                let decision = self.allow.load(Ordering::SeqCst);
                if self.pause_first.swap(false, Ordering::SeqCst) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                Ok(decision)
            })
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let inner = Arc::new(RacingAuthorizer {
        allow: AtomicBool::new(true),
        entered: entered.clone(),
        release: release.clone(),
        pause_first: AtomicBool::new(true),
    });
    let cached: Arc<dyn SliceAuthorizer> = Arc::new(CachedSliceAuthorizer::new(
        inner.clone(),
        Duration::from_secs(60),
        100,
    ));

    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(
        Arc::new(adapter),
        HubConfig {
            fallback_poll_interval: Duration::from_secs(30),
            ..HubConfig::default()
        },
    ));
    let auth = Arc::new(Hs256JwtAuth::new("race-secret"));
    let internal_secret = "race-internal".to_string();
    let router = build_router_with_authorizer(
        hub.clone(),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(internal_secret.clone()),
        },
        None,
        Some(cached),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let slice = SliceId::new("workspace:secret");
    let token = auth
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws"))
        .await
        .unwrap();
    send_frame(
        &mut ws,
        &ClientFrame::Hello {
            token,
            client_id: "c-race".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));

    // Client subscribes with a cached cursor while auth is about to be revoked mid-flight.
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(slice.clone(), Some(5))],
        },
    )
    .await;

    // Wait until the server's authorizer has already observed `allow = true` and paused.
    entered.notified().await;

    // Now revoke in the backing store and call POST /internal/revoke while Subscribe is in flight.
    inner.allow.store(false, Ordering::SeqCst);
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "slice": "workspace:secret" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // Unblock the paused authorize call: the server MUST detect the revocation epoch change,
    // re-authorize against the backing store, and emit SliceRevoked (NEVER Ready/Snapshot).
    release.notify_one();

    match recv_frame(&mut ws).await {
        ServerFrame::SliceRevoked { slice: s } => assert_eq!(s, slice),
        other => panic!(
            "in-flight Subscribe racing with /internal/revoke must return SliceRevoked, got {other:?}"
        ),
    }
    assert!(
        !hub.is_slice_granted("c-race", &slice),
        "revoked slice must not be granted on the hub after in-flight race"
    );

    let _ = ws.close(None).await;
    server_handle.abort();
}

/// A source whose snapshots take as long as the test wants.
struct SlowSnapshotSource {
    inner: SyncSourceAdapter<InMemoryOutbox>,
    release: Arc<tokio::sync::Notify>,
}

impl AsyncChangeSource for SlowSnapshotSource {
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
        Box::pin(async move {
            self.release.notified().await;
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
async fn pings_are_answered_while_a_subscribe_is_still_running() {
    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let source = SlowSnapshotSource {
        inner: adapter.clone(),
        release: Arc::clone(&release),
    };
    let server =
        TestServer::start_with_source(adapter, Arc::new(source), HubConfig::default()).await;
    let slice = SliceId::new("workspace:slow");
    let token = server
        .auth
        .sign_for_duration("u1", std::slice::from_ref(&slice), Duration::from_secs(60))
        .unwrap();

    let mut ws = server.connect_ws().await;
    send_frame(
        &mut ws,
        &ClientFrame::Hello {
            token,
            client_id: "c-slow".into(),
            protocol_version: PROTOCOL_VERSION,
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(slice.clone(), None)],
        },
    )
    .await;

    ws.send(WsMessage::Ping(b"still there?".to_vec().into()))
        .await
        .unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(2), ws.next())
        .await
        .expect("the ping must be answered before the snapshot is ready");
    assert!(matches!(reply, Some(Ok(WsMessage::Pong(_)))), "{reply:?}");

    release.notify_one();
    assert!(matches!(recv_frame(&mut ws).await, ServerFrame::SnapshotBegin { .. }));
    server.shutdown().await;
}

#[tokio::test]
async fn revoke_request_validation_rejects_empty_missing_and_conflicting_fields() {
    let server = TestServer::start(HubConfig::default()).await;
    let http = reqwest::Client::new();

    let invalid_payloads = [
        json!({}),
        json!({ "slice": "" }),
        json!({ "slice": "   " }),
        json!({ "subject": "" }),
        json!({ "subject": "   " }),
        json!({ "client_id": "" }),
        json!({ "client_id": "   " }),
        json!({ "slice": "workspace:w1", "client_id": "" }),
        json!({ "slice": "workspace:w1", "subject": "" }),
        json!({ "slice": "workspace:w1", "client_id": "c1", "subject": "u1" }),
        json!({ "client_id": "c1", "subject": "u1" }),
    ];

    for payload in invalid_payloads {
        let resp = http
            .post(server.http_url("/internal/revoke"))
            .bearer_auth(&server.internal_secret)
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            400,
            "expected 400 Bad Request for invalid revoke payload {payload}"
        );
    }

    server.shutdown().await;
}

#[tokio::test]
async fn revoke_slice_for_subject_and_revoke_subject_e2e() {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::RwLock;

    struct CountingPairAuthorizer {
        allowed: RwLock<HashSet<(String, SliceId)>>,
        calls: AtomicUsize,
    }

    impl SliceAuthorizer for CountingPairAuthorizer {
        fn authorize<'a>(
            &'a self,
            subject: &'a str,
            slice: &'a SliceId,
        ) -> BoxFuture<'a, Result<bool, AuthError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let ok = self
                .allowed
                .read()
                .unwrap()
                .contains(&(subject.to_string(), slice.clone()));
            Box::pin(async move { Ok(ok) })
        }
    }

    let shared = SliceId::new("workspace:shared");
    let other = SliceId::new("workspace:other");

    let inner = Arc::new(CountingPairAuthorizer {
        allowed: RwLock::new(HashSet::from([
            ("alice".into(), shared.clone()),
            ("alice".into(), other.clone()),
            ("bob".into(), shared.clone()),
        ])),
        calls: AtomicUsize::new(0),
    });
    let cached = Arc::new(CachedSliceAuthorizer::new(
        inner.clone(),
        Duration::from_secs(60),
        1000,
    ));

    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(
        Arc::new(adapter.clone()),
        HubConfig {
            fallback_poll_interval: Duration::from_secs(30),
            ..HubConfig::default()
        },
    ));
    let auth = Arc::new(Hs256JwtAuth::new("subject-revoke-secret"));
    let internal_secret = "subject-revoke-internal".to_string();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let tailer_handle = Arc::clone(&hub).spawn_tailer(shutdown_rx);

    let router = build_router_with_authorizer(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(internal_secret.clone()),
        },
        None,
        Some(cached),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let alice_tok = auth
        .sign_identity("alice", Duration::from_secs(300))
        .unwrap();
    let bob_tok = auth
        .sign_identity("bob", Duration::from_secs(300))
        .unwrap();

    let connect_auth = |tok: String, cid: String| async move {
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws"))
            .await
            .unwrap();
        send_frame(
            &mut ws,
            &ClientFrame::Hello {
                token: tok,
                client_id: cid,
                protocol_version: PROTOCOL_VERSION,
            },
        )
        .await;
        assert!(matches!(recv_frame(&mut ws).await, ServerFrame::Ready { .. }));
        ws
    };

    // Connect two concurrent sessions for alice and one for bob.
    let mut alice1 = connect_auth(alice_tok.clone(), "alice-desktop".into()).await;
    let mut alice2 = connect_auth(alice_tok.clone(), "alice-mobile".into()).await;
    let mut bob1 = connect_auth(bob_tok.clone(), "bob-desktop".into()).await;

    // Subscribe alice1 to shared + other, alice2 to shared, bob1 to shared.
    send_frame(
        &mut alice1,
        &ClientFrame::Subscribe {
            slices: vec![
                SliceSubscription::new(shared.clone(), Some(0)),
                SliceSubscription::new(other.clone(), Some(0)),
            ],
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut alice1).await, ServerFrame::Ready { .. }));
    for _ in 0..2 {
        assert!(matches!(
            recv_frame(&mut alice1).await,
            ServerFrame::CaughtUp { .. }
        ));
    }

    for ws in [&mut alice2, &mut bob1] {
        send_frame(
            ws,
            &ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(shared.clone(), Some(0))],
            },
        )
        .await;
        assert!(matches!(recv_frame(ws).await, ServerFrame::Ready { .. }));
        assert!(matches!(recv_frame(ws).await, ServerFrame::CaughtUp { .. }));
    }
    // 3 unique (subject, slice) pairs queried: (alice, shared), (alice, other), (bob, shared).
    assert_eq!(inner.calls.load(Ordering::SeqCst), 3);

    let http = reqwest::Client::new();

    // 1. Revoke ONLY (workspace:shared, alice) -> both alice sessions lose shared,
    //    bob keeps receiving live updates, bob's cache entry stays warm, and alice's other slice stays warm.
    inner
        .allowed
        .write()
        .unwrap()
        .remove(&("alice".into(), shared.clone()));
    let resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "slice": "workspace:shared", "subject": "alice" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    assert_eq!(
        recv_frame(&mut alice1).await,
        ServerFrame::SliceRevoked {
            slice: shared.clone()
        }
    );
    assert_eq!(
        recv_frame(&mut alice2).await,
        ServerFrame::SliceRevoked {
            slice: shared.clone()
        }
    );

    // Commit on shared -> bob receives Tx, neither alice session does.
    let c1 = adapter.write().commit_immediate(
        shared.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row: make_row("t1", "bob-only"),
        }],
    );
    http.post(format!("http://{addr}/internal/wakeup"))
        .bearer_auth(&internal_secret)
        .send()
        .await
        .unwrap();
    match recv_frame(&mut bob1).await {
        ServerFrame::Tx(tx) => assert_eq!(tx.cursor, c1),
        other => panic!("expected bob1 to receive shared Tx, got {other:?}"),
    }

    // Bob's second device hits the warm (shared, bob) cache (0 extra DB calls!).
    let mut bob2 = connect_auth(bob_tok.clone(), "bob-mobile".into()).await;
    send_frame(
        &mut bob2,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(shared.clone(), Some(c1))],
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut bob2).await, ServerFrame::Ready { .. }));
    assert!(matches!(recv_frame(&mut bob2).await, ServerFrame::CaughtUp { .. }));
    assert_eq!(
        inner.calls.load(Ordering::SeqCst),
        3,
        "teammate cache entry for (shared, bob) must stay warm"
    );

    // Alice's second device subscribing to `other` hits the warm (other, alice) cache (0 extra DB calls!).
    send_frame(
        &mut alice2,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(other.clone(), Some(0))],
        },
    )
    .await;
    assert!(matches!(recv_frame(&mut alice2).await, ServerFrame::Ready { .. }));
    assert!(matches!(recv_frame(&mut alice2).await, ServerFrame::CaughtUp { .. }));
    assert_eq!(
        inner.calls.load(Ordering::SeqCst),
        3,
        "unrelated slice cache entry for (other, alice) must stay warm"
    );

    // Alice attempting to re-subscribe to `shared` bypasses busted cache, queries inner, and is denied.
    send_frame(
        &mut alice1,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(shared.clone(), Some(0))],
        },
    )
    .await;
    assert_eq!(
        recv_frame(&mut alice1).await,
        ServerFrame::SliceRevoked {
            slice: shared.clone()
        }
    );
    assert_eq!(inner.calls.load(Ordering::SeqCst), 4);

    // 2. Full subject revocation `{ "subject": "alice" }`:
    //    disconnects BOTH alice1 and alice2 with SliceRevoked(other) + session_revoked Error + close,
    //    busts alice's remaining auth cache, and leaves bob1 + bob2 connected.
    inner
        .allowed
        .write()
        .unwrap()
        .remove(&("alice".into(), other.clone()));
    let resp_sub = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "subject": "alice" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_sub.status(), 200);

    for ws in [&mut alice1, &mut alice2] {
        assert_eq!(
            recv_frame(ws).await,
            ServerFrame::SliceRevoked {
                slice: other.clone()
            }
        );
        match recv_frame(ws).await {
            ServerFrame::Error { code, .. } => assert_eq!(code, "session_revoked"),
            other => panic!("expected terminal session_revoked error, got {other:?}"),
        }
        expect_closed(ws).await;
    }

    // Reconnecting as alice and trying `other` queries inner (cache invalidated) and gets denied.
    let mut alice3 = connect_auth(alice_tok.clone(), "alice-retry".into()).await;
    send_frame(
        &mut alice3,
        &ClientFrame::Subscribe {
            slices: vec![SliceSubscription::new(other.clone(), Some(0))],
        },
    )
    .await;
    assert_eq!(
        recv_frame(&mut alice3).await,
        ServerFrame::SliceRevoked {
            slice: other.clone()
        }
    );
    assert_eq!(inner.calls.load(Ordering::SeqCst), 5);
    let _ = alice3.close(None).await;

    // Bob's sessions are completely untouched and keep receiving live Txs.
    let c2 = adapter.write().commit_immediate(
        shared.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t2".into(),
            row: make_row("t2", "still-live"),
        }],
    );
    http.post(format!("http://{addr}/internal/wakeup"))
        .bearer_auth(&internal_secret)
        .send()
        .await
        .unwrap();
    for ws in [&mut bob1, &mut bob2] {
        match recv_frame(ws).await {
            ServerFrame::Tx(tx) => assert_eq!(tx.cursor, c2),
            other => panic!("expected bob to keep receiving Tx, got {other:?}"),
        }
    }

    // 3. Single-client disconnect `{ "client_id": "bob-mobile" }` closes only bob2, leaving bob1 live.
    let resp_cid = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "client_id": "bob-mobile" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_cid.status(), 200);

    assert_eq!(
        recv_frame(&mut bob2).await,
        ServerFrame::SliceRevoked {
            slice: shared.clone()
        }
    );
    match recv_frame(&mut bob2).await {
        ServerFrame::Error { code, .. } => assert_eq!(code, "session_revoked"),
        other => panic!("expected session_revoked for bob2, got {other:?}"),
    }
    expect_closed(&mut bob2).await;

    let c3 = adapter.write().commit_immediate(
        shared.clone(),
        None,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t3".into(),
            row: make_row("t3", "bob1-still-live"),
        }],
    );
    http.post(format!("http://{addr}/internal/wakeup"))
        .bearer_auth(&internal_secret)
        .send()
        .await
        .unwrap();
    match recv_frame(&mut bob1).await {
        ServerFrame::Tx(tx) => assert_eq!(tx.cursor, c3),
        other => panic!("expected bob1 to remain live after bob2 disconnect, got {other:?}"),
    }

    let _ = bob1.close(None).await;
    let _ = shutdown_tx.send(true);
    let _ = tailer_handle.await;
    server_handle.abort();
}

#[tokio::test]
async fn legacy_cluster_revoke_hook_fails_closed_for_subject_and_client_revocations() {
    use warpsync_server::{ClusterRevokeHook, ServerBuilder};

    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(Arc::new(adapter), HubConfig::default()));
    let auth = Arc::new(Hs256JwtAuth::new("legacy-hook-secret"));
    let internal_secret = "legacy-hook-internal".to_string();
    let hook: ClusterRevokeHook =
        Arc::new(|_slice, _client_id| Box::pin(std::future::ready(Ok(()))));

    let router = ServerBuilder::new(
        hub,
        auth,
        ServerConfig {
            internal_secret: Some(internal_secret.clone()),
        },
    )
    .with_cluster_revoke(Some(hook))
    .build();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();

    // Slice revocations still succeed with the legacy hook.
    let slice_resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth(&internal_secret)
        .json(&json!({ "slice": "workspace:w1" }))
        .send()
        .await
        .unwrap();
    assert_eq!(slice_resp.status(), 200);

    // Subject-only and client_id-only revocations fail closed with 500.
    for payload in [json!({ "subject": "alice" }), json!({ "client_id": "c1" })] {
        let resp = http
            .post(format!("http://{addr}/internal/revoke"))
            .bearer_auth(&internal_secret)
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            500,
            "legacy with_cluster_revoke must fail closed for {payload}"
        );
    }

    server_handle.abort();
}

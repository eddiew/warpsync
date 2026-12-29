//! End-to-end integration tests for modular binary channels (`warpsync-channels`) and Yjs
//! (`warpsync-yjs`) multiplexed alongside SQL slice sync over a single WarpSync WebSocket.

#![cfg(all(feature = "channels", feature = "yjs"))]

use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use warpsync_channels::{ChannelHub, ChannelHubConfig, EphemeralConfig, EphemeralModule};
use warpsync_client::{
    ChannelEvent, StaticTokenProvider, WarpSyncClient, WarpSyncClientConfig,
};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    channel_frame_kind, BoxFuture, RowMap, RowOp, SliceId,
};
use warpsync_server::{
    AsyncSyncHub, AuthError, Hs256JwtAuth, HubConfig, InMemorySourceAdapter, ServerBuilder,
    ServerConfig, SliceAuthorizer,
};
use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, TableDef};
use warpsync_yjs::{InMemoryYjsStore, YjsConfig, YjsModule};
use yrs::updates::decoder::Decode;
use yrs::updates::encoder::Encode;
use yrs::{Doc, GetString, StateVector, Text, Transact, Update};

struct AllowSetAuthorizer {
    allowed: Mutex<HashSet<(String, String)>>,
}

impl AllowSetAuthorizer {
    fn new(pairs: &[(&str, &str)]) -> Self {
        Self {
            allowed: Mutex::new(
                pairs
                    .iter()
                    .map(|(u, s)| (u.to_string(), s.to_string()))
                    .collect(),
            ),
        }
    }

    fn deny(&self, subject: &str, slice: &str) {
        self.allowed
            .lock()
            .unwrap()
            .remove(&(subject.to_string(), slice.to_string()));
    }
}

impl SliceAuthorizer for AllowSetAuthorizer {
    fn authorize<'a>(
        &'a self,
        subject: &'a str,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<bool, AuthError>> {
        let ok = self
            .allowed
            .lock()
            .unwrap()
            .contains(&(subject.to_string(), slice.0.clone()));
        Box::pin(async move { Ok(ok) })
    }
}

fn tasks_schema() -> SchemaDef {
    SchemaDef {
        tables: vec![TableDef {
            name: "tasks".into(),
            columns: vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
            ],
            indexes: vec![],
        }],
    }
}

async fn recv_matching<F, T>(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ChannelEvent>,
    mut f: F,
) -> T
where
    F: FnMut(ChannelEvent) -> Option<T>,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = rx.recv().await {
            if let Some(val) = f(ev) {
                return val;
            }
        }
        panic!("channel event stream closed before matching event arrived");
    })
    .await
    .expect("timed out waiting for channel event")
}

#[tokio::test]
async fn multiplexed_sql_slices_yjs_rooms_ephemeral_internal_http_and_atomic_revoke() {
    // 1. Seed webhook + mirror webhook mock backend.
    let seeded_doc = Doc::with_client_id(999);
    let seeded_body = seeded_doc.get_or_insert_text("body");
    let seed_bytes = {
        let mut txn = seeded_doc.transact_mut();
        seeded_body.insert(&mut txn, 0, "Seeded ");
        txn.encode_update_v1()
    };
    let mirror_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let mirror_calls_srv = Arc::clone(&mirror_calls);
    let seed_bytes_srv = seed_bytes.clone();

    let hook_router = Router::new()
        .route(
            "/seed",
            post(move |Json(_body): Json<serde_json::Value>| {
                let bytes = seed_bytes_srv.clone();
                async move { bytes }
            }),
        )
        .route(
            "/mirror",
            post(move |Json(body): Json<serde_json::Value>| {
                let calls = Arc::clone(&mirror_calls_srv);
                async move {
                    if let Some(name) = body.get("document_name").and_then(|v| v.as_str()) {
                        calls.lock().unwrap().push(name.to_string());
                    }
                    Json(json!({ "ok": true }))
                }
            }),
        );
    let hook_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = hook_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(hook_listener, hook_router).await;
    });

    // 2. Build modular WarpSync server with SQL slices + EphemeralModule + YjsModule.
    let mut mem_source = InMemoryOutbox::new();
    let mut row = RowMap::new();
    row.insert("id".into(), json!("t1"));
    row.insert("title".into(), json!("Initial task"));
    let tx = mem_source.begin_tx(SliceId::new("workspace:w1"), None);
    mem_source.commit_tx(
        tx,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row,
        }],
    );

    let sync_hub = Arc::new(AsyncSyncHub::new(
        Arc::new(InMemorySourceAdapter::new(mem_source)),
        HubConfig::default(),
    ));

    let yjs_store = Arc::new(InMemoryYjsStore::new());
    let yjs_module = Arc::new(YjsModule::new(
        YjsConfig {
            prefixes: vec!["doc".into()],
            flush_interval_ms: 30,
            compact_after_updates: 8,
            idle_unload_secs: 30,
            seed_webhook_url: Some(format!("http://{hook_addr}/seed")),
            mirror_webhook_url: Some(format!("http://{hook_addr}/mirror")),
            mirror_debounce_ms: 120,
            mirror_max_wait_ms: 300,
            ..Default::default()
        },
        yjs_store.clone(),
    ));
    let ephemeral_module = Arc::new(EphemeralModule::new(EphemeralConfig {
        prefixes: vec!["table".into()],
        ..Default::default()
    }));

    let mut auth_aliases = BTreeMap::new();
    auth_aliases.insert("doc".into(), "item".into());
    let mut channel_hub = ChannelHub::new(ChannelHubConfig {
        auth_aliases,
        ..Default::default()
    });
    channel_hub.register_module(ephemeral_module).unwrap();
    channel_hub.register_module(yjs_module.clone()).unwrap();
    let channel_hub = Arc::new(channel_hub);

    let authorizer = Arc::new(AllowSetAuthorizer::new(&[
        ("user-a", "workspace:w1"),
        ("user-b", "workspace:w1"),
        ("user-a", "item:d1"),
        ("user-b", "item:d1"),
        ("user-a", "table:tb1"),
        ("user-b", "table:tb1"),
    ]));

    let jwt = Arc::new(Hs256JwtAuth::new("test-secret-0123456789"));
    let router = ServerBuilder::new(
        Arc::clone(&sync_hub),
        jwt.clone(),
        ServerConfig {
            internal_secret: Some("internal-secret".into()),
        },
    )
    .with_slice_authorizer(Some(authorizer.clone()))
    .with_channels(Some(Arc::clone(&channel_hub)))
    .build();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // 3. Connect two real WarpSyncClients using identity-only JWTs.
    let token_a = jwt
        .sign_identity("user-a", Duration::from_secs(300))
        .unwrap();
    let token_b = jwt
        .sign_identity("user-b", Duration::from_secs(300))
        .unwrap();

    let client_a = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "client-a"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_a,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();
    let client_b = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "client-b"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_b,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();

    // Verify SQL slice sync works concurrently on the same connection.
    client_a.wait_synced(Duration::from_secs(5)).await.unwrap();
    client_b.wait_synced(Duration::from_secs(5)).await.unwrap();
    let rows = client_a
        .query("SELECT id, title FROM tasks", vec![])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["title"], json!("Initial task"));

    // 4. Join Yjs doc channel on both clients (cold miss invokes seed webhook once).
    let (ch_a, mut rx_a) = client_a.join_channel("doc:d1", None).unwrap();
    let (_ch_b, mut rx_b) = client_b.join_channel("doc:d1", None).unwrap();

    let (id_a, gen_a) = recv_matching(&mut rx_a, |ev| match ev {
        ChannelEvent::Joined {
            channel_id, meta, ..
        } => Some((
            channel_id,
            meta.unwrap()["generation"].as_str().unwrap().to_string(),
        )),
        _ => None,
    })
    .await;
    let (id_b, gen_b) = recv_matching(&mut rx_b, |ev| match ev {
        ChannelEvent::Joined {
            channel_id, meta, ..
        } => Some((
            channel_id,
            meta.unwrap()["generation"].as_str().unwrap().to_string(),
        )),
        _ => None,
    })
    .await;
    assert_eq!(id_a, id_b, "canonical channel_id must match across peers");
    assert_eq!(gen_a, gen_b);

    // Send SyncStep1 from Client A and verify it receives the seeded text in SyncStep2.
    let doc_a = Doc::with_client_id(1);
    let body_a = doc_a.get_or_insert_text("body");
    ch_a.send_binary(
        channel_frame_kind::YJS_SYNC_STEP1,
        &StateVector::default().encode_v1(),
    )
    .unwrap();
    let step2_a = recv_matching(&mut rx_a, |ev| match ev {
        ChannelEvent::Binary { kind, payload, .. } if kind == channel_frame_kind::YJS_SYNC_STEP2 => {
            Some(payload)
        }
        _ => None,
    })
    .await;
    {
        let mut txn = doc_a.transact_mut();
        txn.apply_update(Update::decode_v1(&step2_a).unwrap())
            .unwrap();
    }
    assert_eq!(body_a.get_string(&doc_a.transact()), "Seeded ");

    // Client A appends text; Client B receives the zero-copy YJS_UPDATE over the same WS.
    let edit_a = {
        let mut txn = doc_a.transact_mut();
        body_a.insert(&mut txn, 7, "Live!");
        txn.encode_update_v1()
    };
    ch_a.send_binary(channel_frame_kind::YJS_UPDATE, &edit_a)
        .unwrap();

    let got_b = recv_matching(&mut rx_b, |ev| match ev {
        ChannelEvent::Binary { kind, payload, .. } if kind == channel_frame_kind::YJS_UPDATE => {
            Some(payload)
        }
        _ => None,
    })
    .await;
    assert_eq!(got_b.as_ref(), edit_a.as_slice());

    // 5. Internal HTTP API: unauthorized is rejected (401), authorized reads live state & pushes updates.
    let http = reqwest::Client::new();
    let unauth = http
        .get(format!("http://{addr}/internal/yjs/docs/doc:d1/state"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let state_resp = http
        .get(format!("http://{addr}/internal/yjs/docs/doc:d1/state"))
        .bearer_auth("internal-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(state_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        state_resp
            .headers()
            .get("x-warpsync-generation")
            .unwrap()
            .to_str()
            .unwrap(),
        gen_a
    );
    let state_bytes = state_resp.bytes().await.unwrap();
    let verify_doc = Doc::new();
    let verify_body = verify_doc.get_or_insert_text("body");
    {
        let mut txn = verify_doc.transact_mut();
        txn.apply_update(Update::decode_v1(&state_bytes).unwrap())
            .unwrap();
    }
    assert_eq!(verify_body.get_string(&verify_doc.transact()), "Seeded Live!");

    // External update pushed by backend arrives at connected clients immediately.
    let agent_edit = {
        let mut txn = verify_doc.transact_mut();
        verify_body.insert(&mut txn, 12, " +Agent");
        txn.encode_update_v1()
    };
    let upd_resp = http
        .post(format!(
            "http://{addr}/internal/yjs/docs/doc:d1/update?skip_mirror=true"
        ))
        .bearer_auth("internal-secret")
        .body(agent_edit.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(upd_resp.status(), reqwest::StatusCode::OK);

    let got_agent_on_a = recv_matching(&mut rx_a, |ev| match ev {
        ChannelEvent::Binary { kind, payload, .. } if kind == channel_frame_kind::YJS_UPDATE => {
            Some(payload)
        }
        _ => None,
    })
    .await;
    assert_eq!(got_agent_on_a.as_ref(), agent_edit.as_slice());

    // Mirror webhook fires asynchronously after debounce.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        mirror_calls.lock().unwrap().iter().any(|d| d == "doc:d1"),
        "expected debounced mirror webhook to fire for doc:d1"
    );

    // 6. Ephemeral presence channel + server-pushed table invalidation on the same WS.
    let (tbl_a, mut tbl_rx_a) = client_a.join_channel("table:tb1", None).unwrap();
    let (_tbl_b, mut tbl_rx_b) = client_b.join_channel("table:tb1", None).unwrap();
    let _ = recv_matching(&mut tbl_rx_a, |ev| matches!(ev, ChannelEvent::Joined { .. }).then_some(())).await;
    let _ = recv_matching(&mut tbl_rx_b, |ev| matches!(ev, ChannelEvent::Joined { .. }).then_some(())).await;

    tbl_a
        .send_binary(channel_frame_kind::EPHEMERAL_BROADCAST, b"cell:r1:c2")
        .unwrap();
    let presence = recv_matching(&mut tbl_rx_b, |ev| match ev {
        ChannelEvent::Binary { payload, .. } => Some(payload),
        _ => None,
    })
    .await;
    assert_eq!(presence.as_ref(), b"cell:r1:c2");

    let push_resp = http
        .post(format!(
            "http://{addr}/internal/channels/table:tb1/send?client_id=client-a"
        ))
        .bearer_auth("internal-secret")
        .body(r#"{"type":"invalidate","subs":["s1"]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(push_resp.status(), reqwest::StatusCode::OK);
    let inval = recv_matching(&mut tbl_rx_a, |ev| match ev {
        ChannelEvent::Binary { payload, .. } => Some(payload),
        _ => None,
    })
    .await;
    assert_eq!(inval.as_ref(), br#"{"type":"invalidate","subs":["s1"]}"#);

    // 7. Atomic revocation of `item:d1` kicks aliased `doc:d1` peers immediately!
    authorizer.deny("user-b", "item:d1");
    let revoke_resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth("internal-secret")
        .json(&json!({ "slice": "item:d1", "client_id": "client-b" }))
        .send()
        .await
        .unwrap();
    assert_eq!(revoke_resp.status(), reqwest::StatusCode::OK);

    let revoked_b = recv_matching(&mut rx_b, |ev| match ev {
        ChannelEvent::Revoked { channel, .. } => Some(channel),
        _ => None,
    })
    .await;
    assert_eq!(revoked_b, "doc:d1");

    // Rejoining after revocation fails with forbidden.
    let (_ch_b2, mut rx_b2) = client_b.join_channel("doc:d1", None).unwrap();
    let err_code = recv_matching(&mut rx_b2, |ev| match ev {
        ChannelEvent::Error { code, .. } => Some(code),
        _ => None,
    })
    .await;
    assert_eq!(err_code, "forbidden");

    client_a.shutdown().await.unwrap();
    client_b.shutdown().await.unwrap();
    channel_hub.shutdown().await;
}

#[tokio::test]
async fn subject_slice_revocation_and_full_subject_disconnect_with_yjs_and_ephemeral() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use warpsync_server::CachedSliceAuthorizer;

    struct CountingAllowSet {
        inner: AllowSetAuthorizer,
        calls: AtomicUsize,
    }

    impl SliceAuthorizer for CountingAllowSet {
        fn authorize<'a>(
            &'a self,
            subject: &'a str,
            slice: &'a SliceId,
        ) -> BoxFuture<'a, Result<bool, AuthError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.authorize(subject, slice)
        }
    }

    let mut mem_source = InMemoryOutbox::new();
    let mut row = RowMap::new();
    row.insert("id".into(), json!("t1"));
    row.insert("title".into(), json!("Shared task"));
    let tx = mem_source.begin_tx(SliceId::new("workspace:w1"), None);
    mem_source.commit_tx(
        tx,
        vec![RowOp::Upsert {
            table: "tasks".into(),
            id: "t1".into(),
            row,
        }],
    );

    let sync_hub = Arc::new(AsyncSyncHub::new(
        Arc::new(InMemorySourceAdapter::new(mem_source)),
        HubConfig::default(),
    ));

    let yjs_store = Arc::new(InMemoryYjsStore::new());
    let yjs_module = Arc::new(YjsModule::new(
        YjsConfig {
            prefixes: vec!["doc".into()],
            flush_interval_ms: 30,
            idle_unload_secs: 30,
            ..Default::default()
        },
        yjs_store,
    ));
    let ephemeral_module = Arc::new(EphemeralModule::new(EphemeralConfig {
        prefixes: vec!["table".into()],
        ..Default::default()
    }));

    let mut auth_aliases = BTreeMap::new();
    auth_aliases.insert("doc".into(), "item".into());
    let mut channel_hub = ChannelHub::new(ChannelHubConfig {
        auth_aliases,
        ..Default::default()
    });
    channel_hub.register_module(ephemeral_module.clone()).unwrap();
    channel_hub.register_module(yjs_module.clone()).unwrap();
    let channel_hub = Arc::new(channel_hub);

    let raw_authorizer = Arc::new(CountingAllowSet {
        inner: AllowSetAuthorizer::new(&[
            ("user-a", "workspace:w1"),
            ("user-b", "workspace:w1"),
            ("user-a", "item:d1"),
            ("user-b", "item:d1"),
            ("user-a", "table:tb1"),
            ("user-b", "table:tb1"),
        ]),
        calls: AtomicUsize::new(0),
    });
    let cached_authorizer = Arc::new(CachedSliceAuthorizer::new(
        raw_authorizer.clone(),
        Duration::from_secs(60),
        1000,
    ));

    let jwt = Arc::new(Hs256JwtAuth::new("yjs-subject-revoke-secret"));
    let router = ServerBuilder::new(
        Arc::clone(&sync_hub),
        jwt.clone(),
        ServerConfig {
            internal_secret: Some("internal-secret".into()),
        },
    )
    .with_slice_authorizer(Some(cached_authorizer))
    .with_channels(Some(Arc::clone(&channel_hub)))
    .build();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let token_a = jwt
        .sign_identity("user-a", Duration::from_secs(300))
        .unwrap();
    let token_b = jwt
        .sign_identity("user-b", Duration::from_secs(300))
        .unwrap();

    // Two concurrent connections for user-a, one for user-b.
    let client_a1 = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "alice-1"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_a.clone(),
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();
    let client_a2 = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "alice-2"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_a,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();
    let client_b = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "bob-1"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_b,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();

    client_a1.wait_synced(Duration::from_secs(5)).await.unwrap();
    client_a2.wait_synced(Duration::from_secs(5)).await.unwrap();
    client_b.wait_synced(Duration::from_secs(5)).await.unwrap();

    // All three join Yjs room `doc:d1` and ephemeral channel `table:tb1`.
    let (_doc_a1, mut doc_rx_a1) = client_a1.join_channel("doc:d1", None).unwrap();
    let (_doc_a2, mut doc_rx_a2) = client_a2.join_channel("doc:d1", None).unwrap();
    let (doc_b, mut doc_rx_b) = client_b.join_channel("doc:d1", None).unwrap();
    for rx in [&mut doc_rx_a1, &mut doc_rx_a2, &mut doc_rx_b] {
        let _ = recv_matching(rx, |ev| matches!(ev, ChannelEvent::Joined { .. }).then_some(()))
            .await;
    }

    let (_tbl_a1, mut tbl_rx_a1) = client_a1.join_channel("table:tb1", None).unwrap();
    let (_tbl_a2, mut tbl_rx_a2) = client_a2.join_channel("table:tb1", None).unwrap();
    let (tbl_b, mut tbl_rx_b) = client_b.join_channel("table:tb1", None).unwrap();
    for rx in [&mut tbl_rx_a1, &mut tbl_rx_a2, &mut tbl_rx_b] {
        let _ = recv_matching(rx, |ev| matches!(ev, ChannelEvent::Joined { .. }).then_some(()))
            .await;
    }

    let http = reqwest::Client::new();

    // 1. Revoke ONLY `item:d1` for `user-a`: both alice-1 and alice-2 are evicted from `doc:d1`,
    //    while bob-1 stays in `doc:d1` and continues editing cleanly.
    raw_authorizer.inner.deny("user-a", "item:d1");
    let resp = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth("internal-secret")
        .json(&json!({ "slice": "item:d1", "subject": "user-a" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    assert_eq!(
        recv_matching(&mut doc_rx_a1, |ev| match ev {
            ChannelEvent::Revoked { channel, .. } => Some(channel),
            _ => None,
        })
        .await,
        "doc:d1"
    );
    assert_eq!(
        recv_matching(&mut doc_rx_a2, |ev| match ev {
            ChannelEvent::Revoked { channel, .. } => Some(channel),
            _ => None,
        })
        .await,
        "doc:d1"
    );

    // Bob is uninterrupted in `doc:d1` and his Yjs edit persists in the live room.
    let bob_doc = Doc::with_client_id(77);
    let bob_text = bob_doc.get_or_insert_text("body");
    let bob_edit = {
        let mut txn = bob_doc.transact_mut();
        bob_text.insert(&mut txn, 0, "Bob still editing");
        txn.encode_update_v1()
    };
    doc_b
        .send_binary(channel_frame_kind::YJS_UPDATE, &bob_edit)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let (state_bytes, _) = yjs_module.read_state("doc:d1").await.unwrap().unwrap();
    let check_doc = Doc::new();
    let check_text = check_doc.get_or_insert_text("body");
    {
        let mut txn = check_doc.transact_mut();
        txn.apply_update(Update::decode_v1(&state_bytes).unwrap())
            .unwrap();
    }
    assert_eq!(
        check_text.get_string(&check_doc.transact()),
        "Bob still editing"
    );

    // Alice cannot rejoin `doc:d1` because `(item:d1, user-a)` was invalidated in the auth cache.
    let calls_before_alice_rejoin = raw_authorizer.calls.load(Ordering::SeqCst);
    let (_rejoin_a1, mut rejoin_rx_a1) = client_a1.join_channel("doc:d1", None).unwrap();
    assert_eq!(
        recv_matching(&mut rejoin_rx_a1, |ev| match ev {
            ChannelEvent::Error { code, .. } => Some(code),
            _ => None,
        })
        .await,
        "forbidden"
    );
    assert_eq!(
        raw_authorizer.calls.load(Ordering::SeqCst),
        calls_before_alice_rejoin + 1,
        "revoking (item:d1, user-a) must bust user-a's auth cache entry"
    );

    // A second connection for user-b still hits the warm (item:d1, user-b) auth cache (0 extra DB calls).
    let token_b2 = jwt
        .sign_identity("user-b", Duration::from_secs(300))
        .unwrap();
    let client_b2 = WarpSyncClient::connect(
        WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "bob-2"),
        tasks_schema(),
        Arc::new(StaticTokenProvider::new(
            token_b2,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await
    .unwrap();
    client_b2.wait_synced(Duration::from_secs(5)).await.unwrap();
    let calls_before_bob2_join = raw_authorizer.calls.load(Ordering::SeqCst);
    let (_doc_b2, mut doc_rx_b2) = client_b2.join_channel("doc:d1", None).unwrap();
    let _ = recv_matching(&mut doc_rx_b2, |ev| {
        matches!(ev, ChannelEvent::Joined { .. }).then_some(())
    })
    .await;
    assert_eq!(
        raw_authorizer.calls.load(Ordering::SeqCst),
        calls_before_bob2_join,
        "teammate user-b's (item:d1, user-b) auth cache entry must stay warm"
    );
    client_b2.shutdown().await.unwrap();

    // 2. Full subject revocation `{ "subject": "user-a" }` detaches both alice connections from
    //    `table:tb1` and closes their sockets, leaving bob-1 intact in `doc:d1` and `table:tb1`.
    raw_authorizer.inner.deny("user-a", "workspace:w1");
    raw_authorizer.inner.deny("user-a", "table:tb1");
    let resp_sub = http
        .post(format!("http://{addr}/internal/revoke"))
        .bearer_auth("internal-secret")
        .json(&json!({ "subject": "user-a" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_sub.status(), reqwest::StatusCode::OK);

    assert_eq!(
        recv_matching(&mut tbl_rx_a1, |ev| match ev {
            ChannelEvent::Revoked { channel, .. } => Some(channel),
            _ => None,
        })
        .await,
        "table:tb1"
    );
    assert_eq!(
        recv_matching(&mut tbl_rx_a2, |ev| match ev {
            ChannelEvent::Revoked { channel, .. } => Some(channel),
            _ => None,
        })
        .await,
        "table:tb1"
    );

    // Ephemeral room still has Bob active; server push reaches Bob cleanly.
    assert_eq!(ephemeral_module.active_room_count(), 1);
    let delivered = ephemeral_module.send_from_server(
        "table:tb1",
        channel_frame_kind::EPHEMERAL_BROADCAST,
        b"bob-alive",
        None,
    );
    assert_eq!(delivered, 1);
    let got_bob = recv_matching(&mut tbl_rx_b, |ev| match ev {
        ChannelEvent::Binary { payload, .. } => Some(payload),
        _ => None,
    })
    .await;
    assert_eq!(got_bob.as_ref(), b"bob-alive");
    drop(tbl_b);

    client_a1.shutdown().await.unwrap();
    client_a2.shutdown().await.unwrap();
    client_b.shutdown().await.unwrap();
    channel_hub.shutdown().await;
}

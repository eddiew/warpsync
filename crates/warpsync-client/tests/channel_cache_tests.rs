use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use warpsync_client::{
    ChannelCacheEntry, ChannelEvent, LocalClientConfig, StaticTokenProvider, WarpSyncClient,
    WarpSyncClientConfig,
};
use warpsync_protocol::{ClientFrame, ServerFrame};
use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, TableDef};

fn simple_schema() -> SchemaDef {
    SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![ColumnDef::new("title", ColumnType::Text, false)],
        vec![],
    )])
}

#[tokio::test]
async fn client_channel_cache_read_pool_lru_persistence_and_zero_budget() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client_channel_cache.sqlite");

    {
        let client = WarpSyncClient::open_local(LocalClientConfig {
            db_path: Some(db_path.clone()),
            schema: simple_schema(),
            read_pool_size: 4,
            channel_cache_max_bytes: Some(200),
            ..LocalClientConfig::default()
        })
        .await
        .unwrap();

        let a = vec![0x11u8; 80];
        let b = vec![0x22u8; 80];
        let c = vec![0x33u8; 80];

        client
            .write_channel_cache("doc:a", "g1", a.as_slice())
            .await
            .unwrap();
        client
            .write_channel_cache("doc:b", "g1", b.as_slice())
            .await
            .unwrap();

        // Reading doc:a uses the WAL read pool and queues an LRU touch ahead of subsequent writes.
        let got_a = client.read_channel_cache("doc:a").await.unwrap();
        assert_eq!(
            got_a,
            Some(ChannelCacheEntry {
                generation: "g1".to_string(),
                state: a.clone(),
            })
        );

        // Writing doc:c triggers eviction -> must evict doc:b, preserving doc:a and doc:c.
        client
            .write_channel_cache("doc:c", "g2", c.as_slice())
            .await
            .unwrap();
        assert_eq!(client.read_channel_cache("doc:b").await.unwrap(), None);
        assert_eq!(
            client.read_channel_cache("doc:a").await.unwrap(),
            Some(ChannelCacheEntry {
                generation: "g1".to_string(),
                state: a.clone(),
            })
        );
        assert_eq!(
            client.read_channel_cache("doc:c").await.unwrap(),
            Some(ChannelCacheEntry {
                generation: "g2".to_string(),
                state: c.clone(),
            })
        );

        // Oversized entry for doc:a removes doc:a without wiping doc:c.
        client
            .write_channel_cache("doc:a", "g3", &[0x99u8; 201])
            .await
            .unwrap();
        assert_eq!(client.read_channel_cache("doc:a").await.unwrap(), None);
        assert_eq!(
            client.read_channel_cache("doc:c").await.unwrap(),
            Some(ChannelCacheEntry {
                generation: "g2".to_string(),
                state: c.clone(),
            })
        );

        client.shutdown().await.unwrap();
    }

    // Reopen file-backed DB and verify doc:c persisted across restart.
    {
        let reopened = WarpSyncClient::open_local(LocalClientConfig {
            db_path: Some(db_path.clone()),
            schema: simple_schema(),
            read_pool_size: 2,
            channel_cache_max_bytes: Some(1024),
            ..LocalClientConfig::default()
        })
        .await
        .unwrap();

        assert_eq!(
            reopened.read_channel_cache("doc:c").await.unwrap(),
            Some(ChannelCacheEntry {
                generation: "g2".to_string(),
                state: vec![0x33u8; 80],
            })
        );
        reopened.shutdown().await.unwrap();
    }

    // Reopen with channel_cache_max_bytes == 0 -> evicts all cached data on disk.
    {
        let disabled = WarpSyncClient::open_local(LocalClientConfig {
            db_path: Some(db_path.clone()),
            schema: simple_schema(),
            read_pool_size: 2,
            channel_cache_max_bytes: Some(0),
            ..LocalClientConfig::default()
        })
        .await
        .unwrap();

        assert_eq!(disabled.read_channel_cache("doc:c").await.unwrap(), None);
        disabled
            .write_channel_cache("doc:new", "g1", b"ignored")
            .await
            .unwrap();
        assert_eq!(disabled.read_channel_cache("doc:new").await.unwrap(), None);
        disabled.shutdown().await.unwrap();
    }

    // Reopen with normal budget to confirm zero-budget open actually wiped disk rows.
    {
        let check = WarpSyncClient::open_local(LocalClientConfig {
            db_path: Some(db_path),
            schema: simple_schema(),
            read_pool_size: 2,
            ..LocalClientConfig::default()
        })
        .await
        .unwrap();
        assert_eq!(check.read_channel_cache("doc:c").await.unwrap(), None);
        assert_eq!(check.read_channel_cache("doc:new").await.unwrap(), None);
        check.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn client_channel_cache_in_memory_remove_and_clear() {
    let client = WarpSyncClient::open_local(LocalClientConfig {
        db_path: None,
        schema: simple_schema(),
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    client
        .write_channel_cache("doc:1", "g1", b"state-1")
        .await
        .unwrap();
    client
        .write_channel_cache("doc:2", "g1", b"state-2")
        .await
        .unwrap();

    client.remove_channel_cache("doc:1").await.unwrap();
    assert_eq!(client.read_channel_cache("doc:1").await.unwrap(), None);
    assert_eq!(
        client.read_channel_cache("doc:2").await.unwrap(),
        Some(ChannelCacheEntry {
            generation: "g1".to_string(),
            state: b"state-2".to_vec(),
        })
    );

    client.clear_channel_cache().await.unwrap();
    assert_eq!(client.read_channel_cache("doc:2").await.unwrap(), None);

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn channel_revoked_automatically_removes_disk_cache() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (revoke_tx, revoke_rx) = oneshot::channel::<()>();
    let (proactive_tx, proactive_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = accept_async(stream).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws.split();

        let mut revoke_rx = Some(revoke_rx);
        let mut proactive_rx = Some(proactive_rx);

        // Expect Hello -> reply Ready.
        if let Some(Ok(Message::Text(text))) = ws_rx.next().await {
            let frame: ClientFrame = serde_json::from_str(&text).unwrap();
            assert!(matches!(frame, ClientFrame::Hello { .. }));
            let expires_at_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 600_000;
            let ready = serde_json::to_string(&ServerFrame::Ready {
                slices_granted: vec![],
                expires_at_ms,
            })
            .unwrap();
            ws_tx.send(Message::Text(ready.into())).await.unwrap();
        }

        // Wait for ChannelJoin("doc:secret"), reply ChannelJoined, then wait for trigger to revoke.
        while let Some(Ok(msg)) = ws_rx.next().await {
            let Message::Text(text) = msg else { continue };
            match serde_json::from_str::<ClientFrame>(&text).unwrap() {
                ClientFrame::ChannelJoin { channel, .. } if channel == "doc:secret" => {
                    let joined = serde_json::to_string(&ServerFrame::ChannelJoined {
                        channel: "doc:secret".to_string(),
                        channel_id: 7,
                        meta: None,
                    })
                    .unwrap();
                    ws_tx.send(Message::Text(joined.into())).await.unwrap();

                    if let Some(rx) = revoke_rx.take() {
                        let _ = rx.await;
                    }
                    let revoked = serde_json::to_string(&ServerFrame::ChannelRevoked {
                        channel: "doc:secret".to_string(),
                        channel_id: 7,
                        reason: Some("permission_removed".to_string()),
                    })
                    .unwrap();
                    ws_tx.send(Message::Text(revoked.into())).await.unwrap();

                    if let Some(rx) = proactive_rx.take() {
                        let _ = rx.await;
                    }
                    // Also send a proactive ChannelRevoked for an unjoined channel.
                    let revoked_other = serde_json::to_string(&ServerFrame::ChannelRevoked {
                        channel: "doc:proactive".to_string(),
                        channel_id: 9,
                        reason: Some("deleted".to_string()),
                    })
                    .unwrap();
                    ws_tx
                        .send(Message::Text(revoked_other.into()))
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    });

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("revoke_cache.sqlite");
    let mut cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "revoke-test-client");
    cfg.db_path = Some(db_path.clone());

    let token_provider = Arc::new(StaticTokenProvider::new("test-token", vec![]));
    let client = WarpSyncClient::connect(cfg, simple_schema(), token_provider)
        .await
        .unwrap();

    // Seed three cached channels on disk.
    client
        .write_channel_cache("doc:secret", "gen-1", b"sensitive-yjs-state")
        .await
        .unwrap();
    client
        .write_channel_cache("doc:proactive", "gen-1", b"proactive-revoked-state")
        .await
        .unwrap();
    client
        .write_channel_cache("doc:keep", "gen-1", b"unrelated-doc-state")
        .await
        .unwrap();

    let (_handle, mut events) = client.join_channel("doc:secret", None).unwrap();

    // Wait for Joined event.
    let joined_ev = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        joined_ev,
        ChannelEvent::Joined {
            ref channel,
            channel_id: 7,
            ..
        } if channel == "doc:secret"
    ));

    // Trigger server revocation of doc:secret.
    revoke_tx.send(()).unwrap();
    let revoked_ev = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        revoked_ev,
        ChannelEvent::Revoked {
            ref channel,
            channel_id: 7,
            ..
        } if channel == "doc:secret"
    ));

    // Immediately upon receiving ChannelEvent::Revoked, disk cache for doc:secret is already gone!
    assert_eq!(client.read_channel_cache("doc:secret").await.unwrap(), None);
    // Unrelated cached channels remain intact.
    assert!(client
        .read_channel_cache("doc:proactive")
        .await
        .unwrap()
        .is_some());
    assert!(client
        .read_channel_cache("doc:keep")
        .await
        .unwrap()
        .is_some());

    // Trigger proactive ChannelRevoked for an unjoined channel (doc:proactive).
    proactive_tx.send(()).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if client
            .read_channel_cache("doc:proactive")
            .await
            .unwrap()
            .is_none()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected proactive ChannelRevoked to delete doc:proactive from disk cache"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // doc:keep is still preserved.
    assert_eq!(
        client.read_channel_cache("doc:keep").await.unwrap(),
        Some(ChannelCacheEntry {
            generation: "gen-1".to_string(),
            state: b"unrelated-doc-state".to_vec(),
        })
    );

    client.shutdown().await.unwrap();
    server_task.abort();
}

#[tokio::test]
async fn channel_revocation_blocks_writes_handles_errors_slice_revoked_and_recovers_on_rejoin() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<ServerFrame>();

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = accept_async(stream).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws.split();

        if let Some(Ok(Message::Text(text))) = ws_rx.next().await {
            let frame: ClientFrame = serde_json::from_str(&text).unwrap();
            assert!(matches!(frame, ClientFrame::Hello { .. }));
            let expires_at_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 600_000;
            let ready = serde_json::to_string(&ServerFrame::Ready {
                slices_granted: vec![],
                expires_at_ms,
            })
            .unwrap();
            ws_tx.send(Message::Text(ready.into())).await.unwrap();
        }

        loop {
            tokio::select! {
                Some(frame) = cmd_rx.recv() => {
                    let raw = serde_json::to_string(&frame).unwrap();
                    if ws_tx.send(Message::Text(raw.into())).await.is_err() {
                        break;
                    }
                }
                msg = ws_rx.next() => {
                    match msg {
                        Some(Ok(Message::Text(_))) | Some(Ok(Message::Binary(_))) | Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Ping(p))) => {
                            let _ = ws_tx.send(Message::Pong(p)).await;
                        }
                        _ => break,
                    }
                }
            }
        }
    });

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("revocation_guards.sqlite");
    let mut cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "revoke-guard-client");
    cfg.db_path = Some(db_path.clone());

    let token_provider = Arc::new(StaticTokenProvider::new("test-token", vec![]));
    let client = WarpSyncClient::connect(cfg, simple_schema(), token_provider)
        .await
        .unwrap();

    // Seed cached channels.
    client
        .write_channel_cache("doc:revoked", "g1", b"secret-1")
        .await
        .unwrap();
    client
        .write_channel_cache("doc:forbidden", "g1", b"secret-2")
        .await
        .unwrap();
    client
        .write_channel_cache("doc:stale", "g1", b"stale-state")
        .await
        .unwrap();
    client
        .write_channel_cache("slice:doc-4", "g1", b"slice-doc-state")
        .await
        .unwrap();

    // Join doc:revoked, doc:forbidden, and doc:stale so we can observe synchronized events.
    let (_h_rev, mut ev_rev) = client.join_channel("doc:revoked", None).unwrap();
    let (_h_forb, mut ev_forb) = client.join_channel("doc:forbidden", None).unwrap();
    let (_h_stale, mut ev_stale) = client.join_channel("doc:stale", None).unwrap();

    // Wait briefly for WS handshake + joins to be sent.
    cmd_tx
        .send(ServerFrame::ChannelJoined {
            channel: "doc:revoked".to_string(),
            channel_id: 1,
            meta: None,
        })
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(5), ev_rev.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, ChannelEvent::Joined { channel_id: 1, .. }));

    // 1. ChannelRevoked deletes cache AND blocks subsequent stale writes from resurrecting it.
    cmd_tx
        .send(ServerFrame::ChannelRevoked {
            channel: "doc:revoked".to_string(),
            channel_id: 1,
            reason: Some("removed".to_string()),
        })
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(5), ev_rev.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, ChannelEvent::Revoked { channel_id: 1, .. }));
    assert_eq!(client.read_channel_cache("doc:revoked").await.unwrap(), None);

    // Attempt stale write after revocation -> must be silently dropped, never resurrected!
    client
        .write_channel_cache("doc:revoked", "g1", b"resurrected-data")
        .await
        .unwrap();
    assert_eq!(client.read_channel_cache("doc:revoked").await.unwrap(), None);

    // 2. Re-gaining access via ChannelJoined clears revoked status and restores caching.
    let (_h_rev2, mut ev_rev2) = client.join_channel("doc:revoked", None).unwrap();
    cmd_tx
        .send(ServerFrame::ChannelJoined {
            channel: "doc:revoked".to_string(),
            channel_id: 11,
            meta: None,
        })
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(5), ev_rev2.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, ChannelEvent::Joined { channel_id: 11, .. }));

    client
        .write_channel_cache("doc:revoked", "g2", b"fresh-allowed-state")
        .await
        .unwrap();
    assert_eq!(
        client.read_channel_cache("doc:revoked").await.unwrap(),
        Some(ChannelCacheEntry {
            generation: "g2".to_string(),
            state: b"fresh-allowed-state".to_vec(),
        })
    );

    // 3. ChannelError { code: "forbidden" } deletes cache AND blocks stale writes.
    cmd_tx
        .send(ServerFrame::ChannelError {
            channel: Some("doc:forbidden".to_string()),
            channel_id: None,
            code: "forbidden".to_string(),
            message: "no access".to_string(),
            meta: None,
        })
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(5), ev_forb.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, ChannelEvent::Error { ref code, .. } if code == "forbidden"));
    assert_eq!(client.read_channel_cache("doc:forbidden").await.unwrap(), None);
    client
        .write_channel_cache("doc:forbidden", "g1", b"should-not-write")
        .await
        .unwrap();
    assert_eq!(client.read_channel_cache("doc:forbidden").await.unwrap(), None);

    // 4. ChannelError { code: "stale_generation" } deletes stale cache but does NOT permanently block writes.
    cmd_tx
        .send(ServerFrame::ChannelError {
            channel: Some("doc:stale".to_string()),
            channel_id: None,
            code: "stale_generation".to_string(),
            message: "generation changed".to_string(),
            meta: None,
        })
        .unwrap();
    let ev = tokio::time::timeout(Duration::from_secs(5), ev_stale.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ev, ChannelEvent::Error { ref code, .. } if code == "stale_generation"));
    assert_eq!(client.read_channel_cache("doc:stale").await.unwrap(), None);
    client
        .write_channel_cache("doc:stale", "g-new", b"resynced-state")
        .await
        .unwrap();
    assert_eq!(
        client.read_channel_cache("doc:stale").await.unwrap(),
        Some(ChannelCacheEntry {
            generation: "g-new".to_string(),
            state: b"resynced-state".to_vec(),
        })
    );

    // 5. SliceRevoked removes matching channel cache entry and blocks stale writes.
    cmd_tx
        .send(ServerFrame::SliceRevoked {
            slice: warpsync_protocol::SliceId::new("slice:doc-4"),
        })
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if client
            .read_channel_cache("slice:doc-4")
            .await
            .unwrap()
            .is_none()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected SliceRevoked to delete slice:doc-4 from channel cache"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    client
        .write_channel_cache("slice:doc-4", "g2", b"stale-slice-write")
        .await
        .unwrap();
    assert_eq!(client.read_channel_cache("slice:doc-4").await.unwrap(), None);

    client.shutdown().await.unwrap();
    server_task.abort();
}

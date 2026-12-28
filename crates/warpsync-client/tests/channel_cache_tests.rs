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

        client.write_channel_cache("doc:a", "g1", &a).await.unwrap();
        client.write_channel_cache("doc:b", "g1", &b).await.unwrap();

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
        client.write_channel_cache("doc:c", "g2", &c).await.unwrap();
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

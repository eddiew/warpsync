//! Opening a document while table sync has a lot to send on the same WebSocket.
#![cfg(feature = "yjs")]

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_tungstenite::tungstenite::Message;
use warpsync_channels::{ChannelHub, ChannelHubConfig};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::*;
use warpsync_server::*;
use warpsync_yjs::{InMemoryYjsStore, YjsConfig, YjsModule};

const SLICE: &str = "workspace:w1";

struct AllowAll;
impl SliceAuthorizer for AllowAll {
    fn authorize<'a>(&'a self, _: &'a str, _: &'a SliceId) -> BoxFuture<'a, Result<bool, AuthError>> {
        Box::pin(async { Ok(true) })
    }
}

/// A source whose snapshots wait for `gate`.
struct GatedSource {
    inner: InMemorySourceAdapter,
    gate: Arc<Semaphore>,
}

impl AsyncChangeSource for GatedSource {
    fn read_snapshot<'a>(&'a self, slice: &'a SliceId) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
        Box::pin(async move {
            let _open = self.gate.acquire().await.unwrap();
            self.inner.read_snapshot(slice).await
        })
    }

    fn read_changes<'a>(
        &'a self,
        slice: &'a SliceId,
        after: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        self.inner.read_changes(slice, after, limit)
    }

    fn tail_committed(
        &self,
        after: Cursor,
        limit: usize,
    ) -> BoxFuture<'_, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
        self.inner.tail_committed(after, limit)
    }
}

fn outbox(transactions: usize) -> InMemoryOutbox {
    let mut outbox = InMemoryOutbox::new();
    for i in 0..transactions {
        let id = format!("t{i}");
        let mut row = RowMap::new();
        row.insert("id".into(), json!(id));
        row.insert("title".into(), json!("x".repeat(5000)));
        let tx = outbox.begin_tx(SliceId::new(SLICE), None);
        outbox.commit_tx(tx, vec![RowOp::Upsert { table: "tasks".into(), id, row }]);
    }
    outbox
}

type Socket = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Starts a server over `source` and returns a socket that has said hello.
async fn connect(source: Arc<dyn AsyncChangeSource>) -> (Socket, Arc<AsyncSyncHub>) {
    let hub = Arc::new(AsyncSyncHub::new(source, HubConfig::default()));
    let mut channels = ChannelHub::new(ChannelHubConfig::default());
    let yjs = YjsConfig { prefixes: vec!["doc".into()], ..Default::default() };
    channels
        .register_module(Arc::new(YjsModule::new(yjs, Arc::new(InMemoryYjsStore::new()))))
        .unwrap();
    let jwt = Arc::new(Hs256JwtAuth::new("test-secret-0123456789"));
    let app = ServerBuilder::new(hub.clone(), jwt.clone(), ServerConfig::default())
        .with_slice_authorizer(Some(Arc::new(AllowAll)))
        .with_channels(Some(Arc::new(channels)))
        .build();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/sync/ws")).await.unwrap();
    let token = jwt.sign_identity("u", Duration::from_secs(300)).unwrap();
    let hello = ClientFrame::Hello { token, client_id: "c".into(), protocol_version: PROTOCOL_VERSION };
    send(&mut ws, hello).await;
    (ws, hub)
}

async fn send(ws: &mut Socket, frame: ClientFrame) {
    ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into())).await.unwrap();
}

async fn join(ws: &mut Socket, n: usize) {
    send(ws, ClientFrame::ChannelJoin { channel: format!("doc:d{n}"), meta: None }).await;
}

#[derive(Debug)]
enum Received {
    Frame(ServerFrame),
    Binary(ChannelId),
}

async fn receive(ws: &mut Socket) -> Received {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(20), ws.next())
            .await
            .expect("the server went quiet without closing the connection")
            .expect("the server closed the connection")
            .unwrap();
        match message {
            Message::Text(text) => return Received::Frame(serde_json::from_str(&text).unwrap()),
            Message::Binary(raw) => {
                return Received::Binary(u32::from_le_bytes(raw[..4].try_into().unwrap()))
            }
            Message::Close(_) => panic!("the server closed the connection"),
            _ => {}
        }
    }
}

/// A subscribe that can't finish yet doesn't hold up the joins sent after it.
#[tokio::test]
async fn joins_are_answered_while_a_subscribe_is_still_running() {
    let gate = Arc::new(Semaphore::new(0));
    let source = GatedSource { inner: InMemorySourceAdapter::new(outbox(1)), gate: gate.clone() };
    let (mut ws, _hub) = connect(Arc::new(source)).await;
    let slices = vec![SliceSubscription::new(SliceId::new(SLICE), None)];
    send(&mut ws, ClientFrame::Subscribe { slices }).await;
    for n in 0..10 {
        join(&mut ws, n).await;
    }

    let mut joined = 0;
    while joined < 10 {
        match receive(&mut ws).await {
            Received::Frame(ServerFrame::ChannelJoined { .. }) => joined += 1,
            Received::Frame(ServerFrame::Ready { .. }) | Received::Binary(_) => {}
            Received::Frame(other) => panic!("unexpected {other:?}"),
        }
    }
    gate.add_permits(1);
    while !matches!(receive(&mut ws).await, Received::Frame(ServerFrame::CaughtUp { .. })) {}
}

/// The client asks for far more than any queue holds and is slow to read it. Every join is
/// answered in full, well before the backlog ends, and no transaction is lost or out of order.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn joins_pass_a_large_backlog_and_nothing_is_lost() {
    const TRANSACTIONS: usize = 3000;
    const JOINS: usize = 400;
    let (mut ws, hub) = connect(Arc::new(InMemorySourceAdapter::new(outbox(TRANSACTIONS + 1)))).await;
    let slices = vec![SliceSubscription::new(SliceId::new(SLICE), Some(1))];
    send(&mut ws, ClientFrame::Subscribe { slices }).await;
    // The backlog fills the queue and the socket before the first join is sent.
    tokio::time::sleep(Duration::from_millis(300)).await;
    for n in 0..JOINS {
        join(&mut ws, n).await;
    }

    let (mut cursors, mut joined, mut synced) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
    let mut before_joins = None;
    let mut caught_up = false;
    while !caught_up || synced.len() < JOINS {
        match receive(&mut ws).await {
            Received::Frame(ServerFrame::Tx(tx)) => {
                cursors.push(tx.cursor);
                tokio::time::sleep(Duration::from_micros(100)).await;
            }
            Received::Frame(ServerFrame::ChannelJoined { channel_id, .. }) => {
                assert!(joined.insert(channel_id));
            }
            Received::Binary(channel_id) => {
                assert!(joined.contains(&channel_id), "a channel's frames follow its join");
                assert!(synced.insert(channel_id));
                if synced.len() == JOINS {
                    before_joins = Some(cursors.len());
                }
            }
            Received::Frame(ServerFrame::CaughtUp { .. }) => caught_up = true,
            Received::Frame(ServerFrame::Ready { .. }) => {}
            Received::Frame(other) => panic!("unexpected {other:?}"),
        }
    }
    let before_joins = before_joins.unwrap();
    println!("{before_joins} of {TRANSACTIONS} transactions arrived before the last join reply");
    assert_eq!(cursors.len(), TRANSACTIONS);
    assert!(cursors.is_sorted());
    // What the socket already held can't be overtaken.
    assert!(before_joins < TRANSACTIONS / 2, "joins waited for {before_joins} transactions");
    assert_eq!(hub.metrics().slow_consumers_evicted_total, 0);
}

/// Joining a binary channel in identity-JWT mode must not emit a partial `Ready` frame (which
/// older clients treat as the full granted slice set and would wipe their cached table slices).
#[tokio::test]
async fn channel_join_in_identity_mode_does_not_emit_ready_and_respects_revocation() {
    let (mut ws, hub) = connect(Arc::new(InMemorySourceAdapter::new(outbox(1)))).await;

    // Consume initial handshake Ready (empty in identity mode).
    match receive(&mut ws).await {
        Received::Frame(ServerFrame::Ready { slices_granted, .. }) => {
            assert!(slices_granted.is_empty());
        }
        other => panic!("expected initial empty Ready, got {other:?}"),
    }

    // Join a channel BEFORE sending any table-sync Subscribe.
    join(&mut ws, 1).await;
    let doc_slice = SliceId::new("doc:d1");

    let mut joined = false;
    let mut got_sync_binary = false;
    while !joined || !got_sync_binary {
        match receive(&mut ws).await {
            Received::Frame(ServerFrame::ChannelJoined { channel, .. }) => {
                assert_eq!(channel, "doc:d1");
                joined = true;
            }
            Received::Binary(_) => {
                got_sync_binary = true;
            }
            Received::Frame(ServerFrame::Ready { slices_granted, .. }) => {
                panic!("ChannelJoin must not emit ServerFrame::Ready (got {slices_granted:?})");
            }
            Received::Frame(other) => panic!("unexpected frame during ChannelJoin: {other:?}"),
        }
    }

    // Channel grant is tracked separately from table-sync `granted`.
    assert!(hub.is_channel_slice_granted("c", &doc_slice));
    assert!(!hub.is_slice_granted("c", &doc_slice));

    // Revoking `doc:d1` clears the channel grant without emitting a spurious table `SliceRevoked`.
    assert_eq!(hub.revoke_slice_all(&doc_slice), 0);
    assert!(!hub.is_channel_slice_granted("c", &doc_slice));

    // Subsequent table-sync Subscribe grants only `SLICE` (not `doc:d1`) and completes cleanly.
    let slices = vec![SliceSubscription::new(SliceId::new(SLICE), None)];
    send(&mut ws, ClientFrame::Subscribe { slices }).await;
    let mut saw_table_ready = false;
    loop {
        match receive(&mut ws).await {
            Received::Frame(ServerFrame::Ready { slices_granted, .. }) => {
                assert_eq!(slices_granted, vec![SliceId::new(SLICE)]);
                saw_table_ready = true;
            }
            Received::Frame(ServerFrame::CaughtUp { slice, .. }) => {
                assert_eq!(slice, SliceId::new(SLICE));
                break;
            }
            Received::Frame(ServerFrame::SliceRevoked { slice }) => {
                panic!("unexpected table SliceRevoked for channel-only slice {slice:?}");
            }
            Received::Frame(_) | Received::Binary(_) => {}
        }
    }
    assert!(saw_table_ready);
}

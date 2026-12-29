//! Full client↔server E2E integration tests for Client-Driven Background Yjs Channel Sync (Protocol v4).

#![cfg(all(feature = "channels", feature = "yjs"))]

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;
use warpsync_channels::{ChannelHub, ChannelHubConfig};
use warpsync_client::{
    ChannelEvent, LocalClientConfig, StaticTokenProvider, SyncSessionConfig, WarpSyncClient,
    WarpSyncClientConfig,
};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    deserialize_server_frame, is_channel_sync_binary_frame, BoxFuture, ChannelSyncBinaryFrame,
    ClientFrame, RowMap, RowOp, ServerFrame, SliceId,
};
use warpsync_server::{
    AsyncSyncHub, AuthError, Hs256JwtAuth, HubConfig, InMemorySourceAdapter, ServerBuilder,
    ServerConfig, SliceAuthorizer,
};
use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, TableDef};
use warpsync_yjs::{
    InMemoryYjsStore, StoredYjsDoc, UncompactedSize, YjsConfig, YjsDocMeta, YjsModule, YjsStore,
    YjsStoreError, YjsSyncRead,
};
use yrs::updates::decoder::Decode;
use yrs::{Doc, GetString, ReadTxn, StateVector, Text, Transact, Update};

fn simple_schema() -> SchemaDef {
    SchemaDef {
        tables: vec![TableDef {
            name: "items".into(),
            columns: vec![
                ColumnDef::new("id", ColumnType::Text, false),
                ColumnDef::new("title", ColumnType::Text, false),
            ],
            indexes: vec![],
        }],
    }
}

fn decode_yjs_text(bytes: &[u8]) -> String {
    let doc = Doc::new();
    if !bytes.is_empty() {
        doc.transact_mut()
            .apply_update(Update::decode_v1(bytes).expect("valid Yjs v1 update"))
            .expect("apply update");
    }
    let text = doc.get_or_insert_text("body").get_string(&doc.transact());
    text
}

fn make_doc_state(client_id: u64, content: &str) -> Vec<u8> {
    let doc = Doc::with_client_id(client_id);
    let txt = doc.get_or_insert_text("body");
    let mut txn = doc.transact_mut();
    txt.insert(&mut txn, 0, content);
    txn.encode_state_as_update_v1(&StateVector::default())
}

async fn poll_until<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for condition"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

type ReadSinceGate = (String, Arc<Notify>, Arc<Notify>);

struct SpyYjsStore {
    inner: InMemoryYjsStore,
    metadata_batch_calls: AtomicUsize,
    read_since_calls: AtomicUsize,
    read_since_delta_calls: AtomicUsize,
    read_since_gate: Mutex<Option<ReadSinceGate>>,
    metadata_gate: Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
}

impl Default for SpyYjsStore {
    fn default() -> Self {
        Self {
            inner: InMemoryYjsStore::new(),
            metadata_batch_calls: AtomicUsize::new(0),
            read_since_calls: AtomicUsize::new(0),
            read_since_delta_calls: AtomicUsize::new(0),
            read_since_gate: Mutex::new(None),
            metadata_gate: Mutex::new(None),
        }
    }
}

impl SpyYjsStore {
    fn reset_counts(&self) {
        self.metadata_batch_calls.store(0, Ordering::SeqCst);
        self.read_since_calls.store(0, Ordering::SeqCst);
        self.read_since_delta_calls.store(0, Ordering::SeqCst);
    }

    fn metadata_batch_count(&self) -> usize {
        self.metadata_batch_calls.load(Ordering::SeqCst)
    }

    fn read_since_count(&self) -> usize {
        self.read_since_calls.load(Ordering::SeqCst)
    }

    fn delta_read_count(&self) -> usize {
        self.read_since_delta_calls.load(Ordering::SeqCst)
    }

    fn pause_read_since(&self, channel: &str) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.read_since_gate.lock().unwrap() =
            Some((channel.to_string(), Arc::clone(&entered), Arc::clone(&release)));
        (entered, release)
    }

    fn pause_metadata_batch(&self) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.metadata_gate.lock().unwrap() = Some((Arc::clone(&entered), Arc::clone(&release)));
        (entered, release)
    }
}

impl YjsStore for SpyYjsStore {
    fn migrate(&self) -> BoxFuture<'_, Result<(), YjsStoreError>> {
        self.inner.migrate()
    }

    fn load<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredYjsDoc>, YjsStoreError>> {
        self.inner.load(doc_name)
    }

    fn create_if_absent<'a>(
        &'a self,
        doc_name: &'a str,
        initial_state: &'a [u8],
    ) -> BoxFuture<'a, Result<StoredYjsDoc, YjsStoreError>> {
        self.inner.create_if_absent(doc_name, initial_state)
    }

    fn append_update<'a>(
        &'a self,
        doc_name: &'a str,
        update: &'a [u8],
    ) -> BoxFuture<'a, Result<(i64, String), YjsStoreError>> {
        self.inner.append_update(doc_name, update)
    }

    fn uncompacted_size<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<UncompactedSize, YjsStoreError>> {
        self.inner.uncompacted_size(doc_name)
    }

    fn compact<'a>(
        &'a self,
        doc_name: &'a str,
        snapshot: &'a [u8],
        through_seq: i64,
    ) -> BoxFuture<'a, Result<String, YjsStoreError>> {
        self.inner.compact(doc_name, snapshot, through_seq)
    }

    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
        self.inner.delete(doc_name)
    }

    fn metadata_batch<'a>(
        &'a self,
        doc_names: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<YjsDocMeta>, YjsStoreError>> {
        self.metadata_batch_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.metadata_gate.lock().unwrap().take();
        Box::pin(async move {
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            self.inner.metadata_batch(doc_names).await
        })
    }

    fn read_since<'a>(
        &'a self,
        doc_name: &'a str,
        generation: Option<&'a str>,
        since_seq: Option<i64>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<Option<YjsSyncRead>, YjsStoreError>> {
        self.read_since_calls.fetch_add(1, Ordering::SeqCst);
        let gate = {
            let mut guard = self.read_since_gate.lock().unwrap();
            if guard.as_ref().is_some_and(|(ch, _, _)| ch == doc_name) {
                guard.take()
            } else {
                None
            }
        };
        Box::pin(async move {
            if let Some((_, entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            let res = self
                .inner
                .read_since(doc_name, generation, since_seq, max_bytes)
                .await?;
            if matches!(
                res,
                Some(YjsSyncRead::Data {
                    is_full_snapshot: false,
                    ..
                }) | Some(YjsSyncRead::UpToDate { .. })
            ) {
                self.read_since_delta_calls.fetch_add(1, Ordering::SeqCst);
            }
            Ok(res)
        })
    }
}

struct DynamicAuthorizer {
    denied: RwLock<HashSet<(String, SliceId)>>,
    fail_with_error: AtomicBool,
    calls: Mutex<Vec<SliceId>>,
}

impl Default for DynamicAuthorizer {
    fn default() -> Self {
        Self {
            denied: RwLock::new(HashSet::new()),
            fail_with_error: AtomicBool::new(false),
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl DynamicAuthorizer {
    fn deny(&self, subject: &str, slice: &str) {
        self.denied
            .write()
            .unwrap()
            .insert((subject.to_string(), SliceId::new(slice)));
    }

    fn allow(&self, subject: &str, slice: &str) {
        self.denied
            .write()
            .unwrap()
            .remove(&(subject.to_string(), SliceId::new(slice)));
    }

    fn set_error(&self, enabled: bool) {
        self.fail_with_error.store(enabled, Ordering::SeqCst);
    }

    fn reset_calls(&self) {
        self.calls.lock().unwrap().clear();
    }

    fn call_count_for(&self, slice: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.0 == slice)
            .count()
    }
}

impl SliceAuthorizer for DynamicAuthorizer {
    fn authorize<'a>(
        &'a self,
        subject: &'a str,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<bool, AuthError>> {
        self.calls.lock().unwrap().push(slice.clone());
        Box::pin(async move {
            if self.fail_with_error.load(Ordering::SeqCst) {
                return Err(AuthError::AuthorizerFailed("db connection lost".into()));
            }
            let denied = self.denied.read().unwrap();
            Ok(!denied.contains(&(subject.to_string(), slice.clone())))
        })
    }
}

struct TestHarness {
    ws_url: String,
    http_base: String,
    auth: Arc<Hs256JwtAuth>,
    source: Arc<InMemorySourceAdapter>,
    _hub: Arc<AsyncSyncHub>,
    _yjs: Arc<YjsModule>,
    store: Arc<SpyYjsStore>,
    authorizer: Arc<DynamicAuthorizer>,
    _server: tokio::task::JoinHandle<()>,
}

impl TestHarness {
    async fn start(yjs_cfg: YjsConfig) -> Self {
        Self::start_with_mode(yjs_cfg, true, true).await
    }

    async fn start_capability_jwt(yjs_cfg: YjsConfig) -> Self {
        Self::start_with_mode(yjs_cfg, false, true).await
    }

    async fn start_without_yjs() -> Self {
        Self::start_with_mode(YjsConfig::default(), true, false).await
    }

    async fn start_with_mode(
        mut yjs_cfg: YjsConfig,
        with_authorizer: bool,
        with_yjs: bool,
    ) -> Self {
        if yjs_cfg.prefixes.is_empty() {
            yjs_cfg.prefixes = vec!["doc".into(), "canvas".into()];
        }
        let source = Arc::new(InMemorySourceAdapter::new(InMemoryOutbox::new()));
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::clone(&source) as Arc<dyn warpsync_protocol::AsyncChangeSource>,
            HubConfig::default(),
        ));
        let auth = Arc::new(Hs256JwtAuth::new("e2e-test-secret"));
        let store = Arc::new(SpyYjsStore::default());
        let yjs = Arc::new(YjsModule::new(yjs_cfg, Arc::clone(&store) as Arc<dyn YjsStore>));
        let authorizer = Arc::new(DynamicAuthorizer::default());

        let mut ch_cfg = ChannelHubConfig::default();
        ch_cfg.auth_aliases.insert("doc".into(), "item".into());
        ch_cfg.auth_aliases.insert("canvas".into(), "item".into());
        let mut ch_hub = ChannelHub::new(ch_cfg);
        if with_yjs {
            ch_hub
                .register_module(Arc::clone(&yjs) as Arc<dyn warpsync_channels::ChannelModule>)
                .unwrap();
        }
        let ch_hub = Arc::new(ch_hub);

        let mut builder = ServerBuilder::new(
            Arc::clone(&hub),
            Arc::clone(&auth) as Arc<dyn warpsync_server::TokenVerifier>,
            ServerConfig::default(),
        )
        .with_channels(Some(ch_hub));

        if with_yjs {
            builder = builder.with_yjs(Some(Arc::clone(&yjs)));
        }
        if with_authorizer {
            builder = builder.with_slice_authorizer(Some(Arc::clone(&authorizer) as Arc<dyn SliceAuthorizer>));
        }

        let router = builder.build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            ws_url: format!("ws://{addr}/sync/ws"),
            http_base: format!("http://{addr}"),
            auth,
            source,
            _hub: hub,
            _yjs: yjs,
            store,
            authorizer,
            _server: server,
        }
    }

    fn identity_token(&self, subject: &str) -> String {
        self.auth
            .sign_identity(subject, Duration::from_secs(600))
            .unwrap()
    }

    fn capability_token(&self, subject: &str, slices: &[&str]) -> String {
        let slice_ids: Vec<SliceId> = slices.iter().map(|s| SliceId::new(*s)).collect();
        self.auth
            .sign_for_duration(subject, &slice_ids, Duration::from_secs(600))
            .unwrap()
    }

    async fn revoke_http(&self, slice: &str, client_id: Option<&str>) {
        let client = reqwest::Client::new();
        let mut body = json!({ "slice": slice });
        if let Some(cid) = client_id {
            body["client_id"] = json!(cid);
        }
        let resp = client
            .post(format!("{}/internal/revoke", self.http_base))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success(), "revoke failed: {:?}", resp.status());
    }

    async fn seed_doc(&self, channel: &str, content: &str) -> String {
        let bytes = make_doc_state(100, content);
        self.store
            .create_if_absent(channel, &bytes)
            .await
            .unwrap()
            .generation
    }

    fn write_item_row(&self, slice: &str, id: &str, title: &str) {
        let mut row = RowMap::new();
        row.insert("id".into(), json!(id));
        row.insert("title".into(), json!(title));
        let mut outbox = self.source.write();
        let tx = outbox.begin_tx(SliceId::new(slice), None);
        outbox.commit_tx(
            tx,
            vec![RowOp::Upsert {
                table: "items".into(),
                id: id.into(),
                row,
            }],
        );
    }
}

#[tokio::test]
async fn e2e_cold_sync_warm_reconnect_zero_writes_delta_and_compaction_fallback() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.write_item_row("space:s1", "d1", "Doc One");

    // Seed two docs and append an incremental delta on doc:d1 so we can also test delta-only sync.
    let d1_doc = Doc::with_client_id(1);
    let d1_txt = d1_doc.get_or_insert_text("body");
    let seed1 = {
        let mut txn = d1_doc.transact_mut();
        d1_txt.insert(&mut txn, 0, "Alpha");
        txn.encode_update_v1()
    };
    let created1 = harness.store.create_if_absent("doc:d1", &seed1).await.unwrap();
    let gen1 = created1.generation.clone();
    let gen2 = harness.seed_doc("doc:d2", "Second Doc").await;

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    let token = harness.identity_token("u1");

    // 1. Cold sync_channels pulls both docs (and ignores doc:empty which has no yjs_documents row yet).
    {
        let mut cfg = WarpSyncClientConfig::new(&harness.ws_url, "c1");
        cfg.db_path = Some(db_path.clone());
        let client = WarpSyncClient::connect(
            cfg,
            simple_schema(),
            Arc::new(StaticTokenProvider::new(
                token.clone(),
                vec![SliceId::new("space:s1")],
            )),
        )
        .await
        .unwrap();
        client.wait_synced(Duration::from_secs(5)).await.unwrap();

        client
            .sync_channels(
                vec!["doc:d1".into(), "doc:d2".into(), "doc:empty".into()],
                Some(SliceId::new("space:s1")),
            )
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client.read_channel_cache("doc:d1").await.unwrap().is_some()
                && client.read_channel_cache("doc:d2").await.unwrap().is_some()
        })
        .await;

        let e1 = client.read_channel_cache("doc:d1").await.unwrap().unwrap();
        let e2 = client.read_channel_cache("doc:d2").await.unwrap().unwrap();
        assert_eq!(e1.generation, gen1);
        assert_eq!(decode_yjs_text(&e1.state), "Alpha");
        assert_eq!(e2.generation, gen2);
        assert_eq!(decode_yjs_text(&e2.state), "Second Doc");
        // Authorized but unstored doc is neither cached nor marked denied.
        assert_eq!(client.read_channel_cache("doc:empty").await.unwrap(), None);
        assert_eq!(harness.store.read_since_count(), 2);

        client.shutdown().await.unwrap();
    }

    // 2. Warm restart: sync_channels performs 0 pulls AND 0 SQLite writes on steady-state check.
    harness.store.reset_counts();
    {
        let mut cfg = WarpSyncClientConfig::new(&harness.ws_url, "c1");
        cfg.db_path = Some(db_path.clone());
        let client = WarpSyncClient::connect(
            cfg,
            simple_schema(),
            Arc::new(StaticTokenProvider::new(
                token.clone(),
                vec![SliceId::new("space:s1")],
            )),
        )
        .await
        .unwrap();
        client.wait_synced(Duration::from_secs(5)).await.unwrap();

        // Snapshot SQLite file data_version on an independent read connection to verify 0 write txns.
        let observer = warpsync_sqlite::rusqlite::Connection::open(&db_path).unwrap();
        let dv_before: i64 = observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();

        client
            .sync_channels(
                vec!["doc:d1".into(), "doc:d2".into()],
                Some(SliceId::new("space:s1")),
            )
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            harness.store.metadata_batch_count() >= 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(
            harness.store.read_since_count(),
            0,
            "warm steady-state check must trigger 0 ChannelSyncPulls"
        );
        let dv_after: i64 = observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            dv_after, dv_before,
            "warm steady-state check must execute 0 SQLite write transactions"
        );

        // 3. Delta-only fast path when doc:d1 advances by an uncompacted delta.
        let delta = {
            let mut txn = d1_doc.transact_mut();
            d1_txt.insert(&mut txn, 5, " Beta");
            txn.encode_update_v1()
        };
        let (seq2, _) = harness.store.append_update("doc:d1", &delta).await.unwrap();
        assert!(seq2 > 1);

        client
            .sync_channels(
                vec!["doc:d1".into(), "doc:d2".into()],
                Some(SliceId::new("space:s1")),
            )
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:d1")
                .await
                .unwrap()
                .is_some_and(|e| decode_yjs_text(&e.state) == "Alpha Beta")
        })
        .await;
        assert_eq!(harness.store.read_since_count(), 1);
        assert_eq!(harness.store.delta_read_count(), 1);

        // 4. Compaction past client's seq falls back cleanly to a full snapshot.
        let delta2 = {
            let mut txn = d1_doc.transact_mut();
            d1_txt.insert(&mut txn, 10, " Gamma");
            txn.encode_update_v1()
        };
        let (seq3, _) = harness.store.append_update("doc:d1", &delta2).await.unwrap();
        let delta3 = {
            let mut txn = d1_doc.transact_mut();
            d1_txt.insert(&mut txn, 16, " Delta");
            txn.encode_update_v1()
        };
        let (seq4, _) = harness.store.append_update("doc:d1", &delta3).await.unwrap();
        let compacted_snap = d1_doc
            .transact()
            .encode_state_as_update_v1(&StateVector::default());
        harness
            .store
            .compact("doc:d1", &compacted_snap, seq4)
            .await
            .unwrap();
        assert!(seq4 > seq3);

        harness.store.reset_counts();
        client
            .sync_channels(vec!["doc:d1".into()], Some(SliceId::new("space:s1")))
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:d1")
                .await
                .unwrap()
                .is_some_and(|e| decode_yjs_text(&e.state) == "Alpha Beta Gamma Delta")
        })
        .await;
        assert_eq!(harness.store.read_since_count(), 1);
        assert_eq!(
            harness.store.delta_read_count(),
            0,
            "compaction past client seq must fall back to full snapshot"
        );

        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn e2e_offline_edits_preserved_across_delta_and_snapshot_merges() {
    let harness = TestHarness::start(YjsConfig::default()).await;

    let base_doc = Doc::with_client_id(1);
    let base_txt = base_doc.get_or_insert_text("body");
    let base_state = {
        let mut txn = base_doc.transact_mut();
        base_txt.insert(&mut txn, 0, "Base");
        txn.encode_state_as_update_v1(&StateVector::default())
    };
    let created = harness
        .store
        .create_if_absent("doc:offline", &base_state)
        .await
        .unwrap();
    let gen = created.generation.clone();

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("offline_merge.sqlite");
    let token = harness.identity_token("u1");

    // 1. Cold pull base state.
    {
        let mut cfg = WarpSyncClientConfig::new(&harness.ws_url, "c-off");
        cfg.db_path = Some(db_path.clone());
        let client = WarpSyncClient::connect(
            cfg,
            simple_schema(),
            Arc::new(StaticTokenProvider::new(token.clone(), vec![])),
        )
        .await
        .unwrap();
        client
            .sync_channels(vec!["doc:offline".into()], Some(SliceId::new("space:s1")))
            .await
            .unwrap();
        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:offline")
                .await
                .unwrap()
                .is_some()
        })
        .await;

        // Simulate offline local edit saved directly into channel cache while disconnected.
        client.disconnect_sync().await.unwrap();
        let local_doc = Doc::with_client_id(2);
        {
            let mut txn = local_doc.transact_mut();
            txn.apply_update(Update::decode_v1(&base_state).unwrap())
                .unwrap();
        }
        let offline_state = {
            let txt = local_doc.get_or_insert_text("body");
            let mut txn = local_doc.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [offline-1]");
            txn.encode_state_as_update_v1(&StateVector::default())
        };
        client
            .write_channel_cache("doc:offline", &gen, offline_state)
            .await
            .unwrap();

        // Meanwhile server gets a remote delta.
        let remote_delta = {
            let mut txn = base_doc.transact_mut();
            let end = base_txt.len(&txn);
            base_txt.insert(&mut txn, end, " [remote-delta]");
            txn.encode_update_v1()
        };
        harness
            .store
            .append_update("doc:offline", &remote_delta)
            .await
            .unwrap();

        // Call sync_channels BEFORE reconnecting -> auto-runs upon connect_sync!
        client
            .sync_channels(vec!["doc:offline".into()], Some(SliceId::new("space:s1")))
            .await
            .unwrap();
        client
            .connect_sync(SyncSessionConfig::new(
                &harness.ws_url,
                "c-off",
                Arc::new(StaticTokenProvider::new(token.clone(), vec![])),
            ))
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:offline")
                .await
                .unwrap()
                .is_some_and(|e| decode_yjs_text(&e.state).contains("[remote-delta]"))
        })
        .await;
        let merged_delta_text =
            decode_yjs_text(&client.read_channel_cache("doc:offline").await.unwrap().unwrap().state);
        assert!(merged_delta_text.contains("Base"));
        assert!(merged_delta_text.contains("[offline-1]"));
        assert!(merged_delta_text.contains("[remote-delta]"));

        // Now add a second offline edit, advance & compact on server so pull uses FULL SNAPSHOT.
        client.disconnect_sync().await.unwrap();
        let after_delta = client
            .read_channel_cache("doc:offline")
            .await
            .unwrap()
            .unwrap()
            .state;
        let local_doc2 = Doc::with_client_id(3);
        {
            let mut txn = local_doc2.transact_mut();
            txn.apply_update(Update::decode_v1(&after_delta).unwrap())
                .unwrap();
        }
        let offline_state2 = {
            let txt = local_doc2.get_or_insert_text("body");
            let mut txn = local_doc2.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [offline-2]");
            txn.encode_state_as_update_v1(&StateVector::default())
        };
        client
            .write_channel_cache("doc:offline", &gen, offline_state2)
            .await
            .unwrap();

        let remote_delta2 = {
            let mut txn = base_doc.transact_mut();
            let end = base_txt.len(&txn);
            base_txt.insert(&mut txn, end, " [remote-snap]");
            txn.encode_update_v1()
        };
        let (seq_snap, _) = harness
            .store
            .append_update("doc:offline", &remote_delta2)
            .await
            .unwrap();
        let full_snap = base_doc
            .transact()
            .encode_state_as_update_v1(&StateVector::default());
        harness
            .store
            .compact("doc:offline", &full_snap, seq_snap + 10)
            .await
            .unwrap();

        client
            .connect_sync(SyncSessionConfig::new(
                &harness.ws_url,
                "c-off",
                Arc::new(StaticTokenProvider::new(token, vec![])),
            ))
            .await
            .unwrap();
        client
            .sync_channels(vec!["doc:offline".into()], Some(SliceId::new("space:s1")))
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:offline")
                .await
                .unwrap()
                .is_some_and(|e| decode_yjs_text(&e.state).contains("[remote-snap]"))
        })
        .await;
        let merged_snap_text =
            decode_yjs_text(&client.read_channel_cache("doc:offline").await.unwrap().unwrap().state);
        assert!(merged_snap_text.contains("Base"));
        assert!(merged_snap_text.contains("[offline-1]"));
        assert!(merged_snap_text.contains("[offline-2]"));
        assert!(merged_snap_text.contains("[remote-delta]"));
        assert!(merged_snap_text.contains("[remote-snap]"));

        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn e2e_sync_channels_while_offline_auto_runs_and_chunks_over_64() {
    let harness = TestHarness::start(YjsConfig::default()).await;

    // Seed 70 documents so client must chunk into 2 batches (64 + 6).
    let mut channels = Vec::with_capacity(70);
    for i in 0..70 {
        let ch = format!("doc:batch-{i}");
        harness.seed_doc(&ch, &format!("Body {i}")).await;
        channels.push(ch);
    }

    let client = WarpSyncClient::open_local(LocalClientConfig {
        schema: simple_schema(),
        ..LocalClientConfig::default()
    })
    .await
    .unwrap();

    // Call sync_channels BEFORE connect_sync (offline boot!).
    client
        .sync_channels(channels.clone(), Some(SliceId::new("space:bulk")))
        .await
        .unwrap();

    let token = harness.identity_token("u1");
    client
        .connect_sync(SyncSessionConfig::new(
            &harness.ws_url,
            "c-offline-boot",
            Arc::new(StaticTokenProvider::new(token, vec![])),
        ))
        .await
        .unwrap();

    poll_until(Duration::from_secs(10), || async {
        client
            .read_channel_cache("doc:batch-69")
            .await
            .unwrap()
            .is_some()
    })
    .await;

    assert!(
        harness.store.metadata_batch_count() >= 2,
        "70 channels should be checked across at least 2 batches (64 + 6)"
    );
    assert_eq!(
        decode_yjs_text(
            &client
                .read_channel_cache("doc:batch-0")
                .await
                .unwrap()
                .unwrap()
                .state
        ),
        "Body 0"
    );
    assert_eq!(
        decode_yjs_text(
            &client
                .read_channel_cache("doc:batch-69")
                .await
                .unwrap()
                .unwrap()
                .state
        ),
        "Body 69"
    );

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_denied_wiped_no_existence_oracle_and_regranted_access_recovers() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.seed_doc("doc:secret", "Top Secret v1").await;
    harness.seed_doc("doc:allowed", "Public Doc").await;

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("denied.sqlite");
    let token = harness.identity_token("u1");
    let mut cfg = WarpSyncClientConfig::new(&harness.ws_url, "c-deny");
    cfg.db_path = Some(db_path);

    let client = WarpSyncClient::connect(
        cfg,
        simple_schema(),
        Arc::new(StaticTokenProvider::new(token.clone(), vec![])),
    )
    .await
    .unwrap();

    // Sync doc:secret while authorized.
    client
        .sync_channels(
            vec!["doc:secret".into(), "doc:allowed".into()],
            Some(SliceId::new("space:s1")),
        )
        .await
        .unwrap();
    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:secret")
            .await
            .unwrap()
            .is_some()
            && client
                .read_channel_cache("doc:allowed")
                .await
                .unwrap()
                .is_some()
    })
    .await;

    // Now deny item:secret (auth alias for doc:secret) and call sync_channels again.
    harness.authorizer.deny("u1", "item:secret");
    harness.authorizer.deny("u1", "item:nonexistent");

    client
        .sync_channels(
            vec![
                "doc:secret".into(),
                "doc:nonexistent".into(),
                "other:not-yjs".into(),
                "doc:allowed".into(),
            ],
            Some(SliceId::new("space:s1")),
        )
        .await
        .unwrap();

    // doc:secret must be wiped from disk immediately upon denied reply!
    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:secret")
            .await
            .unwrap()
            .is_none()
    })
    .await;
    // doc:allowed remains intact.
    assert!(client
        .read_channel_cache("doc:allowed")
        .await
        .unwrap()
        .is_some());
    // Stale manual write to denied doc:secret is blocked while denied.
    client
        .write_channel_cache("doc:secret", "fake", b"resurrect")
        .await
        .unwrap();
    assert_eq!(client.read_channel_cache("doc:secret").await.unwrap(), None);

    // Verify wire-level zero existence oracle: denied existing doc and denied nonexistent doc
    // return identical `denied` entries without leaking metadata.
    let (mut ws, _) = tokio_tungstenite::connect_async(&harness.ws_url)
        .await
        .unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::Hello {
            token: token.clone(),
            client_id: "raw-oracle".into(),
            protocol_version: 4,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let _ready = ws.next().await.unwrap().unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 1,
            channels: vec![
                "doc:secret".into(),
                "doc:nonexistent".into(),
                "other:not-yjs".into(),
            ],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(raw_reply) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelSyncDigests");
    };
    let parsed = deserialize_server_frame(raw_reply.as_str()).unwrap();
    assert_eq!(
        parsed,
        ServerFrame::ChannelSyncDigests {
            request_id: 1,
            channels: vec![],
            denied: vec![
                "doc:secret".into(),
                "doc:nonexistent".into(),
                "other:not-yjs".into(),
            ],
        }
    );

    // Verify authorizer DB error returns ChannelError { code: "auth_error" } (never treated as denied!).
    harness.authorizer.set_error(true);
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 2,
            channels: vec!["doc:allowed".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(err_reply) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelError");
    };
    match deserialize_server_frame(err_reply.as_str()).unwrap() {
        ServerFrame::ChannelError { code, meta, .. } => {
            assert_eq!(code, "auth_error");
            assert_eq!(meta.unwrap()["request_id"], 2);
        }
        other => panic!("expected ChannelError auth_error, got {other:?}"),
    }
    harness.authorizer.set_error(false);
    drop(ws);

    // Re-grant access to item:secret in the SAME session (no reconnect!) and call sync_channels.
    harness.authorizer.allow("u1", "item:secret");
    client
        .sync_channels(vec!["doc:secret".into()], Some(SliceId::new("space:s1")))
        .await
        .unwrap();

    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:secret")
            .await
            .unwrap()
            .is_some_and(|e| decode_yjs_text(&e.state) == "Top Secret v1")
    })
    .await;

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_slice_revoked_and_evict_slice_preserve_multi_slice_shared_channels() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.seed_doc("doc:only-a", "Only A").await;
    harness.seed_doc("doc:shared", "Shared AB").await;
    harness.seed_doc("doc:only-b", "Only B").await;
    harness.seed_doc("doc:unowned", "Unowned").await;

    let token = harness.identity_token("u1");
    let client = WarpSyncClient::connect(
        WarpSyncClientConfig::new(&harness.ws_url, "c-multi"),
        simple_schema(),
        Arc::new(StaticTokenProvider::new(
            token,
            vec![SliceId::new("space:a"), SliceId::new("space:b")],
        )),
    )
    .await
    .unwrap();
    client.wait_synced(Duration::from_secs(5)).await.unwrap();

    // Sync space:a (only-a, shared), space:b (shared, only-b), and slice-less (unowned).
    client
        .sync_channels(
            vec!["doc:only-a".into(), "doc:shared".into()],
            Some(SliceId::new("space:a")),
        )
        .await
        .unwrap();
    client
        .sync_channels(
            vec!["doc:shared".into(), "doc:only-b".into()],
            Some(SliceId::new("space:b")),
        )
        .await
        .unwrap();
    client
        .sync_channels(vec!["doc:unowned".into()], None)
        .await
        .unwrap();

    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:only-a")
            .await
            .unwrap()
            .is_some()
            && client
                .read_channel_cache("doc:shared")
                .await
                .unwrap()
                .is_some()
            && client
                .read_channel_cache("doc:only-b")
                .await
                .unwrap()
                .is_some()
            && client
                .read_channel_cache("doc:unowned")
                .await
                .unwrap()
                .is_some()
    })
    .await;

    // 1. SliceRevoked(space:a) wipes doc:only-a, preserves doc:shared (still owned by space:b),
    //    doc:only-b, and doc:unowned.
    harness.revoke_http("space:a", None).await;
    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:only-a")
            .await
            .unwrap()
            .is_none()
    })
    .await;
    assert!(client
        .read_channel_cache("doc:shared")
        .await
        .unwrap()
        .is_some());
    assert!(client
        .read_channel_cache("doc:only-b")
        .await
        .unwrap()
        .is_some());
    assert!(client
        .read_channel_cache("doc:unowned")
        .await
        .unwrap()
        .is_some());

    // 2. evict_slice(space:b) now wipes BOTH doc:only-b and doc:shared, preserving doc:unowned.
    client.evict_slice(&SliceId::new("space:b")).await.unwrap();
    assert_eq!(client.read_channel_cache("doc:only-b").await.unwrap(), None);
    assert_eq!(client.read_channel_cache("doc:shared").await.unwrap(), None);
    assert!(client
        .read_channel_cache("doc:unowned")
        .await
        .unwrap()
        .is_some());

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_live_join_cancels_in_flight_background_pull_without_blocking_next_pull() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.seed_doc("doc:slow", "Slow Doc").await;
    harness.seed_doc("doc:next", "Next Doc").await;

    let (entered, release) = harness.store.pause_read_since("doc:slow");

    let token = harness.identity_token("u1");
    let client = WarpSyncClient::connect(
        WarpSyncClientConfig::new(&harness.ws_url, "c-join-cancel"),
        simple_schema(),
        Arc::new(StaticTokenProvider::new(token, vec![])),
    )
    .await
    .unwrap();

    client
        .sync_channels(
            vec!["doc:slow".into(), "doc:next".into()],
            Some(SliceId::new("space:s1")),
        )
        .await
        .unwrap();

    // Wait until doc:slow pull is paused in-flight on the server.
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("doc:slow read_since should start");

    // Open doc:slow live via join_channel -> cancels in-flight background pull immediately,
    // advancing the pull queue so doc:next finishes WITHOUT waiting for doc:slow!
    let (handle, mut events) = client.join_channel("doc:slow", None).unwrap();
    let joined = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(joined, ChannelEvent::Joined { ref channel, .. } if channel == "doc:slow"));

    // doc:next completes even while doc:slow's cancelled server pull is STILL paused!
    poll_until(Duration::from_secs(5), || async {
        client
            .read_channel_cache("doc:next")
            .await
            .unwrap()
            .is_some_and(|e| decode_yjs_text(&e.state) == "Next Doc")
    })
    .await;

    // Now release the cancelled server pull; the stale binary frame must be discarded (not written
    // while live channel is open).
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(client.read_channel_cache("doc:slow").await.unwrap(), None);

    handle.leave();
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_stale_request_id_epoch_race_guards_and_timeout_recovery() {
    // Part A: Epoch race guard when clear_channel_cache / evict_slice runs while check/pull is in flight.
    {
        let harness = TestHarness::start(YjsConfig::default()).await;
        harness.seed_doc("doc:race", "Race Body").await;
        let (entered, release) = harness.store.pause_read_since("doc:race");

        let token = harness.identity_token("u1");
        let client = WarpSyncClient::connect(
            WarpSyncClientConfig::new(&harness.ws_url, "c-epoch"),
            simple_schema(),
            Arc::new(StaticTokenProvider::new(token, vec![])),
        )
        .await
        .unwrap();

        client
            .sync_channels(vec!["doc:race".into()], Some(SliceId::new("space:race")))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("doc:race pull should enter read_since");

        // Evict space:race while pull is in flight, then release the pull -> stale bytes must NOT resurrect!
        client
            .evict_slice(&SliceId::new("space:race"))
            .await
            .unwrap();
        release.notify_one();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(client.read_channel_cache("doc:race").await.unwrap(), None);

        // Same test for clear_channel_cache while metadata_batch is in flight.
        let (m_entered, m_release) = harness.store.pause_metadata_batch();
        client
            .sync_channels(vec!["doc:race".into()], None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), m_entered.notified())
            .await
            .expect("metadata_batch should start");
        client.clear_channel_cache().await.unwrap();
        m_release.notify_one();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(client.read_channel_cache("doc:race").await.unwrap(), None);

        client.shutdown().await.unwrap();
    }

    // Part B: Stale request_id replies (both ChannelSyncDigests and ChannelSyncBinaryFrame and
    // ChannelError) are ignored cleanly without corrupting state.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload_bytes = make_doc_state(42, "Real Content");
        let payload_for_server = payload_bytes.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let (mut ws_tx, mut ws_rx) = ws.split();

            // Hello -> Ready
            let _ = ws_rx.next().await;
            let expires_at_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 600_000;
            ws_tx
                .send(Message::Text(
                    serde_json::to_string(&ServerFrame::Ready {
                        slices_granted: vec![],
                        expires_at_ms,
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();

            while let Some(Ok(Message::Text(txt))) = ws_rx.next().await {
                match serde_json::from_str::<ClientFrame>(txt.as_str()).unwrap() {
                    ClientFrame::ChannelSyncCheck {
                        request_id,
                        channels,
                    } => {
                        // Send a bogus stale ChannelSyncDigests with wrong request_id first,
                        // trying to deny doc:good! Must be ignored!
                        let stale_digests = ServerFrame::ChannelSyncDigests {
                            request_id: request_id + 999,
                            channels: vec![],
                            denied: channels.clone(),
                        };
                        ws_tx
                            .send(Message::Text(
                                serde_json::to_string(&stale_digests).unwrap().into(),
                            ))
                            .await
                            .unwrap();

                        // Send a bogus stale ChannelError with wrong request_id -> must be ignored!
                        let stale_err = ServerFrame::ChannelError {
                            channel: Some("doc:good".into()),
                            channel_id: None,
                            code: "forbidden".into(),
                            message: "stale".into(),
                            meta: Some(json!({ "request_id": request_id + 888 })),
                        };
                        ws_tx
                            .send(Message::Text(
                                serde_json::to_string(&stale_err).unwrap().into(),
                            ))
                            .await
                            .unwrap();

                        // Now send the real digest reply!
                        let real = ServerFrame::ChannelSyncDigests {
                            request_id,
                            channels: vec![warpsync_protocol::ChannelDigest {
                                channel: "doc:good".into(),
                                generation: "g1".into(),
                                seq: 2,
                                bytes: payload_for_server.len() as u64,
                            }],
                            denied: vec![],
                        };
                        ws_tx
                            .send(Message::Text(
                                serde_json::to_string(&real).unwrap().into(),
                            ))
                            .await
                            .unwrap();
                    }
                    ClientFrame::ChannelSyncPull {
                        request_id,
                        channel,
                        ..
                    } => {
                        // Send a stale binary frame with wrong request_id first -> must be ignored!
                        let stale_bin = ChannelSyncBinaryFrame {
                            request_id: request_id + 777,
                            seq: 99,
                            is_full_snapshot: true,
                            channel: channel.clone(),
                            generation: "wrong-gen".into(),
                            payload: make_doc_state(99, "POISON").into(),
                        }
                        .encode()
                        .unwrap();
                        ws_tx.send(Message::Binary(stale_bin)).await.unwrap();

                        // Now send real binary frame!
                        let real_bin = ChannelSyncBinaryFrame {
                            request_id,
                            seq: 2,
                            is_full_snapshot: true,
                            channel,
                            generation: "g1".into(),
                            payload: payload_for_server.clone().into(),
                        }
                        .encode()
                        .unwrap();
                        ws_tx.send(Message::Binary(real_bin)).await.unwrap();
                    }
                    _ => {}
                }
            }
        });

        let client = WarpSyncClient::connect(
            WarpSyncClientConfig::new(format!("ws://{addr}"), "c-stale"),
            simple_schema(),
            Arc::new(StaticTokenProvider::new("tok", vec![])),
        )
        .await
        .unwrap();

        client
            .sync_channels(vec!["doc:good".into()], Some(SliceId::new("space:s1")))
            .await
            .unwrap();

        poll_until(Duration::from_secs(5), || async {
            client
                .read_channel_cache("doc:good")
                .await
                .unwrap()
                .is_some()
        })
        .await;
        let entry = client.read_channel_cache("doc:good").await.unwrap().unwrap();
        assert_eq!(entry.generation, "g1");
        assert_eq!(decode_yjs_text(&entry.state), "Real Content");

        client.shutdown().await.unwrap();
        server.abort();
    }
}

#[tokio::test]
async fn e2e_check_and_pull_timeout_recovery() {
    // Synchronize deterministically on connection + server receipt before pausing/advancing
    // Tokio virtual time so real TCP/SQLite threads never race with `connect_timeout`.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ok_payload = make_doc_state(7, "Recovered After Timeout");
    let ok_payload_srv = ok_payload.clone();
    let check1_seen = Arc::new(Notify::new());
    let pull1_seen = Arc::new(Notify::new());
    let check1_seen_srv = Arc::clone(&check1_seen);
    let pull1_seen_srv = Arc::clone(&pull1_seen);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws.split();

        let _ = ws_rx.next().await;
        let expires_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000;
        ws_tx
            .send(Message::Text(
                serde_json::to_string(&ServerFrame::Ready {
                    slices_granted: vec![],
                    expires_at_ms,
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

        let mut check_count = 0usize;
        let mut pull_count = 0usize;
        while let Some(Ok(msg)) = ws_rx.next().await {
            match msg {
                Message::Ping(p) => {
                    let _ = ws_tx.send(Message::Pong(p)).await;
                }
                Message::Text(txt) => match serde_json::from_str::<ClientFrame>(txt.as_str()).unwrap()
                {
                    ClientFrame::ChannelSyncCheck {
                        request_id,
                        channels,
                    } => {
                        check_count += 1;
                        if check_count == 1 {
                            check1_seen_srv.notify_one();
                            // Stall check #1 forever to trigger 30s check timeout!
                            continue;
                        }
                        let digests = channels
                            .into_iter()
                            .map(|ch| warpsync_protocol::ChannelDigest {
                                channel: ch,
                                generation: "g1".into(),
                                seq: 1,
                                bytes: ok_payload_srv.len() as u64,
                            })
                            .collect();
                        ws_tx
                            .send(Message::Text(
                                serde_json::to_string(&ServerFrame::ChannelSyncDigests {
                                    request_id,
                                    channels: digests,
                                    denied: vec![],
                                })
                                .unwrap()
                                .into(),
                            ))
                            .await
                            .unwrap();
                    }
                    ClientFrame::ChannelSyncPull {
                        request_id,
                        channel,
                        ..
                    } => {
                        pull_count += 1;
                        if pull_count == 1 {
                            pull1_seen_srv.notify_one();
                            // Stall pull #1 forever to trigger 30s pull timeout!
                            continue;
                        }
                        let bin = ChannelSyncBinaryFrame {
                            request_id,
                            seq: 1,
                            is_full_snapshot: true,
                            channel,
                            generation: "g1".into(),
                            payload: ok_payload_srv.clone().into(),
                        }
                        .encode()
                        .unwrap();
                        ws_tx.send(Message::Binary(bin)).await.unwrap();
                    }
                    _ => {}
                },
                _ => {}
            }
        }
    });

    let mut cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "c-timeout");
    cfg.ping_interval = Duration::from_secs(300);
    let client = WarpSyncClient::connect(
        cfg,
        simple_schema(),
        Arc::new(StaticTokenProvider::new("tok", vec![])),
    )
    .await
    .unwrap();

    // Wait for connected status before queueing checks.
    poll_until(Duration::from_secs(5), || async {
        client.status().connected
    })
    .await;

    // Queue check #1 (slice:s1, stalls) and check #2 (slice:s2, returns doc:stall-pull + doc:ok).
    client
        .sync_channels(vec!["doc:stalled-check".into()], Some(SliceId::new("space:s1")))
        .await
        .unwrap();
    client
        .sync_channels(
            vec!["doc:stalled-pull".into(), "doc:ok".into()],
            Some(SliceId::new("space:s2")),
        )
        .await
        .unwrap();

    // Wait until server actually received check #1, then advance virtual clock past 30s timeout.
    tokio::time::timeout(Duration::from_secs(5), check1_seen.notified())
        .await
        .expect("server should receive check #1");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();

    // Wait until server actually received pull #1, then advance virtual clock past 30s timeout.
    tokio::time::timeout(Duration::from_secs(5), pull1_seen.notified())
        .await
        .expect("server should receive pull #1");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();

    poll_until(Duration::from_secs(5), || async {
        client.read_channel_cache("doc:ok").await.unwrap().is_some()
    })
    .await;

    let got = client
        .read_channel_cache("doc:ok")
        .await
        .unwrap()
        .expect("doc:ok should succeed after check and pull timeouts");
    assert_eq!(decode_yjs_text(&got.state), "Recovered After Timeout");

    client.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn e2e_capability_jwt_fail_closed_and_up_to_date_pull_and_protocol_validation() {
    let harness = TestHarness::start_capability_jwt(YjsConfig {
        prefixes: vec!["doc".into()],
        channel_sync_max_check_channels: 2,
        ..Default::default()
    })
    .await;
    let gen_alias = harness.seed_doc("doc:aliased", "Via Alias").await;
    let _gen_direct = harness.seed_doc("doc:direct", "Via Direct").await;
    let _gen_secret = harness.seed_doc("doc:secret", "Denied Secret").await;

    // Grant item:aliased (auth alias for doc:aliased), doc:direct (direct grant), and space:s1
    // (parent space grant alone MUST NOT grant doc:secret!).
    let token = harness.capability_token("u1", &["item:aliased", "doc:direct", "space:s1"]);
    let (mut ws, _) = tokio_tungstenite::connect_async(&harness.ws_url)
        .await
        .unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::Hello {
            token: token.clone(),
            client_id: "cap-client".into(),
            protocol_version: 4,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let _ready = ws.next().await.unwrap().unwrap();

    // 1. Check exceeding max_check_channels (2) returns invalid_request.
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 10,
            channels: vec!["doc:aliased".into(), "doc:direct".into(), "doc:secret".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(too_many) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelError");
    };
    match deserialize_server_frame(too_many.as_str()).unwrap() {
        ServerFrame::ChannelError { code, meta, .. } => {
            assert_eq!(code, "invalid_request");
            assert_eq!(meta.unwrap()["request_id"], 10);
        }
        other => panic!("expected invalid_request, got {other:?}"),
    }

    // 2. Empty check returns empty ChannelSyncDigests.
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 11,
            channels: vec![],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(empty_reply) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelSyncDigests");
    };
    assert_eq!(
        deserialize_server_frame(empty_reply.as_str()).unwrap(),
        ServerFrame::ChannelSyncDigests {
            request_id: 11,
            channels: vec![],
            denied: vec![],
        }
    );

    // 3. Capability-JWT check: doc:aliased allowed via item:aliased, doc:secret denied (fail-closed!).
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 12,
            channels: vec!["doc:aliased".into(), "doc:secret".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(cap_reply) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelSyncDigests");
    };
    match deserialize_server_frame(cap_reply.as_str()).unwrap() {
        ServerFrame::ChannelSyncDigests {
            request_id,
            channels,
            denied,
        } => {
            assert_eq!(request_id, 12);
            assert_eq!(channels.len(), 1);
            assert_eq!(channels[0].channel, "doc:aliased");
            assert_eq!(channels[0].generation, gen_alias);
            assert_eq!(denied, vec!["doc:secret".to_string()]);
        }
        other => panic!("expected ChannelSyncDigests, got {other:?}"),
    }

    // 4. Capability-JWT pull for doc:secret is forbidden (fail-closed!).
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncPull {
            request_id: 13,
            channel: "doc:secret".into(),
            generation: None,
            since_seq: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(pull_denied) = ws.next().await.unwrap().unwrap() else {
        panic!("expected text ChannelError");
    };
    match deserialize_server_frame(pull_denied.as_str()).unwrap() {
        ServerFrame::ChannelError { code, meta, .. } => {
            assert_eq!(code, "forbidden");
            assert_eq!(meta.unwrap()["request_id"], 13);
        }
        other => panic!("expected forbidden ChannelError, got {other:?}"),
    }

    // 5. UpToDate pull for doc:aliased sends ChannelSyncBinaryFrame with is_full_snapshot=false
    //    and empty payload!
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncPull {
            request_id: 14,
            channel: "doc:aliased".into(),
            generation: Some(gen_alias.clone()),
            since_seq: Some(1),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Binary(up_to_date_raw) = ws.next().await.unwrap().unwrap() else {
        panic!("expected binary ChannelSyncBinaryFrame for UpToDate");
    };
    assert!(is_channel_sync_binary_frame(&up_to_date_raw));
    let up_to_date = ChannelSyncBinaryFrame::decode(up_to_date_raw).unwrap();
    assert_eq!(up_to_date.request_id, 14);
    assert_eq!(up_to_date.channel, "doc:aliased");
    assert_eq!(up_to_date.generation, gen_alias);
    assert_eq!(up_to_date.seq, 1);
    assert!(!up_to_date.is_full_snapshot);
    assert!(up_to_date.payload.is_empty());

    // 6. Legacy Subscribe carrying unknown `sync_channels: true` still syncs relational slices!
    harness.write_item_row("space:s1", "item-1", "Compat Row");
    let legacy_sub = r#"{"type":"subscribe","slices":[{"slice":"space:s1","sync_channels":true}]}"#;
    ws.send(Message::Text(legacy_sub.into())).await.unwrap();
    let mut saw_caught_up = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Some(Ok(Message::Text(t))) =
            tokio::time::timeout(Duration::from_secs(1), ws.next())
                .await
                .unwrap()
        {
            if matches!(
                deserialize_server_frame(t.as_str()).unwrap(),
                ServerFrame::CaughtUp { ref slice, .. } if slice == &SliceId::new("space:s1")
            ) {
                saw_caught_up = true;
                break;
            }
        }
    }
    assert!(
        saw_caught_up,
        "Subscribe with legacy sync_channels field must sync relational slice cleanly"
    );
    drop(ws);

    // 7. Protocol v3 client sending ChannelSyncCheck gets unsupported_protocol cleanly.
    let (mut ws3, _) = tokio_tungstenite::connect_async(&harness.ws_url)
        .await
        .unwrap();
    ws3.send(Message::Text(
        serde_json::to_string(&ClientFrame::Hello {
            token,
            client_id: "v3-client".into(),
            protocol_version: 3,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let _ready3 = ws3.next().await.unwrap().unwrap();
    ws3.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 21,
            channels: vec!["doc:aliased".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(v3_err) = ws3.next().await.unwrap().unwrap() else {
        panic!("expected ChannelError");
    };
    match deserialize_server_frame(v3_err.as_str()).unwrap() {
        ServerFrame::ChannelError { code, meta, .. } => {
            assert_eq!(code, "unsupported_protocol");
            assert_eq!(meta.unwrap()["request_id"], 21);
        }
        other => panic!("expected unsupported_protocol, got {other:?}"),
    }
    drop(ws3);

    // 8. Server with Yjs disabled replies channels_disabled with meta.request_id.
    let no_yjs = TestHarness::start_without_yjs().await;
    let tok_no_yjs = no_yjs.identity_token("u1");
    let (mut ws_no_yjs, _) = tokio_tungstenite::connect_async(&no_yjs.ws_url)
        .await
        .unwrap();
    ws_no_yjs
        .send(Message::Text(
            serde_json::to_string(&ClientFrame::Hello {
                token: tok_no_yjs,
                client_id: "no-yjs".into(),
                protocol_version: 4,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    let _ = ws_no_yjs.next().await.unwrap().unwrap();
    ws_no_yjs
        .send(Message::Text(
            serde_json::to_string(&ClientFrame::ChannelSyncCheck {
                request_id: 31,
                channels: vec!["doc:a".into()],
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    let Message::Text(dis_reply) = ws_no_yjs.next().await.unwrap().unwrap() else {
        panic!("expected ChannelError");
    };
    match deserialize_server_frame(dis_reply.as_str()).unwrap() {
        ServerFrame::ChannelError { code, meta, .. } => {
            assert_eq!(code, "channels_disabled");
            assert_eq!(meta.unwrap()["request_id"], 31);
        }
        other => panic!("expected channels_disabled, got {other:?}"),
    }
}

#[tokio::test]
async fn e2e_check_revocation_epoch_recheck_and_rate_limit() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.seed_doc("doc:r1", "Revoked Mid Check").await;
    harness.seed_doc("doc:r2", "Still Allowed").await;

    let token = harness.identity_token("u1");
    let (mut ws, _) = tokio_tungstenite::connect_async(&harness.ws_url)
        .await
        .unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::Hello {
            token,
            client_id: "c-check-race".into(),
            protocol_version: 4,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let _ready = ws.next().await.unwrap().unwrap();

    // Pause metadata_batch, revoke item:r1 mid-check, then release -> doc:r1 MUST be moved to
    // `denied` by the revocation_epoch fail-closed re-authorization!
    let (entered, release) = harness.store.pause_metadata_batch();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 1,
            channels: vec!["doc:r1".into(), "doc:r2".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("metadata_batch should pause");

    harness.authorizer.deny("u1", "item:r1");
    harness.revoke_http("item:r1", None).await;
    release.notify_one();

    // Drain frames until ChannelSyncDigests (request_id == 1).
    let mut got_digests = None;
    for _ in 0..4 {
        let Message::Text(raw) = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        else {
            continue;
        };
        if let ServerFrame::ChannelSyncDigests {
            request_id: 1,
            channels,
            denied,
        } = deserialize_server_frame(raw.as_str()).unwrap()
        {
            got_digests = Some((channels, denied));
            break;
        }
    }
    let (channels, denied) = got_digests.expect("expected ChannelSyncDigests for request_id 1");
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].channel, "doc:r2");
    assert_eq!(denied, vec!["doc:r1".to_string()]);
}

#[tokio::test]
async fn e2e_sync_over_256_channels_backpressure_zero_drops() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    let total = 300usize;
    let mut channels = Vec::with_capacity(total);
    for i in 0..total {
        let ch = format!("doc:bulk-{i:03}");
        harness.seed_doc(&ch, &format!("Bulk {i}")).await;
        channels.push(ch);
    }

    let tmp = TempDir::new().unwrap();
    let db = tmp.path().join("bulk300.db");
    let token = harness.identity_token("u1");

    let mut cfg = WarpSyncClientConfig::new(&harness.ws_url, "c-bulk300");
    cfg.db_path = Some(db);
    let client = WarpSyncClient::connect(
        cfg,
        simple_schema(),
        Arc::new(StaticTokenProvider::new(token, vec![])),
    )
    .await
    .unwrap();

    client
        .sync_channels(channels.clone(), Some(SliceId::new("space:bulk")))
        .await
        .unwrap();

    // Wait for the last channel (and every single one of the 300 channels) to arrive without drops.
    poll_until(Duration::from_secs(20), || async {
        for ch in &channels {
            if client.read_channel_cache(ch).await.unwrap().is_none() {
                return false;
            }
        }
        true
    })
    .await;

    for (i, ch) in channels.iter().enumerate() {
        let rec = client.read_channel_cache(ch).await.unwrap().unwrap();
        assert_eq!(decode_yjs_text(&rec.state), format!("Bulk {i}"));
    }

    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn e2e_check_deduplicates_aliased_auth_slices_and_validates_channel_names() {
    let harness = TestHarness::start(YjsConfig::default()).await;
    harness.seed_doc("doc:shared", "Doc Side").await;
    harness.seed_doc("canvas:shared", "Canvas Side").await;

    let token = harness.identity_token("u1");
    let (mut ws, _) = tokio_tungstenite::connect_async(&harness.ws_url)
        .await
        .unwrap();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::Hello {
            token,
            client_id: "c-dedup".into(),
            protocol_version: 4,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let _ready = ws.next().await.unwrap().unwrap();

    // 1. Both doc:shared and canvas:shared alias to item:shared -> authorizer must be called ONCE!
    harness.authorizer.reset_calls();
    ws.send(Message::Text(
        serde_json::to_string(&ClientFrame::ChannelSyncCheck {
            request_id: 1,
            channels: vec!["doc:shared".into(), "canvas:shared".into()],
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let Message::Text(reply) = ws.next().await.unwrap().unwrap() else {
        panic!("expected ChannelSyncDigests");
    };
    match deserialize_server_frame(reply.as_str()).unwrap() {
        ServerFrame::ChannelSyncDigests {
            request_id: 1,
            channels,
            denied,
        } => {
            assert_eq!(channels.len(), 2);
            assert!(denied.is_empty());
        }
        other => panic!("expected ChannelSyncDigests, got {other:?}"),
    }
    assert_eq!(
        harness.authorizer.call_count_for("item:shared"),
        1,
        "aliased channels mapping to the same auth_slice must share one authorize() call"
    );

    // 2. Empty and >1024-byte channel names rejected upfront with invalid_request on Check & Pull.
    let huge = format!("doc:{}", "x".repeat(1025));
    for (req_id, frame) in [
        (
            2,
            ClientFrame::ChannelSyncCheck {
                request_id: 2,
                channels: vec!["".into()],
            },
        ),
        (
            3,
            ClientFrame::ChannelSyncCheck {
                request_id: 3,
                channels: vec![huge.clone()],
            },
        ),
        (
            4,
            ClientFrame::ChannelSyncPull {
                request_id: 4,
                channel: "".into(),
                generation: None,
                since_seq: None,
            },
        ),
        (
            5,
            ClientFrame::ChannelSyncPull {
                request_id: 5,
                channel: huge,
                generation: None,
                since_seq: None,
            },
        ),
    ] {
        ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into()))
            .await
            .unwrap();
        let Message::Text(err_raw) = ws.next().await.unwrap().unwrap() else {
            panic!("expected invalid_request ChannelError for req_id {req_id}");
        };
        match deserialize_server_frame(err_raw.as_str()).unwrap() {
            ServerFrame::ChannelError { code, meta, .. } => {
                assert_eq!(code, "invalid_request");
                assert_eq!(meta.unwrap()["request_id"], req_id);
            }
            other => panic!("expected invalid_request for req_id {req_id}, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn e2e_rate_limited_check_and_pull_retry_with_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ok_payload = make_doc_state(11, "Recovered After Rate Limit");
    let ok_payload_srv = ok_payload.clone();
    let check_attempts = Arc::new(AtomicUsize::new(0));
    let pull_attempts = Arc::new(AtomicUsize::new(0));
    let check_attempts_srv = Arc::clone(&check_attempts);
    let pull_attempts_srv = Arc::clone(&pull_attempts);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws.split();
        let _ = ws_rx.next().await;

        let expires_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000;
        ws_tx
            .send(Message::Text(
                serde_json::to_string(&ServerFrame::Ready {
                    slices_granted: vec![],
                    expires_at_ms,
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

        while let Some(Ok(msg)) = ws_rx.next().await {
            if let Message::Text(txt) = msg {
                match serde_json::from_str::<ClientFrame>(txt.as_str()).unwrap() {
                    ClientFrame::ChannelSyncCheck {
                        request_id,
                        channels,
                    } => {
                        let n = check_attempts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            ws_tx
                                .send(Message::Text(
                                    serde_json::to_string(&ServerFrame::ChannelError {
                                        channel: None,
                                        channel_id: None,
                                        code: "rate_limited".into(),
                                        message: "slow down".into(),
                                        meta: Some(json!({ "request_id": request_id })),
                                    })
                                    .unwrap()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                            continue;
                        }
                        let digests = channels
                            .into_iter()
                            .map(|ch| warpsync_protocol::ChannelDigest {
                                channel: ch,
                                generation: "g1".into(),
                                seq: 1,
                                bytes: ok_payload_srv.len() as u64,
                            })
                            .collect();
                        ws_tx
                            .send(Message::Text(
                                serde_json::to_string(&ServerFrame::ChannelSyncDigests {
                                    request_id,
                                    channels: digests,
                                    denied: vec![],
                                })
                                .unwrap()
                                .into(),
                            ))
                            .await
                            .unwrap();
                    }
                    ClientFrame::ChannelSyncPull {
                        request_id,
                        channel,
                        ..
                    } => {
                        let n = pull_attempts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            ws_tx
                                .send(Message::Text(
                                    serde_json::to_string(&ServerFrame::ChannelError {
                                        channel: Some(channel),
                                        channel_id: None,
                                        code: "rate_limited".into(),
                                        message: "pull rate limited".into(),
                                        meta: Some(json!({ "request_id": request_id })),
                                    })
                                    .unwrap()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                            continue;
                        }
                        let bin = ChannelSyncBinaryFrame {
                            request_id,
                            seq: 1,
                            is_full_snapshot: true,
                            channel,
                            generation: "g1".into(),
                            payload: ok_payload_srv.clone().into(),
                        }
                        .encode()
                        .unwrap();
                        ws_tx.send(Message::Binary(bin)).await.unwrap();
                    }
                    _ => {}
                }
            }
        }
    });

    let cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "c-ratelimit");
    let client = WarpSyncClient::connect(
        cfg,
        simple_schema(),
        Arc::new(StaticTokenProvider::new("tok", vec![])),
    )
    .await
    .unwrap();

    client
        .sync_channels(vec!["doc:rl".into()], Some(SliceId::new("space:rl")))
        .await
        .unwrap();

    poll_until(Duration::from_secs(5), || async {
        client.read_channel_cache("doc:rl").await.unwrap().is_some()
    })
    .await;

    let got = client.read_channel_cache("doc:rl").await.unwrap().unwrap();
    assert_eq!(decode_yjs_text(&got.state), "Recovered After Rate Limit");
    assert_eq!(check_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(pull_attempts.load(Ordering::SeqCst), 2);

    client.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn e2e_channel_revoked_mid_check_stays_revoked_and_regranted_empty_doc_clears_tombstone() {
    // Part A (H2-client): ChannelRevoked arriving while a ChannelSyncCheck is in flight MUST NOT
    // be un-revoked when the stale ChannelSyncDigests for that earlier check arrives.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let pull_seen = Arc::new(AtomicBool::new(false));
        let pull_seen_srv = Arc::clone(&pull_seen);
        let payload = make_doc_state(9, "Should Not Resurrect");
        let payload_srv = payload.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let (mut ws_tx, mut ws_rx) = ws.split();
            let _ = ws_rx.next().await;

            let expires_at_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 3_600_000;
            ws_tx
                .send(Message::Text(
                    serde_json::to_string(&ServerFrame::Ready {
                        slices_granted: vec![],
                        expires_at_ms,
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();

            while let Some(Ok(msg)) = ws_rx.next().await {
                if let Message::Text(txt) = msg {
                    match serde_json::from_str::<ClientFrame>(txt.as_str()).unwrap() {
                        ClientFrame::ChannelSyncCheck { request_id, .. } => {
                            // Send ChannelRevoked BEFORE the stale ChannelSyncDigests reply
                            // (simulating delete_doc racing with an in-flight check).
                            ws_tx
                                .send(Message::Text(
                                    serde_json::to_string(&ServerFrame::ChannelRevoked {
                                        channel: "doc:race-del".into(),
                                        channel_id: 0,
                                        reason: Some("deleted".into()),
                                    })
                                    .unwrap()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                            ws_tx
                                .send(Message::Text(
                                    serde_json::to_string(&ServerFrame::ChannelSyncDigests {
                                        request_id,
                                        channels: vec![warpsync_protocol::ChannelDigest {
                                            channel: "doc:race-del".into(),
                                            generation: "g1".into(),
                                            seq: 1,
                                            bytes: payload_srv.len() as u64,
                                        }],
                                        denied: vec![],
                                    })
                                    .unwrap()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                        }
                        ClientFrame::ChannelSyncPull { .. } => {
                            pull_seen_srv.store(true, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                }
            }
        });

        let cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "c-rev-race");
        let client = WarpSyncClient::connect(
            cfg,
            simple_schema(),
            Arc::new(StaticTokenProvider::new("tok", vec![])),
        )
        .await
        .unwrap();

        client
            .sync_channels(vec!["doc:race-del".into()], None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(
            !pull_seen.load(Ordering::SeqCst),
            "stale ChannelSyncDigests must not clear ChannelRevoked or trigger a pull"
        );
        // Tombstone must still be intact, blocking local writes to the deleted/revoked channel.
        client
            .write_channel_cache("doc:race-del", "g1", payload)
            .await
            .unwrap();
        assert!(
            client.read_channel_cache("doc:race-del").await.unwrap().is_none(),
            "revoked tombstone must remain intact after stale ChannelSyncDigests"
        );

        client.shutdown().await.unwrap();
        server.abort();
    }

    // Part B (M4): A previously denied channel with NO persisted Postgres row yet must have its
    // `revoked_channels` tombstone cleared once access is re-granted and `sync_channels` confirms
    // it is no longer in `denied`.
    {
        let harness = TestHarness::start(YjsConfig::default()).await;
        // Notice: `doc:empty-regrant` is intentionally NOT seeded in Postgres!
        harness.authorizer.deny("u1", "item:empty-regrant");

        let token = harness.identity_token("u1");
        let cfg = WarpSyncClientConfig::new(&harness.ws_url, "c-empty-regrant");
        let client = WarpSyncClient::connect(
            cfg,
            simple_schema(),
            Arc::new(StaticTokenProvider::new(token, vec![])),
        )
        .await
        .unwrap();

        // First sync -> server returns denied: ["doc:empty-regrant"], setting tombstone.
        client
            .sync_channels(vec!["doc:empty-regrant".into()], None)
            .await
            .unwrap();
        poll_until(Duration::from_secs(5), || async {
            client
                .write_channel_cache("doc:empty-regrant", "g1", make_doc_state(1, "Blocked"))
                .await
                .unwrap();
            client
                .read_channel_cache("doc:empty-regrant")
                .await
                .unwrap()
                .is_none()
        })
        .await;

        // Re-grant access while the doc STILL has no row in Postgres.
        harness.authorizer.allow("u1", "item:empty-regrant");
        client
            .sync_channels(vec!["doc:empty-regrant".into()], None)
            .await
            .unwrap();

        // Tombstone should now be cleared so local cache writes/reads succeed immediately!
        poll_until(Duration::from_secs(5), || async {
            client
                .write_channel_cache("doc:empty-regrant", "g1", make_doc_state(1, "Allowed Now"))
                .await
                .unwrap();
            client
                .read_channel_cache("doc:empty-regrant")
                .await
                .unwrap()
                .is_some()
        })
        .await;

        let got = client
            .read_channel_cache("doc:empty-regrant")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decode_yjs_text(&got.state), "Allowed Now");
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn e2e_retry_check_maturing_under_backpressure_does_not_starve_pulls() {
    // Regression test: when `retry_check` matures while `!has_headroom` (pending pulls > 192),
    // the coordinator must disarm `next_deadline()` into `ready_retry_check` so the biased
    // `select!` loop never spins or starves `ws_rx.next()`. Pulls must continue draining and
    // `ready_retry_check` must fire automatically once headroom reopens.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let fill_payload = make_doc_state(21, "Fill");
    let target_payload = make_doc_state(22, "Retried After Headroom");
    let fill_payload_srv = fill_payload.clone();
    let target_payload_srv = target_payload.clone();
    let batch2_attempts = Arc::new(AtomicUsize::new(0));
    let batch2_attempts_srv = Arc::clone(&batch2_attempts);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut ws_tx, mut ws_rx) = ws.split();
        let _ = ws_rx.next().await;

        let expires_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 3_600_000;
        ws_tx
            .send(Message::Text(
                serde_json::to_string(&ServerFrame::Ready {
                    slices_granted: vec![],
                    expires_at_ms,
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

        let mut pull_count = 0usize;
        while let Some(Ok(msg)) = ws_rx.next().await {
            if let Message::Text(txt) = msg {
                match serde_json::from_str::<ClientFrame>(txt.as_str()).unwrap() {
                    ClientFrame::ChannelSyncCheck {
                        request_id,
                        channels,
                    } => {
                        if channels.iter().any(|c| c == "doc:seed-fill") {
                            // Reply with 200 digests so once `DigestEvaluated` finishes,
                            // `pending_pull_len == 199` (`199 + 64 = 263 > 256` -> `!has_headroom`).
                            let digests = (0..200)
                                .map(|i| warpsync_protocol::ChannelDigest {
                                    channel: format!("doc:fill-{i:03}"),
                                    generation: "g1".into(),
                                    seq: 1,
                                    bytes: fill_payload_srv.len() as u64,
                                })
                                .collect();
                            ws_tx
                                .send(Message::Text(
                                    serde_json::to_string(&ServerFrame::ChannelSyncDigests {
                                        request_id,
                                        channels: digests,
                                        denied: vec![],
                                    })
                                    .unwrap()
                                    .into(),
                                ))
                                .await
                                .unwrap();
                        } else {
                            // Batch 2 (`doc:after-backpressure`): sent immediately while batch 1's
                            // `DigestEvaluated` is running. Reply `rate_limited` on attempt 1 so
                            // `retry_check` (~250ms) matures while `pending_pull_len == 199`.
                            let attempt = batch2_attempts_srv.fetch_add(1, Ordering::SeqCst) + 1;
                            if attempt == 1 {
                                ws_tx
                                    .send(Message::Text(
                                        serde_json::to_string(&ServerFrame::ChannelError {
                                            channel: None,
                                            channel_id: None,
                                            code: "rate_limited".into(),
                                            message: "try again later".into(),
                                            meta: Some(json!({ "request_id": request_id })),
                                        })
                                        .unwrap()
                                        .into(),
                                    ))
                                    .await
                                    .unwrap();
                            } else {
                                ws_tx
                                    .send(Message::Text(
                                        serde_json::to_string(&ServerFrame::ChannelSyncDigests {
                                            request_id,
                                            channels: vec![warpsync_protocol::ChannelDigest {
                                                channel: "doc:after-backpressure".into(),
                                                generation: "g1".into(),
                                                seq: 1,
                                                bytes: target_payload_srv.len() as u64,
                                            }],
                                            denied: vec![],
                                        })
                                        .unwrap()
                                        .into(),
                                    ))
                                    .await
                                    .unwrap();
                            }
                        }
                    }
                    ClientFrame::ChannelSyncPull {
                        request_id,
                        channel,
                        ..
                    } => {
                        pull_count += 1;
                        if pull_count == 1 {
                            // Hold pull #1 past the ~250-312ms retry_check backoff so `retry_check`
                            // is guaranteed to mature while `!has_headroom` (`pending == 199`).
                            tokio::time::sleep(Duration::from_millis(450)).await;
                        }
                        let payload = if channel == "doc:after-backpressure" {
                            target_payload_srv.clone()
                        } else {
                            fill_payload_srv.clone()
                        };
                        let bin = ChannelSyncBinaryFrame {
                            request_id,
                            seq: 1,
                            is_full_snapshot: true,
                            channel,
                            generation: "g1".into(),
                            payload: payload.into(),
                        }
                        .encode()
                        .unwrap();
                        ws_tx.send(Message::Binary(bin)).await.unwrap();
                    }
                    _ => {}
                }
            }
        }
    });

    let cfg = WarpSyncClientConfig::new(format!("ws://{addr}"), "c-spin-guard");
    let client = WarpSyncClient::connect(
        cfg,
        simple_schema(),
        Arc::new(StaticTokenProvider::new("tok", vec![])),
    )
    .await
    .unwrap();

    // Queue batch 1 (triggers 200 fill pulls) and batch 2 (hits rate_limited -> matures under
    // `!has_headroom` while pull #1 is held for 450ms).
    client
        .sync_channels(vec!["doc:seed-fill".into()], Some(SliceId::new("space:s1")))
        .await
        .unwrap();
    client
        .sync_channels(
            vec!["doc:after-backpressure".into()],
            Some(SliceId::new("space:s2")),
        )
        .await
        .unwrap();

    // Must complete promptly without starving ws_rx or deadlocking.
    poll_until(Duration::from_secs(10), || async {
        client
            .read_channel_cache("doc:after-backpressure")
            .await
            .unwrap()
            .is_some()
    })
    .await;

    let got = client
        .read_channel_cache("doc:after-backpressure")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_yjs_text(&got.state), "Retried After Headroom");
    assert_eq!(batch2_attempts.load(Ordering::SeqCst), 2);

    client.shutdown().await.unwrap();
    server.abort();
}

use crate::channel_sync::{
    effective_max_synced_channel_bytes, merge_channel_sync_payload, ChannelSyncCoordinator,
    MergeOutcome, PendingChannelSyncQueue, PendingPull, DEFAULT_MAX_SYNCED_CHANNEL_BYTES,
    MAX_CHANNEL_SYNC_CHECK_BATCH, MAX_PENDING_CHANNEL_SYNC_PULLS,
};
use crate::error::ClientError;
use crate::send_queue::{Begin, Gate, MutationOutcome, SendQueue};
use crate::status::{ConnectionState, SyncStatus};
use crate::token::TokenProvider;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{
    mpsc, oneshot, watch, Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore,
};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use warpsync_protocol::{
    deserialize_server_frame, encode_channel_frame, is_channel_sync_binary_frame,
    BinaryChannelFrame, ChannelDigest, ChannelId, ChannelSyncBinaryFrame, ClientFrame, Cursor,
    RequestId, RowKey, RowMap, RowOp, ServerFrame, SliceId, SliceSubscription, PROTOCOL_VERSION,
};
use warpsync_sqlite::rusqlite::Connection as SqliteConnection;
use warpsync_sqlite::{
    open_readonly_connection, query_raw_on_conn, query_rows_on_conn, query_rows_sql_on_conn,
    read_channel_cache_on_conn, ChannelCacheEntry, ChannelCacheRecord, ChannelCacheVersion,
    LocalWriteResult, OutgoingMutation, PendingMutation, RawQueryResult, ReactiveSqliteClient,
    SchemaDef, SchemaDiffReport, SqlValue, SqliteClientStore, SubscriptionId,
    SyncedChannelCacheWrite, TableChangeEvent, TableSubscriptionId, DEFAULT_CHANNEL_CACHE_MAX_BYTES,
};

/// Maximum number of per-slice epoch entries tracked before rolling over via `bump_global()`.
const MAX_TRACKED_SLICE_EPOCHS: usize = 1_024;

/// Monotonic epochs preventing stale background channel-sync workers from resurrecting data
/// after `clear_channel_cache`, session disconnect, `evict_slice`, `Unsubscribe`, or `SliceRevoked`.
#[derive(Default)]
struct ChannelSyncEpochs {
    global: AtomicU64,
    per_slice: StdMutex<HashMap<SliceId, u64>>,
}

impl ChannelSyncEpochs {
    fn snapshot(&self, slice: &SliceId) -> (u64, u64) {
        let guard = self.per_slice.lock().unwrap_or_else(|p| p.into_inner());
        let g = self.global.load(Ordering::Acquire);
        let s = guard.get(slice).copied().unwrap_or(0);
        (g, s)
    }

    fn snapshot_opt(&self, slice: Option<&SliceId>) -> (u64, u64) {
        match slice {
            Some(s) => self.snapshot(s),
            None => (self.global.load(Ordering::Acquire), 0),
        }
    }

    fn matches(&self, slice: &SliceId, expected_global: u64, expected_slice: u64) -> bool {
        let guard = self.per_slice.lock().unwrap_or_else(|p| p.into_inner());
        if self.global.load(Ordering::Acquire) != expected_global {
            return false;
        }
        let current_slice = guard.get(slice).copied().unwrap_or(0);
        current_slice == expected_slice
    }

    fn matches_opt(
        &self,
        slice: Option<&SliceId>,
        expected_global: u64,
        expected_slice: u64,
    ) -> bool {
        match slice {
            Some(s) => self.matches(s, expected_global, expected_slice),
            None => self.global.load(Ordering::Acquire) == expected_global,
        }
    }

    fn bump_global(&self) {
        self.global.fetch_add(1, Ordering::AcqRel);
    }

    fn bump_slice(&self, slice: &SliceId) {
        let mut guard = self.per_slice.lock().unwrap_or_else(|p| p.into_inner());
        if !guard.contains_key(slice) && guard.len() >= MAX_TRACKED_SLICE_EPOCHS {
            self.bump_global();
            guard.clear();
        }
        let entry = guard.entry(slice.clone()).or_insert(0);
        *entry = entry.wrapping_add(1);
    }
}

/// Tracks active-session revoked channels while separating slice-scoped revocations (cleared when
/// the slice is re-granted/re-subscribed) from direct channel revocations/denials (cleared on
/// `ChannelJoined`, reconnect, or a newer authoritative `ChannelSyncDigests` confirmation).
#[derive(Default)]
struct RevokedChannelsState {
    revocation_seq: u64,
    channels: HashSet<String>,
    channel_revoked_at: HashMap<String, u64>,
    by_slice: HashMap<SliceId, HashSet<String>>,
}

impl RevokedChannelsState {
    fn current_seq(&self) -> u64 {
        self.revocation_seq
    }

    fn contains(&self, channel: &str) -> bool {
        self.channels.contains(channel)
    }

    fn insert_channel(&mut self, channel: String) {
        self.revocation_seq = self.revocation_seq.wrapping_add(1);
        let seq = self.revocation_seq;
        self.channels.insert(channel.clone());
        self.channel_revoked_at.insert(channel, seq);
    }

    fn insert_slice_revoked(&mut self, slice: &SliceId, removed_channels: Vec<String>) {
        self.revocation_seq = self.revocation_seq.wrapping_add(1);
        let seq = self.revocation_seq;
        self.channels.insert(slice.0.clone());
        self.channel_revoked_at.insert(slice.0.clone(), seq);
        if !removed_channels.is_empty() {
            let entry = self.by_slice.entry(slice.clone()).or_default();
            for ch in removed_channels {
                self.channels.insert(ch.clone());
                self.channel_revoked_at.insert(ch.clone(), seq);
                entry.insert(ch);
            }
        }
    }

    fn remove_channel(&mut self, channel: &str) {
        self.channels.remove(channel);
        self.channel_revoked_at.remove(channel);
        self.by_slice.retain(|_, set| {
            set.remove(channel);
            !set.is_empty()
        });
    }

    /// Clears a prior revocation tombstone for `channel` only if no newer revocation for `channel`
    /// landed after `check_revocation_seq` (the `revocation_seq` captured when the confirming
    /// `ChannelSyncCheck` started).
    fn remove_channel_if_not_revoked_since(
        &mut self,
        channel: &str,
        check_revocation_seq: u64,
    ) -> bool {
        if let Some(&revoked_at) = self.channel_revoked_at.get(channel) {
            if revoked_at > check_revocation_seq {
                return false;
            }
        }
        self.remove_channel(channel);
        true
    }

    fn clear_for_slice(&mut self, slice: &SliceId) {
        self.channels.remove(&slice.0);
        self.channel_revoked_at.remove(&slice.0);
        if let Some(removed) = self.by_slice.remove(slice) {
            for ch in removed {
                let still_revoked_elsewhere =
                    self.by_slice.values().any(|set| set.contains(&ch));
                if !still_revoked_elsewhere {
                    self.channels.remove(&ch);
                    self.channel_revoked_at.remove(&ch);
                }
            }
        }
    }

    fn clear_all(&mut self) {
        self.channels.clear();
        self.channel_revoked_at.clear();
        self.by_slice.clear();
    }
}

struct SessionWorkersGuard {
    epochs: Arc<ChannelSyncEpochs>,
    handles: Vec<AbortHandle>,
}

impl SessionWorkersGuard {
    fn new(epochs: Arc<ChannelSyncEpochs>) -> Self {
        Self {
            epochs,
            handles: Vec::new(),
        }
    }

    fn track(&mut self, handle: AbortHandle) {
        self.handles.retain(|h| !h.is_finished());
        self.handles.push(handle);
    }
}

impl Drop for SessionWorkersGuard {
    fn drop(&mut self) {
        self.epochs.bump_global();
        for handle in &self.handles {
            handle.abort();
        }
    }
}

const MAX_TIMER_CHUNK_MS: u64 = 86_400_000; // 24h chunk to avoid Instant overflow
const CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
const TABLE_CHANGE_CHANNEL_CAPACITY: usize = 64;
const MAX_TRACKED_SETTLED_REQUESTS: usize = 4_096;

struct SettledRequestRing {
    order: VecDeque<String>,
    set: HashSet<String>,
    generation: u64,
}

struct SettledRequestTracker {
    ring: StdMutex<SettledRequestRing>,
    tx: watch::Sender<u64>,
}

impl SettledRequestTracker {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(0u64);
        Self {
            ring: StdMutex::new(SettledRequestRing {
                order: VecDeque::new(),
                set: HashSet::new(),
                generation: 0,
            }),
            tx,
        }
    }

    fn record(&self, ids: &[RequestId]) {
        if ids.is_empty() {
            return;
        }
        let next_gen = {
            let mut ring = self.ring.lock().unwrap_or_else(|p| p.into_inner());
            let mut added = false;
            for rid in ids {
                if ring.set.insert(rid.0.clone()) {
                    ring.order.push_back(rid.0.clone());
                    added = true;
                }
            }
            while ring.order.len() > MAX_TRACKED_SETTLED_REQUESTS {
                if let Some(oldest) = ring.order.pop_front() {
                    ring.set.remove(&oldest);
                }
            }
            if !added {
                return;
            }
            ring.generation = ring.generation.wrapping_add(1);
            ring.generation
        };
        let _ = self.tx.send(next_gen);
    }

    fn is_settled(&self, request_id: &str) -> bool {
        let ring = self.ring.lock().unwrap_or_else(|p| p.into_inner());
        ring.set.contains(request_id)
    }

    fn all_settled(&self, request_ids: &[String]) -> bool {
        let ring = self.ring.lock().unwrap_or_else(|p| p.into_inner());
        request_ids.iter().all(|id| ring.set.contains(id.as_str()))
    }

    fn subscribe(&self) -> watch::Receiver<u64> {
        self.tx.subscribe()
    }
}

/// Default number of concurrent read-only WAL SQLite connections opened for file-backed DBs.
pub const DEFAULT_READ_POOL_SIZE: usize = 4;

fn ensure_rustls_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn normalize_ws_url(url: &str) -> String {
    let trimmed = url.trim();
    if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        trimmed.to_string()
    }
}

/// Configuration for [`WarpSyncClient`].
#[derive(Debug, Clone)]
pub struct WarpSyncClientConfig {
    pub ws_url: String,
    pub client_id: String,
    /// `None` uses an in-memory SQLite database; `Some(path)` opens a WAL file-backed SQLite database.
    pub db_path: Option<PathBuf>,
    /// Optional slice-to-table ownership map used for sliced resync on breaking table rebuilds.
    ///
    /// Keys may be exact slice IDs or slice prefixes (the segment before `:`), mapping to the
    /// local synced table names owned by those slices.
    pub slice_tables: Option<BTreeMap<String, Vec<String>>>,
    /// Optional maximum byte budget for the SQLite channel disk cache (`None` defaults to 128 MiB;
    /// `Some(0)` disables writes and evicts all cached entries).
    pub channel_cache_max_bytes: Option<u64>,
    /// Maximum byte size of a single channel payload pulled by background channel sync
    /// (default `2 MiB`).
    pub max_synced_channel_bytes: u64,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub refresh_before_expiry: Duration,
    pub ping_interval: Duration,
    pub pong_timeout: Duration,
    pub connect_timeout: Duration,
}

impl Default for WarpSyncClientConfig {
    fn default() -> Self {
        Self {
            ws_url: String::new(),
            client_id: String::new(),
            db_path: None,
            slice_tables: None,
            channel_cache_max_bytes: None,
            max_synced_channel_bytes: DEFAULT_MAX_SYNCED_CHANNEL_BYTES,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(15),
            refresh_before_expiry: Duration::from_secs(30),
            ping_interval: Duration::from_secs(25),
            pong_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(10),
        }
    }
}

impl WarpSyncClientConfig {
    pub fn new(ws_url: impl Into<String>, client_id: impl Into<String>) -> Self {
        Self {
            ws_url: ws_url.into(),
            client_id: client_id.into(),
            ..Self::default()
        }
    }

    /// Configures slice-to-table ownership so breaking table rebuilds only resync affected slices.
    pub fn with_slice_tables(mut self, slice_tables: BTreeMap<String, Vec<String>>) -> Self {
        self.slice_tables = Some(slice_tables);
        self
    }

    /// Configures the byte budget for the SQLite channel disk cache (`0` disables caching).
    pub fn with_channel_cache_max_bytes(mut self, max_bytes: u64) -> Self {
        self.channel_cache_max_bytes = Some(max_bytes);
        self
    }

    /// Configures the maximum byte size of a single background-synced channel payload.
    pub fn with_max_synced_channel_bytes(mut self, max_bytes: u64) -> Self {
        self.max_synced_channel_bytes = max_bytes;
        self
    }
}

/// Configuration for opening an offline-first local [`WarpSyncClient`] via
/// [`WarpSyncClient::open_local`].
#[derive(Debug, Clone)]
pub struct LocalClientConfig {
    /// `None` uses an in-memory SQLite database; `Some(path)` opens a WAL file-backed SQLite database.
    pub db_path: Option<PathBuf>,
    /// Declarative schema applied to local SQLite immediately on open.
    pub schema: SchemaDef,
    /// Optional slice-to-table ownership map used for sliced resync on breaking table rebuilds.
    pub slice_tables: HashMap<String, Vec<String>>,
    /// Number of read-only WAL SQLite connections opened in the read pool for file-backed DBs.
    pub read_pool_size: usize,
    /// Optional maximum byte budget for the SQLite channel disk cache (`None` defaults to 128 MiB;
    /// `Some(0)` disables writes and evicts all cached entries).
    pub channel_cache_max_bytes: Option<u64>,
}

impl Default for LocalClientConfig {
    fn default() -> Self {
        Self {
            db_path: None,
            schema: SchemaDef::default(),
            slice_tables: HashMap::new(),
            read_pool_size: DEFAULT_READ_POOL_SIZE,
            channel_cache_max_bytes: None,
        }
    }
}

/// Configuration for attaching a WebSocket sync session via [`WarpSyncClient::connect_sync`].
#[derive(Clone)]
pub struct SyncSessionConfig {
    pub ws_url: String,
    pub client_id: String,
    pub token_provider: Arc<dyn TokenProvider>,
    pub initial_slices: Vec<SliceId>,
    /// Maximum byte size of a single channel payload pulled by background channel sync
    /// (default `2 MiB`).
    pub max_synced_channel_bytes: u64,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub refresh_before_expiry: Duration,
    pub ping_interval: Duration,
    pub pong_timeout: Duration,
    pub connect_timeout: Duration,
}

impl std::fmt::Debug for SyncSessionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncSessionConfig")
            .field("ws_url", &self.ws_url)
            .field("client_id", &self.client_id)
            .field("initial_slices", &self.initial_slices)
            .field("max_synced_channel_bytes", &self.max_synced_channel_bytes)
            .field("initial_backoff", &self.initial_backoff)
            .field("max_backoff", &self.max_backoff)
            .field("refresh_before_expiry", &self.refresh_before_expiry)
            .field("ping_interval", &self.ping_interval)
            .field("pong_timeout", &self.pong_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

impl SyncSessionConfig {
    pub fn new(
        ws_url: impl Into<String>,
        client_id: impl Into<String>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Self {
        let defaults = WarpSyncClientConfig::default();
        Self {
            ws_url: ws_url.into(),
            client_id: client_id.into(),
            token_provider,
            initial_slices: Vec::new(),
            max_synced_channel_bytes: defaults.max_synced_channel_bytes,
            initial_backoff: defaults.initial_backoff,
            max_backoff: defaults.max_backoff,
            refresh_before_expiry: defaults.refresh_before_expiry,
            ping_interval: defaults.ping_interval,
            pong_timeout: defaults.pong_timeout,
            connect_timeout: defaults.connect_timeout,
        }
    }

    pub fn with_max_synced_channel_bytes(mut self, max_bytes: u64) -> Self {
        self.max_synced_channel_bytes = max_bytes;
        self
    }
}

/// Options controlling sync priority and post-unsubscribe TTL retention for a [`SliceHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SliceOptions {
    /// Lower number = synced first (0 = highest/default priority).
    pub priority: u8,
    /// Optional grace period to keep a slice subscribed before unsubscribing and evicting local rows
    /// after its last handle releases.
    pub ttl: Option<Duration>,
}

impl SliceOptions {
    /// Sets the sync priority (lower = synced first).
    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    /// Sets the post-unsubscribe TTL grace duration before unsubscribing and evicting local rows.
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }
}

/// Ref-counted subscription handle for a single [`SliceId`].
///
/// Calling [`SliceHandle::unsubscribe`] or dropping this handle decrements the slice's
/// reference count idempotently. When the refcount drops to zero (and the slice is not pinned):
/// - If no TTL was configured (`ttl: None`), the client sends `ClientFrame::Unsubscribe` to stop
///   live updates while **keeping local SQLite rows and cursor warm** so a later
///   [`WarpSyncClient::subscribe_slice`] resumes incrementally without a cold snapshot.
/// - If a `ttl` was configured, the slice remains subscribed for the effective TTL grace period,
///   after which it unsubscribes and evicts local SQLite rows and cursor automatically.
///
/// Calling [`SliceHandle::unsubscribe_and_evict`] decrements the refcount and, when it drops to
/// zero (and the slice is not pinned), immediately unsubscribes and evicts local SQLite rows and
/// cursor without waiting for any TTL grace timer.
pub struct SliceHandle {
    slice: SliceId,
    handle_id: u64,
    inner: Weak<ClientInner>,
    released: bool,
}

impl SliceHandle {
    /// Returns the [`SliceId`] managed by this handle.
    pub fn slice(&self) -> &SliceId {
        &self.slice
    }

    /// Explicitly decrements the slice's refcount. When the refcount reaches zero (and the slice
    /// is not pinned), stops live WS updates while keeping local SQLite rows and cursor warm
    /// (or starts the configured TTL grace timer before unsubscribing and evicting).
    /// Idempotent with [`Drop`].
    pub async fn unsubscribe(mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(inner) = self.inner.upgrade() {
            release_slice_handle_async(&inner, &self.slice, self.handle_id, false).await;
        }
    }

    /// Explicitly decrements the slice's refcount. When the refcount reaches zero (and the slice
    /// is not pinned), immediately unsubscribes from the server and evicts local SQLite rows and
    /// cursor (bypassing any TTL grace period). Idempotent with [`Drop`].
    pub async fn unsubscribe_and_evict(mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(inner) = self.inner.upgrade() {
            release_slice_handle_async(&inner, &self.slice, self.handle_id, true).await;
        }
    }
}

impl Drop for SliceHandle {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(inner) = self.inner.upgrade() {
            release_slice_handle_sync(&inner, &self.slice, self.handle_id);
        }
    }
}

/// Async stream of table-level change notifications from the local SQLite store.
///
/// Fires on snapshots, live server deltas, optimistic mutations, rejections, slice
/// revocations/evictions, and local SQL writes (`execute_local` / `execute_local_batch`).
/// Dropping this handle automatically unsubscribes from the dedicated SQLite actor.
pub struct TableChangeSubscription {
    id: TableSubscriptionId,
    rx: mpsc::Receiver<TableChangeEvent>,
    overflow: Arc<StdMutex<BTreeSet<String>>>,
    has_overflow: Arc<AtomicBool>,
    actor_tx: mpsc::WeakUnboundedSender<ActorCmd>,
    unsubscribed: bool,
}

impl TableChangeSubscription {
    /// Returns the unique [`TableSubscriptionId`] assigned by `ReactiveSqliteClient`.
    pub fn id(&self) -> TableSubscriptionId {
        self.id
    }

    /// Awaits the next [`TableChangeEvent`], returning `None` once the client shuts down.
    pub async fn next(&mut self) -> Option<TableChangeEvent> {
        match self.rx.recv().await {
            Some(mut event) => {
                self.drain_overflow(&mut event.tables);
                Some(event)
            }
            None => {
                let mut tables = BTreeSet::new();
                self.drain_overflow(&mut tables);
                if !tables.is_empty() {
                    Some(TableChangeEvent { tables })
                } else {
                    None
                }
            }
        }
    }

    /// Attempts to receive the next queued [`TableChangeEvent`] without awaiting.
    pub fn try_next(&mut self) -> Result<TableChangeEvent, mpsc::error::TryRecvError> {
        match self.rx.try_recv() {
            Ok(mut event) => {
                self.drain_overflow(&mut event.tables);
                Ok(event)
            }
            Err(err) => {
                let mut tables = BTreeSet::new();
                self.drain_overflow(&mut tables);
                if !tables.is_empty() {
                    Ok(TableChangeEvent { tables })
                } else {
                    Err(err)
                }
            }
        }
    }

    /// Explicitly unsubscribes and releases resources.
    pub fn unsubscribe(mut self) {
        self.send_unsubscribe();
    }

    fn drain_overflow(&self, target: &mut BTreeSet<String>) {
        if self.has_overflow.load(Ordering::Acquire) {
            let mut guard = self.overflow.lock().unwrap_or_else(|p| p.into_inner());
            target.extend(std::mem::take(&mut *guard));
            self.has_overflow.store(false, Ordering::Release);
        }
    }

    fn send_unsubscribe(&mut self) {
        if !self.unsubscribed {
            self.unsubscribed = true;
            if let Some(tx) = self.actor_tx.upgrade() {
                let _ = tx.send(ActorCmd::UnsubscribeTables(self.id));
            }
        }
    }
}

impl Drop for TableChangeSubscription {
    fn drop(&mut self) {
        self.send_unsubscribe();
    }
}

/// Async stream of reactive SQLite query results for a registered SQL query.
///
/// Dropping this handle automatically unsubscribes from the dedicated SQLite actor
/// with zero background threads per subscription.
pub struct QuerySubscription {
    id: SubscriptionId,
    rx: mpsc::UnboundedReceiver<Vec<RowMap>>,
    actor_tx: mpsc::WeakUnboundedSender<ActorCmd>,
    unsubscribed: bool,
}

impl QuerySubscription {
    /// Returns the unique [`SubscriptionId`] assigned by `ReactiveSqliteClient`.
    pub fn id(&self) -> SubscriptionId {
        self.id
    }

    /// Awaits the next emitted result set (the initial query result is queued immediately).
    pub async fn recv(&mut self) -> Option<Vec<RowMap>> {
        self.rx.recv().await
    }

    /// Attempts to receive the next queued result set without awaiting.
    pub fn try_recv(&mut self) -> Result<Vec<RowMap>, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    /// Explicitly unsubscribes and releases resources.
    pub fn unsubscribe(mut self) {
        self.send_unsubscribe();
    }

    fn send_unsubscribe(&mut self) {
        if !self.unsubscribed {
            self.unsubscribed = true;
            if let Some(tx) = self.actor_tx.upgrade() {
                let _ = tx.send(ActorCmd::Unsubscribe(self.id));
            }
        }
    }
}

impl Drop for QuerySubscription {
    fn drop(&mut self) {
        self.send_unsubscribe();
    }
}

struct ApplyFrameSummary {
    pending_mutations: usize,
}

type QuerySubReply =
    oneshot::Sender<Result<(SubscriptionId, mpsc::UnboundedReceiver<Vec<RowMap>>), ClientError>>;
type TableSubResult = (
    TableSubscriptionId,
    mpsc::Receiver<TableChangeEvent>,
    Arc<StdMutex<BTreeSet<String>>>,
    Arc<AtomicBool>,
);
type TableSubReply = oneshot::Sender<Result<TableSubResult, ClientError>>;

struct ReadPool {
    semaphore: Arc<Semaphore>,
    conns: Arc<StdMutex<Vec<SqliteConnection>>>,
    closed: Arc<AtomicBool>,
}

impl ReadPool {
    fn open(path: &Path, size: usize) -> Result<Self, ClientError> {
        let mut conns = Vec::with_capacity(size);
        for _ in 0..size {
            conns.push(open_readonly_connection(path)?);
        }
        Ok(Self {
            semaphore: Arc::new(Semaphore::new(size)),
            conns: Arc::new(StdMutex::new(conns)),
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.semaphore.close();
        let mut guard = self.conns.lock().unwrap_or_else(|p| p.into_inner());
        guard.clear();
    }

    fn return_conn(&self, conn: SqliteConnection) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let mut guard = self.conns.lock().unwrap_or_else(|p| p.into_inner());
        if !self.closed.load(Ordering::Acquire) {
            guard.push(conn);
        }
    }

    async fn checkout(self: &Arc<Self>) -> Result<PooledConn, ClientError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Closed);
        }
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| ClientError::Closed)?;
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Closed);
        }
        let conn = {
            let mut guard = self.conns.lock().unwrap_or_else(|p| p.into_inner());
            guard.pop()
        };
        let Some(conn) = conn else {
            return Err(ClientError::Closed);
        };
        Ok(PooledConn {
            conn: Some(conn),
            pool: Arc::clone(self),
            _permit: permit,
        })
    }
}

struct PooledConn {
    conn: Option<SqliteConnection>,
    pool: Arc<ReadPool>,
    _permit: OwnedSemaphorePermit,
}

impl PooledConn {
    fn conn(&self) -> &SqliteConnection {
        self.conn.as_ref().expect("pooled connection present")
    }
}

impl Drop for PooledConn {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if !conn.is_autocommit() {
                let _ = conn.execute_batch("ROLLBACK");
            }
            self.pool.return_conn(conn);
        }
    }
}

enum TxCmd {
    Query {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<Vec<RowMap>, ClientError>>,
    },
    QueryRaw {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<RawQueryResult, ClientError>>,
    },
    ExecuteLocal {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteLocalBatch {
        sql: String,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteLocalMany {
        sql: String,
        param_rows: Vec<Vec<JsonValue>>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteUnchecked {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteUncheckedMany {
        sql: String,
        param_rows: Vec<Vec<JsonValue>>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    Commit {
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    Rollback {
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
}

enum ReadTxCmd {
    Query {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<Vec<RowMap>, ClientError>>,
    },
    QueryRaw {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<RawQueryResult, ClientError>>,
    },
    Finish {
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
}

/// Interactive `BEGIN IMMEDIATE` write transaction handle executing on the dedicated SQLite actor.
///
/// Accumulates all touched tables across statements and emits reactive query / table change
/// notifications atomically on [`Self::commit`]. Dropping this handle without committing
/// automatically rolls back the transaction cleanly with zero notifications.
pub struct WriteTxHandle {
    tx: Option<mpsc::UnboundedSender<TxCmd>>,
}

impl WriteTxHandle {
    fn sender(&self) -> Result<&mpsc::UnboundedSender<TxCmd>, ClientError> {
        self.tx.as_ref().ok_or(ClientError::Closed)
    }

    pub async fn query(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<Vec<RowMap>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::Query {
                sql: sql.to_string(),
                params: params.to_vec(),
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn query_raw(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<RawQueryResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::QueryRaw {
                sql: sql.to_string(),
                params: params.to_vec(),
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn execute_local(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::ExecuteLocal {
                sql: sql.to_string(),
                params: params.to_vec(),
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn execute_local_batch(&self, sql: &str) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::ExecuteLocalBatch {
                sql: sql.to_string(),
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn execute_local_many(
        &self,
        sql: &str,
        param_rows: Vec<Vec<JsonValue>>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::ExecuteLocalMany {
                sql: sql.to_string(),
                param_rows,
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn execute_unchecked(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::ExecuteUnchecked {
                sql: sql.to_string(),
                params: params.to_vec(),
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn execute_unchecked_many(
        &self,
        sql: &str,
        param_rows: Vec<Vec<JsonValue>>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.sender()?
            .send(TxCmd::ExecuteUncheckedMany {
                sql: sql.to_string(),
                param_rows,
                reply,
            })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn commit(mut self) -> Result<(), ClientError> {
        let tx = self.tx.take().ok_or(ClientError::Closed)?;
        let (reply, rx) = oneshot::channel();
        tx.send(TxCmd::Commit { reply })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    pub async fn rollback(mut self) -> Result<(), ClientError> {
        let tx = self.tx.take().ok_or(ClientError::Closed)?;
        let (reply, rx) = oneshot::channel();
        tx.send(TxCmd::Rollback { reply })
            .map_err(|_| ClientError::Closed)?;
        rx.await.map_err(|_| ClientError::Closed)?
    }
}

impl Drop for WriteTxHandle {
    fn drop(&mut self) {
        self.tx.take();
    }
}

enum ReadTxInner {
    Pooled(Box<AsyncMutex<Option<PooledConn>>>),
    Actor(Option<mpsc::UnboundedSender<ReadTxCmd>>),
}

/// Interactive `BEGIN DEFERRED` read transaction handle providing a consistent snapshot across
/// multiple queries.
///
/// For file-backed WAL databases, runs on a dedicated connection checked out from the read pool
/// without blocking the `SqliteActor` write thread. Calling [`Self::finish`] or dropping this
/// handle rolls back the read transaction and returns the connection to the pool immediately.
pub struct ReadTxHandle {
    inner: ReadTxInner,
}

impl ReadTxHandle {
    pub async fn query(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<Vec<RowMap>, ClientError> {
        match &self.inner {
            ReadTxInner::Pooled(mutex) => {
                let mut guard = mutex.lock().await;
                let pooled = guard.take().ok_or(ClientError::Closed)?;
                let sql_owned = sql.to_string();
                let params_owned = params.to_vec();
                let (pooled, res) = tokio::task::spawn_blocking(move || {
                    let res = query_rows_on_conn(pooled.conn(), &sql_owned, &params_owned)
                        .map_err(ClientError::from);
                    (pooled, res)
                })
                .await
                .map_err(|err| ClientError::Transport(format!("read tx task failed: {err}")))?;
                *guard = Some(pooled);
                res
            }
            ReadTxInner::Actor(tx_opt) => {
                let tx = tx_opt.as_ref().ok_or(ClientError::Closed)?;
                let (reply, rx) = oneshot::channel();
                tx.send(ReadTxCmd::Query {
                    sql: sql.to_string(),
                    params: params.to_vec(),
                    reply,
                })
                .map_err(|_| ClientError::Closed)?;
                rx.await.map_err(|_| ClientError::Closed)?
            }
        }
    }

    pub async fn query_raw(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<RawQueryResult, ClientError> {
        match &self.inner {
            ReadTxInner::Pooled(mutex) => {
                let mut guard = mutex.lock().await;
                let pooled = guard.take().ok_or(ClientError::Closed)?;
                let sql_owned = sql.to_string();
                let params_owned = params.to_vec();
                let (pooled, res) = tokio::task::spawn_blocking(move || {
                    let res = query_raw_on_conn(pooled.conn(), &sql_owned, &params_owned)
                        .map_err(ClientError::from);
                    (pooled, res)
                })
                .await
                .map_err(|err| ClientError::Transport(format!("read tx task failed: {err}")))?;
                *guard = Some(pooled);
                res
            }
            ReadTxInner::Actor(tx_opt) => {
                let tx = tx_opt.as_ref().ok_or(ClientError::Closed)?;
                let (reply, rx) = oneshot::channel();
                tx.send(ReadTxCmd::QueryRaw {
                    sql: sql.to_string(),
                    params: params.to_vec(),
                    reply,
                })
                .map_err(|_| ClientError::Closed)?;
                rx.await.map_err(|_| ClientError::Closed)?
            }
        }
    }

    pub async fn finish(mut self) -> Result<(), ClientError> {
        match &mut self.inner {
            ReadTxInner::Pooled(mutex) => {
                let mut guard = mutex.lock().await;
                if let Some(pooled) = guard.take() {
                    tokio::task::spawn_blocking(move || {
                        let res = if !pooled.conn().is_autocommit() {
                            pooled
                                .conn()
                                .execute_batch("ROLLBACK")
                                .map_err(warpsync_sqlite::SqliteError::from)
                                .map_err(ClientError::from)
                        } else {
                            Ok(())
                        };
                        drop(pooled);
                        res
                    })
                    .await
                    .map_err(|err| {
                        ClientError::Transport(format!("read tx finish failed: {err}"))
                    })??;
                }
                Ok(())
            }
            ReadTxInner::Actor(tx_opt) => {
                if let Some(tx) = tx_opt.take() {
                    let (reply, rx) = oneshot::channel();
                    tx.send(ReadTxCmd::Finish { reply })
                        .map_err(|_| ClientError::Closed)?;
                    rx.await.map_err(|_| ClientError::Closed)??;
                }
                Ok(())
            }
        }
    }
}

impl Drop for ReadTxHandle {
    fn drop(&mut self) {
        match &mut self.inner {
            ReadTxInner::Pooled(mutex) => {
                if let Ok(mut guard) = mutex.try_lock() {
                    // Dropping PooledConn synchronously rolls back & returns conn to ReadPool.
                    let _ = guard.take();
                }
            }
            ReadTxInner::Actor(tx_opt) => {
                tx_opt.take();
            }
        }
    }
}

enum ActorCmd {
    Query {
        sql: String,
        params: Vec<SqlValue>,
        reply: oneshot::Sender<Result<Vec<RowMap>, ClientError>>,
    },
    QueryRowsJson {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<Vec<RowMap>, ClientError>>,
    },
    QueryRaw {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<RawQueryResult, ClientError>>,
    },
    SubscribeQuery {
        sql: String,
        params: Vec<SqlValue>,
        watched_tables: Option<Vec<String>>,
        reply: QuerySubReply,
    },
    Unsubscribe(SubscriptionId),
    SubscribeTables {
        tables: Option<BTreeSet<String>>,
        reply: TableSubReply,
    },
    UnsubscribeTables(TableSubscriptionId),
    ExecuteLocal {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteLocalBatch {
        sql: String,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteLocalMany {
        sql: String,
        param_rows: Vec<Vec<JsonValue>>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteUnchecked {
        sql: String,
        params: Vec<JsonValue>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    ExecuteUncheckedMany {
        sql: String,
        param_rows: Vec<Vec<JsonValue>>,
        reply: oneshot::Sender<Result<LocalWriteResult, ClientError>>,
    },
    BeginWriteTx {
        tx_cmd_rx: mpsc::UnboundedReceiver<TxCmd>,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    BeginReadTx {
        tx_cmd_rx: mpsc::UnboundedReceiver<ReadTxCmd>,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    Mutate {
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
        payload: Option<JsonValue>,
        reply: oneshot::Sender<Result<usize, ClientError>>,
    },
    PendingMutations {
        reply: oneshot::Sender<Vec<PendingMutation>>,
    },
    NextSendable {
        synced: Vec<SliceId>,
        reply: oneshot::Sender<Result<Option<OutgoingMutation>, ClientError>>,
    },
    AckMutation {
        request_id: RequestId,
        reply: oneshot::Sender<Result<bool, ClientError>>,
    },
    RejectMutation {
        request_id: RequestId,
        reply: oneshot::Sender<Result<usize, ClientError>>,
    },
    ApplyFrame {
        frame: ServerFrame,
        reply: oneshot::Sender<Result<ApplyFrameSummary, ClientError>>,
    },
    ApplyGrants {
        slices_granted: Vec<SliceId>,
        reply: oneshot::Sender<Result<ApplyFrameSummary, ClientError>>,
    },
    ApplyFramesBatch {
        frames: Vec<ServerFrame>,
        reply: oneshot::Sender<Result<ApplyFrameSummary, ClientError>>,
    },
    EvictSlice {
        slice: SliceId,
        reply: oneshot::Sender<Result<ApplyFrameSummary, ClientError>>,
    },
    ApplySchema {
        schema: SchemaDef,
        reply: oneshot::Sender<Result<SchemaDiffReport, ClientError>>,
    },
    BuildSubscriptions {
        desired_slices: Vec<SliceId>,
        reply: oneshot::Sender<Result<Vec<SliceSubscription>, ClientError>>,
    },
    Cursor {
        slice: SliceId,
        reply: oneshot::Sender<Result<Option<Cursor>, ClientError>>,
    },
    PendingCount {
        reply: oneshot::Sender<Result<usize, ClientError>>,
    },
    ActiveSlices {
        reply: oneshot::Sender<Result<Vec<SliceId>, ClientError>>,
    },
    ReadAllRows {
        reply: oneshot::Sender<Result<BTreeMap<RowKey, RowMap>, ClientError>>,
    },
    ReadChannelCache {
        channel: String,
        reply: oneshot::Sender<Result<Option<ChannelCacheEntry>, ClientError>>,
    },
    ReadChannelCacheRecord {
        channel: String,
        reply: oneshot::Sender<Result<Option<ChannelCacheRecord>, ClientError>>,
    },
    InspectChannelSyncDigests {
        slice: Option<SliceId>,
        digests: Vec<(String, String, i64)>,
        expected_global_epoch: u64,
        expected_slice_epoch: u64,
        reply: oneshot::Sender<Result<Option<HashMap<String, ChannelCacheVersion>>, ClientError>>,
    },
    TouchChannelCache {
        channel: String,
    },
    WriteChannelCache {
        channel: String,
        generation: String,
        state: Vec<u8>,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    WriteSyncedChannelCache {
        channel: String,
        owner_slice: Option<SliceId>,
        generation: String,
        seq: i64,
        state: Vec<u8>,
        expected_used_at: Option<Option<i64>>,
        expected_global_epoch: u64,
        expected_slice_epoch: u64,
        reply: oneshot::Sender<Result<SyncedChannelCacheWrite, ClientError>>,
    },
    RemoveChannelsForSlice {
        slice: SliceId,
        record_revoked: bool,
        reply: oneshot::Sender<Result<Vec<String>, ClientError>>,
    },
    RemoveChannelCache {
        channel: String,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    RemoveChannelCaches {
        channels: Vec<String>,
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    ClearChannelCache {
        reply: oneshot::Sender<Result<(), ClientError>>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

enum SupervisorControl {
    SlicesChanged(Option<oneshot::Sender<()>>),
    ForceResubscribe(Option<oneshot::Sender<()>>),
    ChannelSyncRequested,
    ChannelCacheCleared,
    ChannelJoin {
        channel: String,
        meta: Option<JsonValue>,
    },
    ChannelLeave {
        channel_id: ChannelId,
    },
    ChannelBinary(Bytes),
}

/// Events emitted on a joined multiplexed binary channel.
#[derive(Debug, Clone)]
pub enum ChannelEvent {
    /// Channel admitted by the server (initial join or automatic rejoin after WS reconnect).
    Joined {
        channel: String,
        channel_id: ChannelId,
        meta: Option<JsonValue>,
    },
    /// Zero-copy binary payload received from the server or another peer in the channel.
    Binary {
        channel: String,
        channel_id: ChannelId,
        kind: u8,
        payload: Bytes,
    },
    /// Channel revoked by the server (permission removed or document deleted).
    Revoked {
        channel: String,
        channel_id: ChannelId,
        reason: Option<String>,
    },
    /// Channel join or frame error returned by the server (e.g. `stale_generation`, `forbidden`).
    Error {
        channel: String,
        code: String,
        message: String,
        meta: Option<JsonValue>,
    },
    /// Underlying WebSocket disconnected; active channels automatically rejoin upon reconnect.
    Disconnected {
        channel: String,
    },
}

/// Explicit per-channel client lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientChannelState {
    /// Registered locally; waiting for connection or server `ChannelJoined` reply.
    PendingJoin,
    /// Admitted by server under canonical `ChannelId`.
    Joined(ChannelId),
}

/// What the client does with a `ChannelJoined` reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinReply {
    Accepted,
    /// Every handle was released before the reply arrived. No leave was sent then, because the
    /// channel had no id yet, so the caller has to send one now.
    Abandoned,
}

struct ChannelEntry {
    meta: Option<JsonValue>,
    state: ClientChannelState,
    subscribers: HashMap<u64, mpsc::UnboundedSender<ChannelEvent>>,
}

#[derive(Default)]
struct ChannelManager {
    next_handle_id: u64,
    by_name: HashMap<String, ChannelEntry>,
    by_id: HashMap<ChannelId, String>,
}

impl ChannelManager {
    fn register(
        &mut self,
        channel: &str,
        meta: Option<JsonValue>,
        tx: mpsc::UnboundedSender<ChannelEvent>,
    ) -> (u64, bool, Option<(ChannelId, Option<JsonValue>)>) {
        self.next_handle_id = self.next_handle_id.wrapping_add(1).max(1);
        let handle_id = self.next_handle_id;
        if let Some(entry) = self.by_name.get_mut(channel) {
            entry.subscribers.insert(handle_id, tx);
            if meta.is_some() {
                entry.meta = meta;
            }
            let already_joined = match entry.state {
                ClientChannelState::Joined(id) => Some((id, entry.meta.clone())),
                ClientChannelState::PendingJoin => None,
            };
            return (handle_id, false, already_joined);
        }
        let mut subscribers = HashMap::new();
        subscribers.insert(handle_id, tx);
        self.by_name.insert(
            channel.to_string(),
            ChannelEntry {
                meta,
                state: ClientChannelState::PendingJoin,
                subscribers,
            },
        );
        (handle_id, true, None)
    }

    fn unregister(&mut self, channel: &str, handle_id: u64) -> Option<ChannelId> {
        let should_remove = match self.by_name.get_mut(channel) {
            Some(entry) => {
                entry.subscribers.remove(&handle_id);
                entry.subscribers.is_empty()
            }
            None => false,
        };
        if should_remove {
            if let Some(entry) = self.by_name.remove(channel) {
                if let ClientChannelState::Joined(id) = entry.state {
                    self.by_id.remove(&id);
                    return Some(id);
                }
            }
        }
        None
    }

    fn current_id(&self, channel: &str) -> Option<ChannelId> {
        match self.by_name.get(channel)?.state {
            ClientChannelState::Joined(id) => Some(id),
            ClientChannelState::PendingJoin => None,
        }
    }

    fn is_active(&self, channel: &str) -> bool {
        self.by_name.contains_key(channel)
    }

    fn desired_joins(&self) -> Vec<(String, Option<JsonValue>)> {
        self.by_name
            .iter()
            .map(|(name, e)| (name.clone(), e.meta.clone()))
            .collect()
    }

    fn on_joined(
        &mut self,
        channel: String,
        channel_id: ChannelId,
        meta: Option<JsonValue>,
    ) -> JoinReply {
        let Some(entry) = self.by_name.get_mut(&channel) else {
            return JoinReply::Abandoned;
        };
        if let ClientChannelState::Joined(old_id) = entry.state {
            if old_id != channel_id {
                self.by_id.remove(&old_id);
            }
        }
        entry.state = ClientChannelState::Joined(channel_id);
        self.by_id.insert(channel_id, channel.clone());
        let ev = ChannelEvent::Joined {
            channel,
            channel_id,
            meta,
        };
        entry.subscribers.retain(|_, tx| tx.send(ev.clone()).is_ok());
        JoinReply::Accepted
    }

    fn on_binary(&mut self, frame: BinaryChannelFrame) {
        let Some(channel) = self.by_id.get(&frame.channel_id).cloned() else {
            return;
        };
        if let Some(entry) = self.by_name.get_mut(&channel) {
            let ev = ChannelEvent::Binary {
                channel,
                channel_id: frame.channel_id,
                kind: frame.kind,
                payload: frame.payload,
            };
            entry.subscribers.retain(|_, tx| tx.send(ev.clone()).is_ok());
        }
    }

    fn on_revoked(&mut self, channel: String, channel_id: ChannelId, reason: Option<String>) {
        self.by_id.remove(&channel_id);
        if let Some(entry) = self.by_name.remove(&channel) {
            let ev = ChannelEvent::Revoked {
                channel,
                channel_id,
                reason,
            };
            for tx in entry.subscribers.values() {
                let _ = tx.send(ev.clone());
            }
        }
    }

    fn resolve_channel_name(
        &self,
        channel: Option<&str>,
        channel_id: Option<ChannelId>,
    ) -> Option<String> {
        channel
            .map(ToOwned::to_owned)
            .or_else(|| channel_id.and_then(|id| self.by_id.get(&id).cloned()))
    }

    fn on_error(
        &mut self,
        channel: Option<String>,
        channel_id: Option<ChannelId>,
        code: String,
        message: String,
        meta: Option<JsonValue>,
    ) {
        let resolved_name = channel.or_else(|| {
            channel_id.and_then(|id| self.by_id.get(&id).cloned())
        });
        let Some(name) = resolved_name else {
            return;
        };
        let is_terminal_join_error = matches!(
            code.as_str(),
            "stale_generation" | "forbidden" | "unknown_channel" | "channels_disabled"
        );
        if is_terminal_join_error {
            if let Some(entry) = self.by_name.remove(&name) {
                if let ClientChannelState::Joined(id) = entry.state {
                    self.by_id.remove(&id);
                }
                let ev = ChannelEvent::Error {
                    channel: name,
                    code,
                    message,
                    meta,
                };
                for tx in entry.subscribers.values() {
                    let _ = tx.send(ev.clone());
                }
            }
        } else if let Some(entry) = self.by_name.get_mut(&name) {
            let ev = ChannelEvent::Error {
                channel: name,
                code,
                message,
                meta,
            };
            entry.subscribers.retain(|_, tx| tx.send(ev.clone()).is_ok());
        }
    }

    fn on_disconnected(&mut self) {
        self.by_id.clear();
        for (channel, entry) in &mut self.by_name {
            if matches!(entry.state, ClientChannelState::Joined(_)) {
                entry.state = ClientChannelState::PendingJoin;
                let ev = ChannelEvent::Disconnected {
                    channel: channel.clone(),
                };
                entry.subscribers.retain(|_, tx| tx.send(ev.clone()).is_ok());
            }
        }
    }
}

/// Ref-counted handle for a joined multiplexed binary channel.
///
/// Dropping this handle automatically leaves the channel when no other handles remain.
pub struct ChannelHandle {
    channel: String,
    handle_id: u64,
    inner: Weak<ClientInner>,
    released: bool,
}

impl ChannelHandle {
    /// Returns the channel name managed by this handle.
    pub fn channel(&self) -> &str {
        &self.channel
    }

    /// Returns the server-assigned canonical `channel_id` if currently joined, or `None` if
    /// connecting/offline.
    pub fn channel_id(&self) -> Option<ChannelId> {
        let inner = self.inner.upgrade()?;
        let id = inner
            .channel_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .current_id(&self.channel);
        id
    }

    /// Sends a zero-copy binary payload (`kind` + `payload`) on this channel.
    ///
    /// Returns `Err(ClientError::Transport(...))` if the channel is not currently joined.
    pub fn send_binary(&self, kind: u8, payload: &[u8]) -> Result<(), ClientError> {
        let inner = self.inner.upgrade().ok_or(ClientError::Closed)?;
        send_channel_binary_inner(&inner, &self.channel, kind, payload)
    }

    /// Leaves the channel immediately (idempotent with [`Drop`]).
    pub fn leave(mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(inner) = self.inner.upgrade() {
            release_channel_handle(&inner, &self.channel, self.handle_id);
        }
    }
}

impl Drop for ChannelHandle {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Some(inner) = self.inner.upgrade() {
            release_channel_handle(&inner, &self.channel, self.handle_id);
        }
    }
}

fn send_channel_binary_inner(
    inner: &ClientInner,
    channel: &str,
    kind: u8,
    payload: &[u8],
) -> Result<(), ClientError> {
    let Some(tx) = inner.active_control_tx()? else {
        return Err(ClientError::Transport("sync session is not connected".into()));
    };
    let channel_id = inner
        .channel_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .current_id(channel)
        .ok_or_else(|| {
            ClientError::Transport(format!("channel {channel:?} is not currently joined"))
        })?;
    let encoded = encode_channel_frame(channel_id, kind, payload);
    tx.send(SupervisorControl::ChannelBinary(encoded))
        .map_err(|_| ClientError::Transport("sync session closed".into()))
}

fn release_channel_handle(inner: &ClientInner, channel: &str, handle_id: u64) {
    let leave_id = inner
        .channel_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .unregister(channel, handle_id);
    if let Some(channel_id) = leave_id {
        if let Ok(Some(tx)) = inner.active_control_tx() {
            let _ = tx.send(SupervisorControl::ChannelLeave { channel_id });
        }
    }
}

struct SqliteActor {
    reactive: ReactiveSqliteClient,
    settled_requests: Arc<SettledRequestTracker>,
    revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
    channel_manager: Arc<StdMutex<ChannelManager>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
}

impl SqliteActor {
    fn new(
        reactive: ReactiveSqliteClient,
        settled_requests: Arc<SettledRequestTracker>,
        revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
        channel_manager: Arc<StdMutex<ChannelManager>>,
        sync_epochs: Arc<ChannelSyncEpochs>,
    ) -> Self {
        Self {
            reactive,
            settled_requests,
            revoked_channels,
            channel_manager,
            sync_epochs,
        }
    }

    fn is_channel_revoked(&self, channel: &str) -> bool {
        self.revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(channel)
    }

    fn is_channel_active(&self, channel: &str) -> bool {
        self.channel_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_active(channel)
    }

    fn mark_slice_channels_revoked(&self, slice: &SliceId, channels: Vec<String>) {
        self.revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert_slice_revoked(slice, channels);
    }

    fn run(mut self, mut rx: mpsc::UnboundedReceiver<ActorCmd>) {
        while let Some(cmd) = rx.blocking_recv() {
            match cmd {
                ActorCmd::Query { sql, params, reply } => {
                    let res = self
                        .reactive
                        .query_rows(&sql, &params)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::QueryRowsJson { sql, params, reply } => {
                    let res = self
                        .reactive
                        .query_rows_json(&sql, &params)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::QueryRaw { sql, params, reply } => {
                    let res = self
                        .reactive
                        .query_raw(&sql, &params)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::SubscribeQuery {
                    sql,
                    params,
                    watched_tables,
                    reply,
                } => {
                    let (async_tx, async_rx) = mpsc::unbounded_channel();
                    let res = self
                        .reactive
                        .subscribe_with_callback(sql, params, watched_tables, move |rows| {
                            async_tx.send(rows).is_ok()
                        })
                        .map_err(ClientError::from)
                        .map(|id| (id, async_rx));
                    let _ = reply.send(res);
                }
                ActorCmd::Unsubscribe(id) => {
                    self.reactive.unsubscribe(id);
                }
                ActorCmd::SubscribeTables { tables, reply } => {
                    let (tx, sub_rx) =
                        mpsc::channel::<TableChangeEvent>(TABLE_CHANGE_CHANNEL_CAPACITY);
                    let overflow = Arc::new(StdMutex::new(BTreeSet::new()));
                    let has_overflow = Arc::new(AtomicBool::new(false));

                    let cb_overflow = Arc::clone(&overflow);
                    let cb_has_overflow = Arc::clone(&has_overflow);

                    let id = self.reactive.subscribe_tables(tables, move |event| {
                        match tx.try_send(event.clone()) {
                            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
                            Err(mpsc::error::TrySendError::Full(ev)) => {
                                let mut guard =
                                    cb_overflow.lock().unwrap_or_else(|p| p.into_inner());
                                guard.extend(ev.tables);
                                cb_has_overflow.store(true, Ordering::Release);
                            }
                        }
                    });
                    let _ = reply.send(Ok((id, sub_rx, overflow, has_overflow)));
                }
                ActorCmd::UnsubscribeTables(id) => {
                    self.reactive.unsubscribe_tables(id);
                }
                ActorCmd::ExecuteLocal { sql, params, reply } => {
                    let res = self
                        .reactive
                        .execute_local(&sql, &params)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ExecuteLocalBatch { sql, reply } => {
                    let res = self
                        .reactive
                        .execute_local_batch(&sql)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ExecuteLocalMany {
                    sql,
                    param_rows,
                    reply,
                } => {
                    let res = self
                        .reactive
                        .execute_local_many(&sql, &param_rows)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ExecuteUnchecked { sql, params, reply } => {
                    let res = self
                        .reactive
                        .execute_unchecked(&sql, &params)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ExecuteUncheckedMany {
                    sql,
                    param_rows,
                    reply,
                } => {
                    let res = self
                        .reactive
                        .execute_unchecked_many(&sql, &param_rows)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::BeginWriteTx {
                    mut tx_cmd_rx,
                    reply,
                } => {
                    if let Err(err) = self.reactive.begin_immediate() {
                        let _ = reply.send(Err(ClientError::from(err)));
                        continue;
                    }
                    if reply.send(Ok(())).is_err() {
                        let _ = self.reactive.rollback_tx();
                        continue;
                    }

                    let mut touched = BTreeSet::new();
                    let mut finished = false;
                    while let Some(tx_cmd) = tx_cmd_rx.blocking_recv() {
                        match tx_cmd {
                            TxCmd::Query { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .query_rows_json(&sql, &params)
                                    .map_err(ClientError::from);
                                let _ = reply.send(res);
                            }
                            TxCmd::QueryRaw { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .query_raw(&sql, &params)
                                    .map_err(ClientError::from);
                                let _ = reply.send(res);
                            }
                            TxCmd::ExecuteLocal { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .execute_local(&sql, &params)
                                    .map_err(ClientError::from);
                                if let Ok(ref w) = res {
                                    touched.extend(w.touched_tables.iter().cloned());
                                }
                                let _ = reply.send(res);
                            }
                            TxCmd::ExecuteLocalBatch { sql, reply } => {
                                let res = self
                                    .reactive
                                    .execute_local_batch(&sql)
                                    .map_err(ClientError::from);
                                if let Ok(ref w) = res {
                                    touched.extend(w.touched_tables.iter().cloned());
                                }
                                let _ = reply.send(res);
                            }
                            TxCmd::ExecuteLocalMany {
                                sql,
                                param_rows,
                                reply,
                            } => {
                                let res = self
                                    .reactive
                                    .execute_local_many(&sql, &param_rows)
                                    .map_err(ClientError::from);
                                if let Ok(ref w) = res {
                                    touched.extend(w.touched_tables.iter().cloned());
                                }
                                let _ = reply.send(res);
                            }
                            TxCmd::ExecuteUnchecked { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .execute_unchecked(&sql, &params)
                                    .map_err(ClientError::from);
                                if let Ok(ref w) = res {
                                    touched.extend(w.touched_tables.iter().cloned());
                                }
                                let _ = reply.send(res);
                            }
                            TxCmd::ExecuteUncheckedMany {
                                sql,
                                param_rows,
                                reply,
                            } => {
                                let res = self
                                    .reactive
                                    .execute_unchecked_many(&sql, &param_rows)
                                    .map_err(ClientError::from);
                                if let Ok(ref w) = res {
                                    touched.extend(w.touched_tables.iter().cloned());
                                }
                                let _ = reply.send(res);
                            }
                            TxCmd::Commit { reply } => {
                                let res = self
                                    .reactive
                                    .commit_tx_and_notify(&touched)
                                    .map_err(ClientError::from);
                                if res.is_err() {
                                    let _ = self.reactive.rollback_tx();
                                }
                                let _ = reply.send(res);
                                finished = true;
                                break;
                            }
                            TxCmd::Rollback { reply } => {
                                let res = self.reactive.rollback_tx().map_err(ClientError::from);
                                let _ = reply.send(res);
                                finished = true;
                                break;
                            }
                        }
                    }
                    if !finished {
                        let _ = self.reactive.rollback_tx();
                    }
                }
                ActorCmd::BeginReadTx {
                    mut tx_cmd_rx,
                    reply,
                } => {
                    if let Err(err) = self.reactive.begin_deferred() {
                        let _ = reply.send(Err(ClientError::from(err)));
                        continue;
                    }
                    if reply.send(Ok(())).is_err() {
                        let _ = self.reactive.rollback_tx();
                        continue;
                    }

                    let mut finished = false;
                    while let Some(tx_cmd) = tx_cmd_rx.blocking_recv() {
                        match tx_cmd {
                            ReadTxCmd::Query { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .query_rows_json(&sql, &params)
                                    .map_err(ClientError::from);
                                let _ = reply.send(res);
                            }
                            ReadTxCmd::QueryRaw { sql, params, reply } => {
                                let res = self
                                    .reactive
                                    .query_raw(&sql, &params)
                                    .map_err(ClientError::from);
                                let _ = reply.send(res);
                            }
                            ReadTxCmd::Finish { reply } => {
                                let res = self.reactive.rollback_tx().map_err(ClientError::from);
                                let _ = reply.send(res);
                                finished = true;
                                break;
                            }
                        }
                    }
                    if !finished {
                        let _ = self.reactive.rollback_tx();
                    }
                }
                ActorCmd::Mutate {
                    request_id,
                    slice,
                    ops,
                    payload,
                    reply,
                } => {
                    let res = self
                        .reactive
                        .mutate(request_id, slice, ops, payload)
                        .and_then(|_| self.reactive.pending_count())
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::PendingMutations { reply } => {
                    let _ = reply.send(self.reactive.pending_mutations());
                }
                ActorCmd::NextSendable { synced, reply } => {
                    let res = self
                        .reactive
                        .next_sendable(&synced)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::AckMutation { request_id, reply } => {
                    let res = self
                        .reactive
                        .ack_mutation(&request_id)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::RejectMutation { request_id, reply } => {
                    let res = self
                        .reactive
                        .reject_mutation(&request_id)
                        .and_then(|_| self.reactive.pending_count())
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ApplyFrame { frame, reply } => {
                    let res = self
                        .reactive
                        .apply_frame(frame)
                        .and_then(|outcome| {
                            self.settled_requests.record(&outcome.settled_request_ids);
                            self.reactive.pending_count()
                        })
                        .map(|pending_mutations| ApplyFrameSummary { pending_mutations })
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ApplyGrants {
                    slices_granted,
                    reply,
                } => {
                    let res = self
                        .reactive
                        .apply_grants(slices_granted)
                        .and_then(|_| self.reactive.pending_count())
                        .map(|pending_mutations| ApplyFrameSummary { pending_mutations })
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ApplyFramesBatch { frames, reply } => {
                    let res = self
                        .reactive
                        .apply_frames_batch(frames)
                        .and_then(|outcome| {
                            self.settled_requests.record(&outcome.settled_request_ids);
                            self.reactive.pending_count()
                        })
                        .map(|pending_mutations| ApplyFrameSummary { pending_mutations })
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::EvictSlice { slice, reply } => {
                    self.sync_epochs.bump_slice(&slice);
                    let res = self
                        .reactive
                        .evict_slice(&slice)
                        .and_then(|_| {
                            let _ = self.reactive.remove_channels_for_slice(&slice.0)?;
                            self.reactive.remove_channel_cache(&slice.0)?;
                            self.reactive.pending_count()
                        })
                        .map(|pending_mutations| ApplyFrameSummary { pending_mutations })
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ApplySchema { schema, reply } => {
                    let res = self.reactive.apply_schema(schema).map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::BuildSubscriptions {
                    desired_slices,
                    reply,
                } => {
                    let res = self
                        .reactive
                        .build_subscriptions(&desired_slices)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::Cursor { slice, reply } => {
                    let res = self.reactive.cursor(&slice).map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::PendingCount { reply } => {
                    let res = self.reactive.pending_count().map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ActiveSlices { reply } => {
                    let res = self.reactive.active_slices().map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ReadAllRows { reply } => {
                    let res = self.reactive.read_all_rows().map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ReadChannelCache { channel, reply } => {
                    let res = if self.is_channel_revoked(&channel) {
                        Ok(None)
                    } else {
                        self.reactive
                            .read_channel_cache(&channel)
                            .map_err(ClientError::from)
                    };
                    let _ = reply.send(res);
                }
                ActorCmd::ReadChannelCacheRecord { channel, reply } => {
                    let res = if self.is_channel_revoked(&channel) {
                        Ok(None)
                    } else {
                        self.reactive
                            .read_channel_cache_record(&channel)
                            .map_err(ClientError::from)
                    };
                    let _ = reply.send(res);
                }
                ActorCmd::InspectChannelSyncDigests {
                    slice,
                    digests,
                    expected_global_epoch,
                    expected_slice_epoch,
                    reply,
                } => {
                    let res = if !self.sync_epochs.matches_opt(
                        slice.as_ref(),
                        expected_global_epoch,
                        expected_slice_epoch,
                    ) {
                        Ok(None)
                    } else {
                        let allowed: Vec<(String, String, i64)> = digests
                            .into_iter()
                            .filter(|(ch, _, _)| !self.is_channel_revoked(ch))
                            .collect();
                        self.reactive
                            .prepare_channel_sync_digests(
                                slice.as_ref().map(|s| s.0.as_str()),
                                &allowed,
                            )
                            .map(Some)
                            .map_err(ClientError::from)
                    };
                    let _ = reply.send(res);
                }
                ActorCmd::TouchChannelCache { channel } => {
                    if !self.is_channel_revoked(&channel) {
                        let _ = self.reactive.touch_channel_cache(&channel);
                    }
                }
                ActorCmd::WriteChannelCache {
                    channel,
                    generation,
                    state,
                    reply,
                } => {
                    let res = if self.is_channel_revoked(&channel) {
                        Ok(())
                    } else {
                        self.reactive
                            .write_channel_cache(&channel, &generation, &state)
                            .map_err(ClientError::from)
                    };
                    let _ = reply.send(res);
                }
                ActorCmd::WriteSyncedChannelCache {
                    channel,
                    owner_slice,
                    generation,
                    seq,
                    state,
                    expected_used_at,
                    expected_global_epoch,
                    expected_slice_epoch,
                    reply,
                } => {
                    let res = if !self.sync_epochs.matches_opt(
                        owner_slice.as_ref(),
                        expected_global_epoch,
                        expected_slice_epoch,
                    ) || self.is_channel_revoked(&channel)
                        || self.is_channel_active(&channel)
                    {
                        Ok(SyncedChannelCacheWrite::Skipped)
                    } else {
                        self.reactive
                            .write_synced_channel_cache_checked(
                                &channel,
                                owner_slice.as_ref().map(|s| s.0.as_str()),
                                &generation,
                                seq,
                                &state,
                                expected_used_at,
                            )
                            .map_err(ClientError::from)
                    };
                    let _ = reply.send(res);
                }
                ActorCmd::RemoveChannelsForSlice {
                    slice,
                    record_revoked,
                    reply,
                } => {
                    self.sync_epochs.bump_slice(&slice);
                    let res = self
                        .reactive
                        .remove_channels_for_slice(&slice.0)
                        .inspect(|removed| {
                            if record_revoked {
                                self.mark_slice_channels_revoked(&slice, removed.clone());
                            }
                        })
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::RemoveChannelCache { channel, reply } => {
                    let res = self
                        .reactive
                        .remove_channel_cache(&channel)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::RemoveChannelCaches { channels, reply } => {
                    let res = self
                        .reactive
                        .remove_channel_caches(&channels)
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::ClearChannelCache { reply } => {
                    self.sync_epochs.bump_global();
                    let res = self
                        .reactive
                        .clear_channel_cache()
                        .map_err(ClientError::from);
                    let _ = reply.send(res);
                }
                ActorCmd::Shutdown { reply } => {
                    self.reactive.clear_subscriptions();
                    let _ = reply.send(());
                    break;
                }
            }
        }
        self.reactive.clear_subscriptions();
    }
}

/// Explicit per-slice wire sync lifecycle for an active session.
#[derive(Debug)]
enum SlicePhase {
    /// Subscribed on wire, awaiting server authorization (`Ready` / `SliceRevoked`).
    PendingAuth { resumed_from_cursor: bool },
    /// Authorized and awaiting `SnapshotBegin`.
    AwaitingSnapshot,
    /// Buffering snapshot frames until `SnapshotPart` or `SnapshotEnd` hands them to SQLite.
    StreamingSnapshot(Vec<ServerFrame>),
    /// Authorized with local rows, still applying the backlog the server sends after a
    /// resume or a snapshot. Ends when `CaughtUp` arrives.
    CatchingUp,
    /// The server said `CaughtUp`: every later frame for the slice is live.
    Synced,
}

struct SessionState {
    slice_manager: Arc<StdMutex<SliceManager>>,
    slices: BTreeMap<SliceId, SlicePhase>,
    evicted: BTreeSet<SliceId>,
}

impl SessionState {
    fn new(slice_manager: Arc<StdMutex<SliceManager>>, slices_granted: &[SliceId]) -> Self {
        slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth = SessionAuth::from_ready(slices_granted);
        Self {
            slice_manager,
            slices: BTreeMap::new(),
            evicted: BTreeSet::new(),
        }
    }

    fn is_identity(&self) -> bool {
        self.slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth
            .is_identity()
    }

    fn allows_subscribe(&self, slice: &SliceId) -> bool {
        self.slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth
            .allows_subscribe(slice)
    }

    fn is_subscribed(&self, slice: &SliceId) -> bool {
        self.slices.contains_key(slice)
    }

    fn active_slices(&self) -> Vec<SliceId> {
        self.slices.keys().cloned().collect()
    }

    fn synced_slices(&self) -> Vec<SliceId> {
        self.slices
            .iter()
            .filter(|(_, phase)| matches!(phase, SlicePhase::Synced))
            .map(|(slice, _)| slice.clone())
            .collect()
    }

    fn all_synced(&self) -> bool {
        self.slices
            .values()
            .all(|phase| matches!(phase, SlicePhase::Synced))
    }

    fn mark_subscribed(&mut self, sub: &SliceSubscription) {
        let is_granted = self
            .slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth
            .contains_granted(&sub.slice);
        let phase = if is_granted {
            if sub.cursor.is_some() {
                SlicePhase::CatchingUp
            } else {
                SlicePhase::AwaitingSnapshot
            }
        } else {
            SlicePhase::PendingAuth {
                resumed_from_cursor: sub.cursor.is_some(),
            }
        };
        self.slices.insert(sub.slice.clone(), phase);
    }

    fn mark_unsubscribed(&mut self, slice: &SliceId) {
        self.slices.remove(slice);
    }

    fn mark_evicted(&mut self, slice: SliceId) {
        self.evicted.insert(slice);
    }

    fn is_evicted(&self, slice: &SliceId) -> bool {
        self.evicted.contains(slice)
    }

    fn clear_evicted_for(&mut self, slices: &[SliceId]) -> bool {
        let mut removed_any = false;
        for slice in slices {
            if self.evicted.remove(slice) {
                removed_any = true;
            }
        }
        removed_any
    }

    fn active_granted_for_store(&self) -> Vec<SliceId> {
        let mgr = self.slice_manager.lock().unwrap_or_else(|p| p.into_inner());
        mgr.session_auth
            .granted_set()
            .into_iter()
            .flatten()
            .filter(|s| !self.evicted.contains(*s))
            .cloned()
            .collect()
    }

    fn begin_snapshot(&mut self, slice: &SliceId, begin: ServerFrame) {
        if let Some(phase) = self.slices.get_mut(slice) {
            *phase = SlicePhase::StreamingSnapshot(vec![begin]);
        }
    }

    /// The frames buffered for `slice`, or `None` if it isn't receiving a snapshot. It may have
    /// been unsubscribed while the server was still sending one, whose remaining frames then have
    /// to be ignored: SQLite would take them for a complete part.
    fn snapshot_buffer(&mut self, slice: &SliceId) -> Option<&mut Vec<ServerFrame>> {
        match self.slices.get_mut(slice) {
            Some(SlicePhase::StreamingSnapshot(buffer)) => Some(buffer),
            _ => None,
        }
    }

    fn on_snapshot_end(&mut self, slice: &SliceId) {
        if let Some(phase) = self.slices.get_mut(slice) {
            *phase = SlicePhase::CatchingUp;
        }
    }

    /// The server finished sending the backlog for `slice`. Returns whether that made it synced:
    /// a slice still waiting for authorization or a snapshot stays where it is.
    fn on_caught_up(&mut self, slice: &SliceId) -> bool {
        let Some(phase @ SlicePhase::CatchingUp) = self.slices.get_mut(slice) else {
            return false;
        };
        *phase = SlicePhase::Synced;
        true
    }

    fn on_resync_required(&mut self, slice: &SliceId) {
        let is_granted = self
            .slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth
            .contains_granted(slice);
        if let Some(phase) = self.slices.get_mut(slice) {
            *phase = if is_granted {
                SlicePhase::AwaitingSnapshot
            } else {
                SlicePhase::PendingAuth {
                    resumed_from_cursor: false,
                }
            };
        }
    }

    fn on_ready(&mut self, slices_granted: Vec<SliceId>) {
        let mut mgr = self.slice_manager.lock().unwrap_or_else(|p| p.into_inner());
        mgr.session_auth.on_ready(slices_granted);
        if !mgr.session_auth.is_identity() {
            self.evicted.clear();
            self.slices
                .retain(|s, _| mgr.session_auth.contains_granted(s));
        }
        for (slice, phase) in &mut self.slices {
            if let SlicePhase::PendingAuth {
                resumed_from_cursor,
            } = *phase
            {
                if mgr.session_auth.contains_granted(slice) {
                    *phase = if resumed_from_cursor {
                        SlicePhase::CatchingUp
                    } else {
                        SlicePhase::AwaitingSnapshot
                    };
                }
            }
        }
    }

    fn on_slice_revoked(&mut self, slice: &SliceId) {
        self.slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .session_auth
            .on_slice_revoked(slice);
        self.slices.remove(slice);
        self.evicted.remove(slice);
    }

    fn on_error(&mut self, code: &str, message: &str) {
        if !matches!(code, "forbidden_slice" | "auth_error") {
            return;
        }
        let mut mgr = self.slice_manager.lock().unwrap_or_else(|p| p.into_inner());
        let matches_msg = |s: &SliceId, auth: &SessionAuth| {
            !auth.contains_granted(s)
                && (message.contains(&format!("{s:?}")) || message.contains(&s.0))
        };
        let mut matched: Vec<SliceId> = self
            .slices
            .keys()
            .filter(|s| matches_msg(s, &mgr.session_auth))
            .cloned()
            .collect();
        for s in mgr.pinned.iter().chain(mgr.entries.keys()) {
            if matches_msg(s, &mgr.session_auth) && !matched.contains(s) {
                matched.push(s.clone());
            }
        }
        for s in &matched {
            self.slices.remove(s);
        }
        mgr.session_auth.mark_rejected_all(matched);
    }
}

struct GraceExpiry {
    generation: u64,
    priority: u8,
    abort_handle: AbortHandle,
}

enum SliceRetention {
    /// One or more live [`SliceHandle`]s hold this slice (invariant: `!handles.is_empty()`).
    Active {
        handles: BTreeMap<u64, SliceOptions>,
        /// Maximum TTL seen across active/released handles in the current refcount>0 cycle.
        cycle_max_ttl: Option<Duration>,
    },
    /// Refcount reached zero with a non-zero TTL; slice stays subscribed until expiry fires.
    GraceTtl(GraceExpiry),
}

impl SliceRetention {
    fn effective_priority(&self) -> u8 {
        match self {
            SliceRetention::Active { handles, .. } => {
                handles.values().map(|o| o.priority).min().unwrap_or(0)
            }
            SliceRetention::GraceTtl(grace) => grace.priority,
        }
    }

    fn abort_timer_if_grace(&self) {
        if let SliceRetention::GraceTtl(grace) = self {
            grace.abort_handle.abort();
        }
    }
}

/// Explicit source of pinned priority-0 slices: either the token provider's session default
/// or an explicit set supplied via `connect_sync` / `set_slices`.
enum PinnedSlices {
    SessionDefault(BTreeSet<SliceId>),
    Explicit(BTreeSet<SliceId>),
}

impl Default for PinnedSlices {
    fn default() -> Self {
        Self::SessionDefault(BTreeSet::new())
    }
}

impl PinnedSlices {
    fn set(&self) -> &BTreeSet<SliceId> {
        match self {
            Self::SessionDefault(s) | Self::Explicit(s) => s,
        }
    }

    fn contains(&self, slice: &SliceId) -> bool {
        self.set().contains(slice)
    }

    fn iter(&self) -> std::collections::btree_set::Iter<'_, SliceId> {
        self.set().iter()
    }

    fn set_session_default(&mut self, slices: Vec<SliceId>) {
        if matches!(self, Self::SessionDefault(_)) {
            *self = Self::SessionDefault(slices.into_iter().collect());
        }
    }

    fn remove(&mut self, slice: &SliceId) {
        match self {
            Self::SessionDefault(s) | Self::Explicit(s) => {
                s.remove(slice);
            }
        }
    }
}

/// Single authoritative session authorization state shared by [`SessionState`] and
/// [`SliceManager`] (no duplicated grant sets).
#[derive(Debug, Default)]
enum SessionAuth {
    #[default]
    Disconnected,
    Capability {
        granted: BTreeSet<SliceId>,
    },
    Identity {
        granted: BTreeSet<SliceId>,
        rejected: BTreeSet<SliceId>,
    },
}

impl SessionAuth {
    fn from_ready(slices_granted: &[SliceId]) -> Self {
        let granted: BTreeSet<SliceId> = slices_granted.iter().cloned().collect();
        if granted.is_empty() {
            Self::Identity {
                granted,
                rejected: BTreeSet::new(),
            }
        } else {
            Self::Capability { granted }
        }
    }

    fn is_identity(&self) -> bool {
        matches!(self, Self::Identity { .. })
    }

    fn granted_set(&self) -> Option<&BTreeSet<SliceId>> {
        match self {
            Self::Disconnected => None,
            Self::Capability { granted } | Self::Identity { granted, .. } => Some(granted),
        }
    }

    fn contains_granted(&self, slice: &SliceId) -> bool {
        self.granted_set().is_some_and(|g| g.contains(slice))
    }

    fn allows_subscribe(&self, slice: &SliceId) -> bool {
        match self {
            Self::Disconnected => false,
            Self::Identity { .. } => true,
            Self::Capability { granted } => granted.contains(slice),
        }
    }

    fn on_ready(&mut self, slices_granted: Vec<SliceId>) {
        let next: BTreeSet<SliceId> = slices_granted.into_iter().collect();
        match self {
            Self::Capability { granted } => *granted = next,
            Self::Identity { granted, rejected } => {
                for s in next {
                    rejected.remove(&s);
                    granted.insert(s);
                }
            }
            Self::Disconnected => {
                *self = if next.is_empty() {
                    Self::Identity {
                        granted: next,
                        rejected: BTreeSet::new(),
                    }
                } else {
                    Self::Capability { granted: next }
                };
            }
        }
    }

    fn on_slice_revoked(&mut self, slice: &SliceId) {
        match self {
            Self::Capability { granted } => {
                granted.remove(slice);
            }
            Self::Identity { granted, rejected } => {
                granted.remove(slice);
                rejected.insert(slice.clone());
            }
            Self::Disconnected => {}
        }
    }

    fn clear_rejected(&mut self, slice: &SliceId) {
        if let Self::Identity { rejected, .. } = self {
            rejected.remove(slice);
        }
    }

    fn mark_rejected_all(&mut self, slices: impl IntoIterator<Item = SliceId>) {
        if let Self::Identity { rejected, .. } = self {
            rejected.extend(slices);
        }
    }

    fn expects_slice(&self, slice: &SliceId) -> bool {
        match self {
            Self::Disconnected => false,
            Self::Capability { granted } => granted.contains(slice),
            Self::Identity { granted, rejected } => {
                granted.contains(slice) || !rejected.contains(slice)
            }
        }
    }
}

#[derive(Default)]
struct SliceManager {
    pinned: PinnedSlices,
    session_auth: SessionAuth,
    entries: BTreeMap<SliceId, SliceRetention>,
    pending_evictions: BTreeSet<SliceId>,
    next_handle_id: u64,
    next_grace_gen: u64,
}

impl SliceManager {
    fn is_pinned(&self, slice: &SliceId) -> bool {
        self.pinned.contains(slice)
    }

    fn is_desired(&self, slice: &SliceId) -> bool {
        self.is_pinned(slice) || self.entries.contains_key(slice)
    }

    fn set_explicit_pinned(&mut self, slices: Vec<SliceId>) {
        for s in &slices {
            self.pending_evictions.remove(s);
            self.session_auth.clear_rejected(s);
        }
        self.pinned = PinnedSlices::Explicit(slices.into_iter().collect());
    }

    fn acquire_handle(&mut self, slice: SliceId, options: SliceOptions) -> (u64, bool) {
        let was_desired = self.is_desired(&slice);
        self.pending_evictions.remove(&slice);
        self.session_auth.clear_rejected(&slice);

        let handle_id = self.next_handle_id;
        self.next_handle_id = self.next_handle_id.wrapping_add(1);

        match self.entries.entry(slice) {
            std::collections::btree_map::Entry::Occupied(mut occ) => match occ.get_mut() {
                SliceRetention::Active {
                    handles,
                    cycle_max_ttl,
                } => {
                    *cycle_max_ttl = max_opt_duration(*cycle_max_ttl, options.ttl);
                    handles.insert(handle_id, options);
                }
                SliceRetention::GraceTtl(grace) => {
                    grace.abort_handle.abort();
                    let mut handles = BTreeMap::new();
                    handles.insert(handle_id, options);
                    occ.insert(SliceRetention::Active {
                        handles,
                        cycle_max_ttl: options.ttl,
                    });
                }
            },
            std::collections::btree_map::Entry::Vacant(vac) => {
                let mut handles = BTreeMap::new();
                handles.insert(handle_id, options);
                vac.insert(SliceRetention::Active {
                    handles,
                    cycle_max_ttl: options.ttl,
                });
            }
        }
        (handle_id, !was_desired)
    }

    /// Computes `pinned_slices (priority 0) ∪ active_handle_slices (min priority) ∪ ttl_grace_slices`.
    fn resolve_desired_with_priority(&self) -> BTreeMap<SliceId, u8> {
        let mut out = BTreeMap::new();
        for slice in self.pinned.iter() {
            out.insert(slice.clone(), 0);
        }
        for (slice, retention) in &self.entries {
            let prio = retention.effective_priority();
            out.entry(slice.clone())
                .and_modify(|existing| *existing = (*existing).min(prio))
                .or_insert(prio);
        }
        out
    }

    /// Returns `true` when every desired slice with effective priority `<= max_priority` that is
    /// expected under the current session auth is present in `synced_slices` (which is sorted).
    fn all_priority_slices_synced(&self, max_priority: u8, synced_slices: &[SliceId]) -> bool {
        let is_synced = |slice: &SliceId| synced_slices.binary_search(slice).is_ok();
        for slice in self.pinned.iter() {
            if self.session_auth.expects_slice(slice) && !is_synced(slice) {
                return false;
            }
        }
        for (slice, retention) in &self.entries {
            if retention.effective_priority() <= max_priority
                && !self.pinned.contains(slice)
                && self.session_auth.expects_slice(slice)
                && !is_synced(slice)
            {
                return false;
            }
        }
        true
    }

    fn reset_session(&mut self) {
        self.session_auth = SessionAuth::Disconnected;
    }

    fn abort_all_timers(&mut self) {
        for retention in self.entries.values() {
            retention.abort_timer_if_grace();
        }
        self.entries.clear();
        self.pending_evictions.clear();
    }
}

fn max_opt_duration(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn apply_priorities_and_sort(
    subs: &mut [SliceSubscription],
    desired_map: &BTreeMap<SliceId, u8>,
) {
    for sub in subs.iter_mut() {
        sub.priority = desired_map.get(&sub.slice).copied().unwrap_or(0);
    }
    subs.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.slice.cmp(&b.slice)));
}

struct ActiveSupervisor {
    control_tx: mpsc::UnboundedSender<SupervisorControl>,
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

/// Explicit lifecycle state of [`ClientInner`], replacing separate `is_shutdown`,
/// `active_control_tx`, and `supervisor` fields so impossible combinations cannot exist.
enum ClientState {
    LocalOnly,
    Syncing(ActiveSupervisor),
    Closed,
}

struct StopSignal {
    session_stop: watch::Receiver<bool>,
    client_shutdown: watch::Receiver<bool>,
}

impl StopSignal {
    fn is_stopped(&self) -> bool {
        *self.session_stop.borrow() || *self.client_shutdown.borrow()
    }

    async fn wait(&mut self) {
        if self.is_stopped() {
            return;
        }
        loop {
            tokio::select! {
                res = self.session_stop.changed() => {
                    if res.is_err() || *self.session_stop.borrow() {
                        return;
                    }
                }
                res = self.client_shutdown.changed() => {
                    if res.is_err() || *self.client_shutdown.borrow() {
                        return;
                    }
                }
            }
        }
    }
}

struct ClientInner {
    actor_tx: mpsc::UnboundedSender<ActorCmd>,
    read_pool: Option<Arc<ReadPool>>,
    channel_cache_max_bytes: u64,
    max_synced_channel_bytes: AtomicU64,
    pending_channel_sync: Arc<StdMutex<PendingChannelSyncQueue>>,
    revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
    state: StdMutex<ClientState>,
    lifecycle_lock: AsyncMutex<()>,
    slice_manager: Arc<StdMutex<SliceManager>>,
    channel_manager: Arc<StdMutex<ChannelManager>>,
    runtime_handle: tokio::runtime::Handle,
    status_tx: watch::Sender<SyncStatus>,
    shutdown_tx: watch::Sender<bool>,
    settled_requests: Arc<SettledRequestTracker>,
    send_queue: SendQueue,
    actor_handle: StdMutex<Option<std::thread::JoinHandle<()>>>,
}

impl ClientInner {
    fn is_closed(&self) -> bool {
        matches!(
            *self.state.lock().unwrap_or_else(|p| p.into_inner()),
            ClientState::Closed
        )
    }

    fn active_control_tx(
        &self,
    ) -> Result<Option<mpsc::UnboundedSender<SupervisorControl>>, ClientError> {
        match &*self.state.lock().unwrap_or_else(|p| p.into_inner()) {
            ClientState::Closed => Err(ClientError::Closed),
            ClientState::LocalOnly => Ok(None),
            ClientState::Syncing(active) => Ok(Some(active.control_tx.clone())),
        }
    }

    fn take_active_supervisor_for_local(&self) -> Result<Option<ActiveSupervisor>, ClientError> {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match &*guard {
            ClientState::Closed => Err(ClientError::Closed),
            ClientState::LocalOnly => Ok(None),
            ClientState::Syncing(_) => {
                match std::mem::replace(&mut *guard, ClientState::LocalOnly) {
                    ClientState::Syncing(active) => Ok(Some(active)),
                    _ => unreachable!(),
                }
            }
        }
    }

    fn mark_closed(&self) -> Option<ActiveSupervisor> {
        let mut guard = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match std::mem::replace(&mut *guard, ClientState::Closed) {
            ClientState::Syncing(active) => Some(active),
            ClientState::LocalOnly | ClientState::Closed => None,
        }
    }
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        let _ = self.mark_closed();
        let _ = self.shutdown_tx.send(true);
        if let Some(pool) = &self.read_pool {
            pool.close();
        }
        self.slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .abort_all_timers();
    }
}

/// Async reconnecting WarpSync client backed by a dedicated SQLite actor thread,
/// an optional concurrent WAL read pool for file-backed DBs, and an attachable WebSocket
/// sync supervisor task.
#[derive(Clone)]
pub struct WarpSyncClient {
    inner: Arc<ClientInner>,
}

impl WarpSyncClient {
    /// Opens the local SQLite store immediately (offline-first) without starting any network
    /// connection, applying `config.schema` and creating a WAL read pool for file-backed DBs.
    ///
    /// Local queries, local writes, reactive subscriptions, and interactive transactions work
    /// immediately while offline. Call [`Self::connect_sync`] to attach live WebSocket sync.
    pub async fn open_local(config: LocalClientConfig) -> Result<Self, ClientError> {
        let settled_requests = Arc::new(SettledRequestTracker::new());
        let actor_settled_requests = Arc::clone(&settled_requests);
        let revoked_channels = Arc::new(StdMutex::new(RevokedChannelsState::default()));
        let actor_revoked_channels = Arc::clone(&revoked_channels);
        let sync_epochs = Arc::new(ChannelSyncEpochs::default());
        let actor_sync_epochs = Arc::clone(&sync_epochs);
        let channel_manager = Arc::new(StdMutex::new(ChannelManager::default()));
        let actor_channel_manager = Arc::clone(&channel_manager);
        let (actor_tx, actor_rx) = mpsc::unbounded_channel::<ActorCmd>();
        let (init_tx, init_rx) = oneshot::channel::<Result<usize, ClientError>>();

        let db_path = config.db_path.clone();
        let db_path_for_pool = config.db_path;
        let schema = config.schema;
        let slice_tables: Option<BTreeMap<String, Vec<String>>> = if config.slice_tables.is_empty() {
            None
        } else {
            Some(config.slice_tables.into_iter().collect())
        };
        let read_pool_size = config.read_pool_size;
        let channel_cache_max_bytes = config
            .channel_cache_max_bytes
            .unwrap_or(DEFAULT_CHANNEL_CACHE_MAX_BYTES);

        let actor_join = std::thread::Builder::new()
            .name("warpsync-sqlite".to_string())
            .spawn(move || {
                let store_res = match (db_path, slice_tables) {
                    (Some(path), Some(st)) => {
                        SqliteClientStore::open_with_slice_tables(path, schema, st)
                    }
                    (Some(path), None) => SqliteClientStore::open(path, schema),
                    (None, Some(st)) => {
                        SqliteClientStore::open_in_memory_with_slice_tables(schema, st)
                    }
                    (None, None) => SqliteClientStore::open_in_memory(schema),
                };
                let mut store = match store_res {
                    Ok(store) => store,
                    Err(err) => {
                        let _ = init_tx.send(Err(ClientError::Sqlite(err)));
                        return;
                    }
                };
                store.set_channel_cache_max_bytes(channel_cache_max_bytes);
                if channel_cache_max_bytes == 0 {
                    if let Err(err) = store.clear_channel_cache() {
                        let _ = init_tx.send(Err(ClientError::Sqlite(err)));
                        return;
                    }
                }
                let initial_pending = match store.pending_count() {
                    Ok(count) => count,
                    Err(err) => {
                        let _ = init_tx.send(Err(ClientError::Sqlite(err)));
                        return;
                    }
                };
                let reactive = ReactiveSqliteClient::new(store);
                let _ = init_tx.send(Ok(initial_pending));
                SqliteActor::new(
                    reactive,
                    actor_settled_requests,
                    actor_revoked_channels,
                    actor_channel_manager,
                    actor_sync_epochs,
                )
                .run(actor_rx);
            })
            .map_err(|err| {
                ClientError::Transport(format!("failed to spawn sqlite actor thread: {err}"))
            })?;

        let initial_pending = match init_rx.await {
            Ok(Ok(count)) => count,
            Ok(Err(err)) => {
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = actor_join.join();
                })
                .await;
                return Err(err);
            }
            Err(_) => {
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = actor_join.join();
                })
                .await;
                return Err(ClientError::Closed);
            }
        };

        let read_pool = if let Some(path) = db_path_for_pool {
            if read_pool_size > 0 {
                let pool_res = tokio::task::spawn_blocking(move || {
                    ReadPool::open(&path, read_pool_size)
                })
                .await
                .map_err(|err| {
                    ClientError::Transport(format!("failed to open sqlite read pool: {err}"))
                })?;
                match pool_res {
                    Ok(pool) => Some(Arc::new(pool)),
                    Err(err) => {
                        let (reply, rx) = oneshot::channel();
                        if actor_tx.send(ActorCmd::Shutdown { reply }).is_ok() {
                            let _ = rx.await;
                        }
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = actor_join.join();
                        })
                        .await;
                        return Err(err);
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        let initial_status = SyncStatus {
            state: ConnectionState::Disconnected,
            connected: false,
            active_slices: Vec::new(),
            synced_slices: Vec::new(),
            pending_mutations: initial_pending,
            reconnect_attempts: 0,
            last_error: None,
        };

        let (status_tx, _status_rx) = watch::channel(initial_status);
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let slice_manager = Arc::new(StdMutex::new(SliceManager::default()));
        let runtime_handle = tokio::runtime::Handle::current();

        Ok(Self {
            inner: Arc::new(ClientInner {
                actor_tx,
                read_pool,
                channel_cache_max_bytes,
                max_synced_channel_bytes: AtomicU64::new(DEFAULT_MAX_SYNCED_CHANNEL_BYTES),
                pending_channel_sync: Arc::new(StdMutex::new(PendingChannelSyncQueue::default())),
                revoked_channels,
                sync_epochs,
                state: StdMutex::new(ClientState::LocalOnly),
                lifecycle_lock: AsyncMutex::new(()),
                slice_manager,
                channel_manager,
                runtime_handle,
                status_tx,
                shutdown_tx,
                settled_requests,
                send_queue: SendQueue::new(),
                actor_handle: StdMutex::new(Some(actor_join)),
            }),
        })
    }

    /// Attaches (or replaces) the background WebSocket sync supervisor against the existing
    /// local SQLite actor and read pool.
    ///
    /// If a sync supervisor is already running, it is stopped cleanly first without touching the
    /// SQLite actor, read pool, or active reactive subscriptions.
    pub async fn connect_sync(&self, config: SyncSessionConfig) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }

        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        if let Some(prev) = self.inner.take_active_supervisor_for_local()? {
            let _ = prev.stop_tx.send(true);
            let _ = prev.handle.await;
        }

        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }

        self.inner
            .max_synced_channel_bytes
            .store(config.max_synced_channel_bytes, Ordering::Release);

        if !config.initial_slices.is_empty() {
            let mut mgr = self
                .inner
                .slice_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            mgr.set_explicit_pinned(config.initial_slices.clone());
        }

        let (stop_tx, stop_rx) = watch::channel(false);
        let (control_tx, control_rx) = mpsc::unbounded_channel();

        let supervisor_ctx = SupervisorContext {
            config,
            channel_cache_max_bytes: self.inner.channel_cache_max_bytes,
            pending_channel_sync: Arc::clone(&self.inner.pending_channel_sync),
            actor_tx: self.inner.actor_tx.clone(),
            slice_manager: Arc::clone(&self.inner.slice_manager),
            channel_manager: Arc::clone(&self.inner.channel_manager),
            revoked_channels: Arc::clone(&self.inner.revoked_channels),
            sync_epochs: Arc::clone(&self.inner.sync_epochs),
            status_tx: self.inner.status_tx.clone(),
            stop: StopSignal {
                session_stop: stop_rx,
                client_shutdown: self.inner.shutdown_tx.subscribe(),
            },
            control_rx,
        };

        let mut guard = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if matches!(*guard, ClientState::Closed) {
            return Err(ClientError::Closed);
        }
        update_status(&self.inner.status_tx, |s| {
            s.state = ConnectionState::Connecting;
            s.connected = false;
            s.synced_slices.clear();
            s.reconnect_attempts = 0;
            s.last_error = None;
        });
        let handle = tokio::spawn(run_supervisor(supervisor_ctx));
        *guard = ClientState::Syncing(ActiveSupervisor {
            control_tx,
            stop_tx,
            handle,
        });
        Ok(())
    }

    /// Cleanly stops ONLY the WebSocket sync supervisor task and resets status to
    /// [`ConnectionState::Disconnected`], keeping the local SQLite actor, read pool, reactive
    /// subscriptions, and local reads/writes alive.
    pub async fn disconnect_sync(&self) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }

        let _lifecycle = self.inner.lifecycle_lock.lock().await;
        if let Some(active) = self.inner.take_active_supervisor_for_local()? {
            let _ = active.stop_tx.send(true);
            let _ = active.handle.await;
        }

        update_status(&self.inner.status_tx, |s| {
            s.state = ConnectionState::Disconnected;
            s.connected = false;
            s.active_slices.clear();
            s.synced_slices.clear();
            s.reconnect_attempts = 0;
            s.last_error = None;
        });

        Ok(())
    }

    /// Opens the local SQLite store on a dedicated OS thread and spawns the background
    /// reconnecting WebSocket supervisor task.
    pub async fn connect(
        config: WarpSyncClientConfig,
        schema: SchemaDef,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Result<Self, ClientError> {
        let slice_tables: HashMap<String, Vec<String>> = config
            .slice_tables
            .unwrap_or_default()
            .into_iter()
            .collect();
        let client = Self::open_local(LocalClientConfig {
            db_path: config.db_path,
            schema,
            slice_tables,
            read_pool_size: DEFAULT_READ_POOL_SIZE,
            channel_cache_max_bytes: config.channel_cache_max_bytes,
        })
        .await?;

        let sync_config = SyncSessionConfig {
            ws_url: config.ws_url,
            client_id: config.client_id,
            token_provider,
            initial_slices: Vec::new(),
            max_synced_channel_bytes: config.max_synced_channel_bytes,
            initial_backoff: config.initial_backoff,
            max_backoff: config.max_backoff,
            refresh_before_expiry: config.refresh_before_expiry,
            ping_interval: config.ping_interval,
            pong_timeout: config.pong_timeout,
            connect_timeout: config.connect_timeout,
        };
        client.connect_sync(sync_config).await?;
        Ok(client)
    }

    /// Joins a multiplexed binary channel on the existing WarpSync WebSocket.
    ///
    /// Returns a ref-counted [`ChannelHandle`] and an unbounded stream of [`ChannelEvent`]s.
    /// If the client is currently offline, the channel stays registered and joins automatically
    /// as soon as the WebSocket connects/reconnects.
    pub fn join_channel(
        &self,
        channel: impl Into<String>,
        meta: Option<JsonValue>,
    ) -> Result<(ChannelHandle, mpsc::UnboundedReceiver<ChannelEvent>), ClientError> {
        let ctrl_opt = self.inner.active_control_tx()?;
        let channel = channel.into();
        let (tx, rx) = mpsc::unbounded_channel();
        let (handle_id, is_new, already_joined) = self
            .inner
            .channel_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .register(&channel, meta.clone(), tx.clone());

        if let Some((channel_id, joined_meta)) = already_joined {
            let _ = tx.send(ChannelEvent::Joined {
                channel: channel.clone(),
                channel_id,
                meta: joined_meta,
            });
        } else if is_new {
            if let Some(ctrl_tx) = ctrl_opt {
                let _ = ctrl_tx.send(SupervisorControl::ChannelJoin {
                    channel: channel.clone(),
                    meta,
                });
            }
        }

        Ok((
            ChannelHandle {
                channel,
                handle_id,
                inner: Arc::downgrade(&self.inner),
                released: false,
            },
            rx,
        ))
    }

    /// Sends a zero-copy binary frame on a currently joined channel by name.
    pub fn send_channel_binary(
        &self,
        channel: &str,
        kind: u8,
        payload: &[u8],
    ) -> Result<(), ClientError> {
        send_channel_binary_inner(&self.inner, channel, kind, payload)
    }

    /// Executes a typed SQL query against the local SQLite database.
    ///
    /// For file-backed databases, executes concurrently on the WAL read pool without blocking the
    /// SQLite write actor thread. For `:memory:` databases, routes through the SQLite actor.
    pub async fn query(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
    ) -> Result<Vec<RowMap>, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        let sql = sql.into();
        if let Some(pool) = &self.inner.read_pool {
            let pooled = pool.checkout().await?;
            return tokio::task::spawn_blocking(move || {
                query_rows_sql_on_conn(pooled.conn(), &sql, &params).map_err(ClientError::from)
            })
            .await
            .map_err(|err| ClientError::Transport(format!("read pool task failed: {err}")))?;
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::Query { sql, params, reply })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a typed SQL query using JSON bind parameters and returns each row as a `RowMap`.
    ///
    /// For file-backed databases, executes concurrently on the WAL read pool without blocking the
    /// SQLite write actor thread. For `:memory:` databases, routes through the SQLite actor.
    pub async fn query_rows(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<Vec<RowMap>, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if let Some(pool) = &self.inner.read_pool {
            let pooled = pool.checkout().await?;
            let sql_owned = sql.to_string();
            let params_owned = params.to_vec();
            return tokio::task::spawn_blocking(move || {
                query_rows_on_conn(pooled.conn(), &sql_owned, &params_owned)
                    .map_err(ClientError::from)
            })
            .await
            .map_err(|err| ClientError::Transport(format!("read pool task failed: {err}")))?;
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::QueryRowsJson {
            sql: sql.to_string(),
            params: params.to_vec(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a typed SQL query using JSON bind parameters and returns column names + positional
    /// JSON rows.
    ///
    /// For file-backed databases, executes concurrently on the WAL read pool without blocking the
    /// SQLite write actor thread. For `:memory:` databases, routes through the SQLite actor.
    pub async fn query_raw(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<RawQueryResult, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if let Some(pool) = &self.inner.read_pool {
            let pooled = pool.checkout().await?;
            let sql_owned = sql.to_string();
            let params_owned = params.to_vec();
            return tokio::task::spawn_blocking(move || {
                query_raw_on_conn(pooled.conn(), &sql_owned, &params_owned)
                    .map_err(ClientError::from)
            })
            .await
            .map_err(|err| ClientError::Transport(format!("read pool task failed: {err}")))?;
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::QueryRaw {
            sql: sql.to_string(),
            params: params.to_vec(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Registers a reactive SQL query subscription and returns an async [`QuerySubscription`].
    pub async fn subscribe_query(
        &self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        watched_tables: Option<Vec<String>>,
    ) -> Result<QuerySubscription, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::SubscribeQuery {
            sql: sql.into(),
            params,
            watched_tables,
            reply,
        })?;
        let (id, sub_rx) = rx.await.map_err(|_| ClientError::Closed)??;
        Ok(QuerySubscription {
            id,
            rx: sub_rx,
            actor_tx: self.inner.actor_tx.downgrade(),
            unsubscribed: false,
        })
    }

    /// Registers an async table-level change listener on the dedicated SQLite actor thread.
    ///
    /// - If `tables` is `None`, emits every table touched by snapshots, live deltas, optimistic
    ///   mutations, rejections, slice revocations/evictions, and local SQL writes.
    /// - If `tables` is `Some(set)`, emits only when at least one table in `set` changes,
    ///   containing the non-empty intersection.
    pub async fn subscribe_tables(
        &self,
        tables: Option<BTreeSet<String>>,
    ) -> Result<TableChangeSubscription, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::SubscribeTables { tables, reply })?;
        let (id, sub_rx, overflow, has_overflow) = rx.await.map_err(|_| ClientError::Closed)??;
        Ok(TableChangeSubscription {
            id,
            rx: sub_rx,
            overflow,
            has_overflow,
            actor_tx: self.inner.actor_tx.downgrade(),
            unsubscribed: false,
        })
    }

    /// Executes a parameterized SQL statement against co-located local (non-synced) tables on the
    /// dedicated SQLite actor thread with authorizer protection against writes to synced or
    /// `_sync_*` tables.
    pub async fn execute_local(
        &self,
        sql: impl Into<String>,
        params: Vec<serde_json::Value>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ExecuteLocal {
            sql: sql.into(),
            params,
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a SQL batch against co-located local (non-synced) tables on the dedicated SQLite
    /// actor thread with authorizer protection against writes to synced or `_sync_*` tables.
    pub async fn execute_local_batch(
        &self,
        sql: impl Into<String>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ExecuteLocalBatch {
            sql: sql.into(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a parameterized local SQL statement once per row in `param_rows` atomically on the
    /// dedicated SQLite actor thread with authorizer protection.
    pub async fn execute_local_many(
        &self,
        sql: &str,
        param_rows: Vec<Vec<JsonValue>>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ExecuteLocalMany {
            sql: sql.to_string(),
            param_rows,
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a SQL statement without synced-table write denial (explicit test/migration escape
    /// hatch), still notifying reactive queries and table listeners.
    pub async fn execute_unchecked(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ExecuteUnchecked {
            sql: sql.to_string(),
            params: params.to_vec(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Executes a parameterized SQL statement once per row in `param_rows` without synced-table
    /// write denial (explicit test/migration escape hatch), still notifying reactive queries and
    /// table listeners.
    pub async fn execute_unchecked_many(
        &self,
        sql: &str,
        param_rows: Vec<Vec<JsonValue>>,
    ) -> Result<LocalWriteResult, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ExecuteUncheckedMany {
            sql: sql.to_string(),
            param_rows,
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Begins an interactive `BEGIN IMMEDIATE` write transaction on the dedicated SQLite actor.
    ///
    /// Dropping the returned [`WriteTxHandle`] without calling [`WriteTxHandle::commit`]
    /// automatically rolls back the transaction cleanly.
    pub async fn begin_write_tx(&self) -> Result<WriteTxHandle, ClientError> {
        let (tx_cmd_tx, tx_cmd_rx) = mpsc::unbounded_channel();
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::BeginWriteTx { tx_cmd_rx, reply })?;
        rx.await.map_err(|_| ClientError::Closed)??;
        Ok(WriteTxHandle {
            tx: Some(tx_cmd_tx),
        })
    }

    /// Begins an interactive `BEGIN DEFERRED` read transaction providing a consistent snapshot
    /// across multiple queries.
    ///
    /// For file-backed databases, checks out a read-only WAL connection from the read pool so it
    /// runs concurrently without blocking the SQLite write actor. For `:memory:` databases, runs
    /// on the SQLite actor.
    pub async fn begin_read_tx(&self) -> Result<ReadTxHandle, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if let Some(pool) = &self.inner.read_pool {
            let pooled = pool.checkout().await?;
            let pooled = tokio::task::spawn_blocking(move || -> Result<PooledConn, ClientError> {
                pooled
                    .conn()
                    .execute_batch("BEGIN DEFERRED")
                    .map_err(warpsync_sqlite::SqliteError::from)?;
                Ok(pooled)
            })
            .await
            .map_err(|err| ClientError::Transport(format!("read tx begin failed: {err}")))??;
            return Ok(ReadTxHandle {
                inner: ReadTxInner::Pooled(Box::new(AsyncMutex::new(Some(pooled)))),
            });
        }

        let (tx_cmd_tx, tx_cmd_rx) = mpsc::unbounded_channel();
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::BeginReadTx { tx_cmd_rx, reply })?;
        rx.await.map_err(|_| ClientError::Closed)??;
        Ok(ReadTxHandle {
            inner: ReadTxInner::Actor(Some(tx_cmd_tx)),
        })
    }

    /// Applies `ops` to local SQLite at once and queues the mutation, with no payload.
    ///
    /// See [`Self::mutate`].
    pub async fn mutate_optimistic(
        &self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
    ) -> Result<(), ClientError> {
        self.mutate(request_id, slice, ops, None).await
    }

    /// Applies `ops` to local SQLite at once, so reactive queries show the edit, and queues the
    /// mutation for sending.
    ///
    /// `payload` is whatever the app's sender needs to make the real write, such as the body of
    /// an API call. The queue survives restarts. [`Self::next_mutation`] hands the mutation out
    /// once `slice` has caught up with the server. The edit stays visible until the server's
    /// change tagged with `request_id` syncs back, or until the mutation is rejected.
    pub async fn mutate(
        &self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
        payload: Option<JsonValue>,
    ) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::Mutate {
            request_id,
            slice,
            ops,
            payload,
            reply,
        })?;
        let pending = rx.await.map_err(|_| ClientError::Closed)??;
        self.publish_pending_count(pending);
        self.inner.send_queue.changed.notify_waiters();
        Ok(())
    }

    /// Permanently rolls back a rejected optimistic mutation and refreshes reactive queries.
    pub async fn reject_mutation(&self, request_id: &RequestId) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::RejectMutation {
            request_id: request_id.clone(),
            reply,
        })?;
        let pending = rx.await.map_err(|_| ClientError::Closed)??;
        self.publish_pending_count(pending);
        self.inner
            .send_queue
            .finish(request_id, MutationOutcome::Rejected, Instant::now());
        Ok(())
    }

    fn publish_pending_count(&self, pending: usize) {
        self.inner.status_tx.send_if_modified(|s| {
            if s.pending_mutations != pending {
                s.pending_mutations = pending;
                true
            } else {
                false
            }
        });
    }

    /// Every mutation that has not settled yet, oldest first.
    pub async fn pending_mutations(&self) -> Result<Vec<PendingMutation>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::PendingMutations { reply })?;
        rx.await.map_err(|_| ClientError::Closed)
    }

    /// Waits for the next mutation the app should send to its server.
    ///
    /// Mutations come out oldest first, one at a time: the next is held back until the app
    /// reports on this one with [`Self::complete_mutation`]. A mutation is only handed out
    /// while its slice is connected and caught up, so the app sends it knowing the latest
    /// server state. A slice that is behind does not hold back the others.
    ///
    /// A mutation that is handed out and never completed, because the app quit, is handed out
    /// again on the next run. The server should treat a repeated `request_id` as already done.
    ///
    /// Returns `None` when [`Self::stop_sending`] is called while waiting.
    pub async fn next_mutation(&self) -> Result<Option<OutgoingMutation>, ClientError> {
        let queue = &self.inner.send_queue;
        let mut status_rx = self.subscribe_status();
        let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
        let stop_epoch = queue.stop_epoch();
        loop {
            // Register for wake-ups before looking, so a change in between is not missed.
            let changed = queue.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();

            if *shutdown_rx.borrow() || self.inner.is_closed() {
                return Err(ClientError::Closed);
            }
            if queue.stop_epoch() != stop_epoch {
                return Ok(None);
            }

            let (connected, synced) = {
                let status = status_rx.borrow_and_update();
                (status.connected, status.synced_slices.clone())
            };
            let mut retry_at = None;
            if !connected {
                queue.clear_backoff();
            } else if !synced.is_empty() {
                match queue.gate(Instant::now()) {
                    Gate::Busy => {}
                    Gate::Backoff(at) => retry_at = Some(at),
                    Gate::Open => {
                        let (reply, rx) = oneshot::channel();
                        self.send_actor(ActorCmd::NextSendable { synced, reply })?;
                        if let Some(next) = rx.await.map_err(|_| ClientError::Closed)?? {
                            match queue.try_begin(&next.mutation.request_id, stop_epoch) {
                                Begin::Started => return Ok(Some(next)),
                                Begin::Stopped => return Ok(None),
                                // Another caller took it first. Wait for it to finish.
                                Begin::Busy => continue,
                            }
                        }
                    }
                }
            }

            tokio::select! {
                _ = &mut changed => {}
                res = status_rx.changed() => {
                    if res.is_err() {
                        return Err(ClientError::Closed);
                    }
                }
                _ = shutdown_rx.changed() => return Err(ClientError::Closed),
                _ = async {
                    match retry_at {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    /// Reports what happened to a mutation from [`Self::next_mutation`], and lets the next one out.
    ///
    /// - [`MutationOutcome::Accepted`]: it is not sent again. The local edit stays until the
    ///   server's change syncs back.
    /// - [`MutationOutcome::Rejected`]: the local edit is rolled back.
    /// - [`MutationOutcome::Retry`]: it is handed out again after a delay that doubles from
    ///   half a second up to thirty seconds.
    pub async fn complete_mutation(
        &self,
        request_id: &RequestId,
        outcome: MutationOutcome,
    ) -> Result<(), ClientError> {
        match outcome {
            MutationOutcome::Accepted => {
                let (reply, rx) = oneshot::channel();
                self.send_actor(ActorCmd::AckMutation {
                    request_id: request_id.clone(),
                    reply,
                })?;
                // `false` means it settled or was dropped in the meantime, which is fine.
                rx.await.map_err(|_| ClientError::Closed)??;
            }
            // `reject_mutation` also releases the queue.
            MutationOutcome::Rejected => return self.reject_mutation(request_id).await,
            MutationOutcome::Retry => {}
        }
        self.inner
            .send_queue
            .finish(request_id, outcome, Instant::now());
        Ok(())
    }

    /// Tells the current sender to stop: a waiting [`Self::next_mutation`] returns `None`, and
    /// a mutation that was handed out but not completed goes back in the queue. Sending starts
    /// again with the next call to [`Self::next_mutation`].
    pub fn stop_sending(&self) {
        self.inner.send_queue.stop();
    }

    /// Updates the client's pinned desired slices (priority 0) and notifies the active WebSocket
    /// supervisor to subscribe newly added slices and unsubscribe removed slices immediately
    /// without reconnecting.
    ///
    /// Removed slices stop receiving live server updates while keeping local SQLite rows and
    /// cursors warm for fast incremental resume; call [`Self::evict_slice`] to wipe local rows.
    ///
    /// Works alongside [`Self::subscribe_slice`]: the effective desired slice set is
    /// `pinned_slices ∪ active_handle_slices ∪ ttl_grace_slices`.
    pub async fn set_slices(&self, slices: Vec<SliceId>) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        {
            let mut mgr = self
                .inner
                .slice_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            mgr.set_explicit_pinned(slices);
        }
        self.notify_supervisor_and_wait(SupervisorControl::SlicesChanged)
            .await
    }

    /// Acquires a ref-counted, priority-aware subscription handle for `slice`.
    ///
    /// Multiple callers may subscribe to the same `slice`. Its effective priority is the minimum
    /// (highest urgency) priority among active handles, and its effective TTL is the maximum TTL
    /// among active/released handles in the current subscription cycle.
    ///
    /// If `slice` is currently in a post-unsubscribe TTL grace period, its expiry timer is
    /// cancelled immediately, keeping local SQLite rows and cursor hot with zero round-trip.
    pub async fn subscribe_slice(
        &self,
        slice: SliceId,
        options: SliceOptions,
    ) -> Result<SliceHandle, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }

        let (handle_id, needs_notify) = {
            let mut mgr = self
                .inner
                .slice_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            mgr.acquire_handle(slice.clone(), options)
        };

        if needs_notify {
            self.notify_supervisor_and_wait(SupervisorControl::SlicesChanged)
                .await?;
        }

        Ok(SliceHandle {
            slice,
            handle_id,
            inner: Arc::downgrade(&self.inner),
            released: false,
        })
    }

    /// Explicitly unsubscribes and evicts `slice` from local SQLite state.
    ///
    /// Cancels any active TTL grace timer, drops `slice` from pinned/active subscriptions
    /// (rendering any remaining [`SliceHandle`]s for `slice` inert no-ops on release), sends
    /// `ClientFrame::Unsubscribe` if currently subscribed on the WebSocket, and deletes local
    /// SQLite rows, cursor, and pending mutations for `slice` via `ReactiveSqliteClient::evict_slice`
    /// so reactive queries and table change listeners fire immediately.
    pub async fn evict_slice(&self, slice: &SliceId) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }

        // Bump per-slice epoch and purge pending checks immediately so any in-flight or queued
        // background channel sync work for `slice` cannot write after eviction begins.
        self.inner.sync_epochs.bump_slice(slice);
        self.inner
            .pending_channel_sync
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .purge_slice(slice);

        {
            let mut mgr = self
                .inner
                .slice_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(retention) = mgr.entries.remove(slice) {
                retention.abort_timer_if_grace();
            }
            mgr.pinned.remove(slice);
            mgr.session_auth.clear_rejected(slice);
            mgr.pending_evictions.insert(slice.clone());
        }

        self.notify_supervisor_and_wait(SupervisorControl::SlicesChanged)
            .await?;

        // If disconnected/offline when called, ensure local SQLite eviction completes immediately
        // before returning.
        let still_pending = {
            let mut mgr = self
                .inner
                .slice_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if !mgr.is_desired(slice) {
                mgr.pending_evictions.remove(slice)
            } else {
                false
            }
        };
        if still_pending {
            let summary = actor_evict_slice(&self.inner.actor_tx, slice.clone()).await?;
            update_status(&self.inner.status_tx, |s| {
                s.pending_mutations = summary.pending_mutations;
            });
        }

        Ok(())
    }

    /// Applies an updated declarative SQLite schema. If breaking table changes trigger a resync,
    /// instructs the active WebSocket supervisor to re-subscribe active slices cleanly with `cursor: None`.
    pub async fn apply_schema(&self, schema: SchemaDef) -> Result<SchemaDiffReport, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ApplySchema { schema, reply })?;
        let report = rx.await.map_err(|_| ClientError::Closed)??;
        if report.resync_triggered {
            let _ = self
                .notify_supervisor_and_wait(SupervisorControl::ForceResubscribe)
                .await;
        }
        Ok(report)
    }

    /// Returns the stored cursor for `slice`, if any.
    pub async fn cursor(&self, slice: &SliceId) -> Result<Option<Cursor>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::Cursor {
            slice: slice.clone(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Returns the number of currently pending optimistic mutations in SQLite.
    pub async fn pending_count(&self) -> Result<usize, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::PendingCount { reply })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Returns the active slices currently recorded in SQLite.
    pub async fn active_slices(&self) -> Result<Vec<SliceId>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ActiveSlices { reply })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Reads all visible rows across every table in the local SQLite schema.
    pub async fn read_all_rows(&self) -> Result<BTreeMap<RowKey, RowMap>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ReadAllRows { reply })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Reads the cached binary state and generation for `channel` from SQLite, updating `used_at`
    /// for LRU retention.
    ///
    /// For file-backed databases with a WAL read pool, reads concurrently from the read pool
    /// without blocking the SQLite write actor and queues an asynchronous LRU touch on the actor
    /// (FIFO-ordered before any subsequent cache writes).
    pub async fn read_channel_cache(
        &self,
        channel: &str,
    ) -> Result<Option<ChannelCacheEntry>, ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if self.inner.channel_cache_max_bytes == 0 {
            return Ok(None);
        }
        if self
            .inner
            .revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(channel)
        {
            return Ok(None);
        }
        if let Some(pool) = &self.inner.read_pool {
            let pooled = pool.checkout().await?;
            let channel_owned = channel.to_string();
            let entry = tokio::task::spawn_blocking(move || {
                read_channel_cache_on_conn(pooled.conn(), &channel_owned).map_err(ClientError::from)
            })
            .await
            .map_err(|err| {
                ClientError::Transport(format!("channel cache read pool task failed: {err}"))
            })??;
            if self
                .inner
                .revoked_channels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(channel)
            {
                return Ok(None);
            }
            if entry.is_some() {
                let _ = self.inner.actor_tx.send(ActorCmd::TouchChannelCache {
                    channel: channel.to_string(),
                });
            }
            return Ok(entry);
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ReadChannelCache {
            channel: channel.to_string(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Writes (upserts) `channel`'s cached generation and binary state into SQLite, enforcing the
    /// configured `channel_cache_max_bytes` LRU budget.
    ///
    /// Silently drops writes for channels currently marked revoked until a subsequent
    /// `ChannelJoined` restores access.
    pub async fn write_channel_cache(
        &self,
        channel: &str,
        generation: &str,
        state: impl Into<Vec<u8>>,
    ) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if self
            .inner
            .revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(channel)
        {
            return Ok(());
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::WriteChannelCache {
            channel: channel.to_string(),
            generation: generation.to_string(),
            state: state.into(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Removes the cached entry for `channel` from SQLite, if present.
    pub async fn remove_channel_cache(&self, channel: &str) -> Result<(), ClientError> {
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::RemoveChannelCache {
            channel: channel.to_string(),
            reply,
        })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Removes all entries from the SQLite channel disk cache and cancels any pending or
    /// in-flight background channel sync checks/pulls.
    pub async fn clear_channel_cache(&self) -> Result<(), ClientError> {
        self.inner.sync_epochs.bump_global();
        self.inner
            .pending_channel_sync
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        if let Ok(Some(ctrl_tx)) = self.inner.active_control_tx() {
            let _ = ctrl_tx.send(SupervisorControl::ChannelCacheCleared);
        }
        let (reply, rx) = oneshot::channel();
        self.send_actor(ActorCmd::ClearChannelCache { reply })?;
        rx.await.map_err(|_| ClientError::Closed)?
    }

    /// Requests background Yjs channel sync for `channels`, optionally tagging ownership under
    /// `slice` in `__warpsync_channel_slices` so `SliceRevoked` or `evict_slice` atomically
    /// reclaims cached channels owned exclusively by that slice.
    ///
    /// - Returns `Ok(())` immediately if caching or background sync is disabled
    ///   (`channel_cache_max_bytes == 0` or `max_synced_channel_bytes == 0`) or if `channels` is
    ///   empty after filtering/deduplicating.
    /// - Coalesces batches per `slice` and chunks into batches of up to 64 channels on the wire.
    /// - Safe to call while offline or connecting: queued batches are retained and automatically
    ///   executed once the WebSocket connects.
    pub async fn sync_channels(
        &self,
        channels: Vec<String>,
        slice: Option<SliceId>,
    ) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        let max_bytes = self.inner.max_synced_channel_bytes.load(Ordering::Acquire);
        if effective_max_synced_channel_bytes(max_bytes, self.inner.channel_cache_max_bytes) == 0 {
            return Ok(());
        }
        let mut deduped = Vec::with_capacity(channels.len());
        let mut seen = HashSet::with_capacity(channels.len());
        for ch in channels {
            if !ch.is_empty() && seen.insert(ch.clone()) {
                deduped.push(ch);
            }
        }
        if deduped.is_empty() {
            return Ok(());
        }
        self.inner
            .pending_channel_sync
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .enqueue(slice, deduped);
        if let Some(ctrl_tx) = self.inner.active_control_tx()? {
            let _ = ctrl_tx.send(SupervisorControl::ChannelSyncRequested);
        }
        Ok(())
    }

    /// Returns a snapshot of the current [`SyncStatus`].
    pub fn status(&self) -> SyncStatus {
        self.inner.status_tx.borrow().clone()
    }

    /// Returns a [`watch::Receiver`] notified whenever [`SyncStatus`] changes.
    pub fn subscribe_status(&self) -> watch::Receiver<SyncStatus> {
        self.inner.status_tx.subscribe()
    }

    /// Waits until the client is connected and every subscribed slice is synced, or until `timeout` elapses.
    pub async fn wait_synced(&self, timeout: Duration) -> Result<(), ClientError> {
        let mut rx = self.subscribe_status();
        let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
        let fut = async {
            loop {
                if *shutdown_rx.borrow() {
                    return Err(ClientError::Closed);
                }
                {
                    let st = rx.borrow_and_update();
                    if st.state == ConnectionState::Synced && st.connected {
                        return Ok(());
                    }
                }
                tokio::select! {
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(ClientError::Closed);
                        }
                    }
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return Err(ClientError::Closed);
                        }
                    }
                }
            }
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// Waits until `slice` has completed its initial snapshot / sync on the current connection
    /// (or is already present in `status().synced_slices`), returning `Err(ClientError::Timeout)`
    /// on deadline or `Err(ClientError::Closed)` if the client shuts down.
    pub async fn wait_for_slice(
        &self,
        slice: &SliceId,
        timeout: Duration,
    ) -> Result<(), ClientError> {
        let mut rx = self.subscribe_status();
        let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
        let fut = async {
            loop {
                if *shutdown_rx.borrow() {
                    return Err(ClientError::Closed);
                }
                {
                    let st = rx.borrow_and_update();
                    if st.connected && st.synced_slices.iter().any(|s| s == slice) {
                        return Ok(());
                    }
                }
                tokio::select! {
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(ClientError::Closed);
                        }
                    }
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return Err(ClientError::Closed);
                        }
                    }
                }
            }
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// Returns `true` if `request_id` has recently been observed as committed into local SQLite
    /// (via an incoming `Tx` delta or `SnapshotEnd.settled_request_ids`).
    pub fn is_request_settled(&self, request_id: &str) -> bool {
        self.inner.settled_requests.is_settled(request_id)
    }

    /// Waits until every request ID in `request_ids` has been observed as committed into local
    /// SQLite (via incoming `Tx` deltas or `SnapshotEnd.settled_request_ids`), returning
    /// `Err(ClientError::Timeout)` on deadline or `Err(ClientError::Closed)` if the client shuts down.
    pub async fn wait_for_requests(
        &self,
        request_ids: &[String],
        timeout: Duration,
    ) -> Result<(), ClientError> {
        if request_ids.is_empty() {
            return Ok(());
        }
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        if self.inner.settled_requests.all_settled(request_ids) {
            return Ok(());
        }
        let mut rx = self.inner.settled_requests.subscribe();
        let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
        let fut = async {
            loop {
                if *shutdown_rx.borrow() {
                    return Err(ClientError::Closed);
                }
                let _ = rx.borrow_and_update();
                if self.inner.settled_requests.all_settled(request_ids) {
                    return Ok(());
                }
                tokio::select! {
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(ClientError::Closed);
                        }
                    }
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return Err(ClientError::Closed);
                        }
                    }
                }
            }
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// Waits until every currently desired slice with `priority <= max_priority` is present in
    /// `status().synced_slices` on the current connection.
    ///
    /// For example, `wait_for_priority(1, ...)` resolves as soon as priority 0 and priority 1
    /// slices finish syncing, without waiting for lower-priority background/history slices.
    pub async fn wait_for_priority(
        &self,
        max_priority: u8,
        timeout: Duration,
    ) -> Result<(), ClientError> {
        let mut rx = self.subscribe_status();
        let mut shutdown_rx = self.inner.shutdown_tx.subscribe();
        let fut = async {
            loop {
                if *shutdown_rx.borrow() {
                    return Err(ClientError::Closed);
                }
                {
                    let st = rx.borrow_and_update();
                    if st.connected {
                        let ready = self
                            .inner
                            .slice_manager
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .all_priority_slices_synced(max_priority, &st.synced_slices);
                        if ready {
                            return Ok(());
                        }
                    }
                }
                tokio::select! {
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(ClientError::Closed);
                        }
                    }
                    res = shutdown_rx.changed() => {
                        if res.is_err() || *shutdown_rx.borrow() {
                            return Err(ClientError::Closed);
                        }
                    }
                }
            }
        };

        match tokio::time::timeout(timeout, fut).await {
            Ok(res) => res,
            Err(_) => Err(ClientError::Timeout),
        }
    }

    /// Gracefully closes the WebSocket connection, stops the supervisor task, clears the read
    /// pool, and joins the SQLite actor thread.
    pub async fn shutdown(&self) -> Result<(), ClientError> {
        let _ = self.inner.shutdown_tx.send(true);
        let active = self.inner.mark_closed();
        self.inner
            .slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .abort_all_timers();

        if let Some(active) = active {
            let _ = active.stop_tx.send(true);
            let _ = active.handle.await;
        }
        // Wait for any in-flight `connect_sync` / `disconnect_sync` supervisor teardown to finish
        // before closing the read pool and SQLite actor.
        let _lifecycle = self.inner.lifecycle_lock.lock().await;

        if let Some(pool) = &self.inner.read_pool {
            pool.close();
        }

        let (reply, rx) = oneshot::channel();
        if self.inner.actor_tx.send(ActorCmd::Shutdown { reply }).is_ok() {
            let _ = rx.await;
        }

        let maybe_thread = self
            .inner
            .actor_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(join_handle) = maybe_thread {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = join_handle.join();
            })
            .await;
        }

        Ok(())
    }

    fn send_actor(&self, cmd: ActorCmd) -> Result<(), ClientError> {
        if self.inner.is_closed() {
            return Err(ClientError::Closed);
        }
        self.inner
            .actor_tx
            .send(cmd)
            .map_err(|_| ClientError::Closed)
    }

    async fn notify_supervisor_and_wait(
        &self,
        make_msg: impl FnOnce(Option<oneshot::Sender<()>>) -> SupervisorControl,
    ) -> Result<(), ClientError> {
        notify_supervisor_and_wait_inner(&self.inner, make_msg).await
    }
}

async fn notify_supervisor_and_wait_inner(
    inner: &ClientInner,
    make_msg: impl FnOnce(Option<oneshot::Sender<()>>) -> SupervisorControl,
) -> Result<(), ClientError> {
    let Some(ctrl_tx) = inner.active_control_tx()? else {
        return Ok(());
    };
    let was_connected = inner.status_tx.borrow().connected;
    if was_connected {
        let (ack_tx, ack_rx) = oneshot::channel();
        if ctrl_tx.send(make_msg(Some(ack_tx))).is_err() {
            return Ok(());
        }
        let mut status_rx = inner.status_tx.subscribe();
        let mut shutdown_rx = inner.shutdown_tx.subscribe();
        tokio::select! {
            _ = ack_rx => {}
            _ = status_rx.wait_for(|s| !s.connected) => {}
            _ = shutdown_rx.wait_for(|&shut| shut) => {}
        }
    } else {
        let _ = ctrl_tx.send(make_msg(None));
    }
    Ok(())
}

/// Decrements a slice handle's refcount. When the refcount reaches zero:
/// - If `force_evict` is `true`, queues immediate unsubscription + local SQLite eviction (bypassing
///   any configured TTL grace timer).
/// - Else if a non-zero TTL was configured in this cycle, schedules a TTL grace timer that
///   unsubscribes and evicts local SQLite rows on expiry.
/// - Else (`ttl: None`), triggers immediate WS unsubscription while keeping local SQLite rows and
///   cursor warm for fast incremental resume.
///
/// Returns `true` if the supervisor should be notified immediately.
fn release_slice_handle_locked(
    inner: &Arc<ClientInner>,
    slice: &SliceId,
    handle_id: u64,
    force_evict: bool,
) -> bool {
    if inner.is_closed() {
        return false;
    }

    let mut mgr = inner
        .slice_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let (released_opts, effective_ttl) = {
        let Some(SliceRetention::Active {
            handles,
            cycle_max_ttl,
        }) = mgr.entries.get_mut(slice)
        else {
            return false;
        };
        let Some(released_opts) = handles.remove(&handle_id) else {
            return false;
        };
        if !handles.is_empty() {
            return false;
        }
        let effective_ttl = if force_evict {
            None
        } else {
            cycle_max_ttl.filter(|d| !d.is_zero())
        };
        (released_opts, effective_ttl)
    };

    match effective_ttl {
        None => {
            mgr.entries.remove(slice);
            if !mgr.is_pinned(slice) {
                if force_evict {
                    mgr.pending_evictions.insert(slice.clone());
                }
                true
            } else {
                false
            }
        }
        Some(ttl_duration) => {
            let generation = mgr.next_grace_gen;
            mgr.next_grace_gen = mgr.next_grace_gen.wrapping_add(1);

            let weak_inner = Arc::downgrade(inner);
            let slice_clone = slice.clone();
            let mut shutdown_rx = inner.shutdown_tx.subscribe();
            let join = inner.runtime_handle.spawn(async move {
                tokio::select! {
                    biased;
                    _ = wait_shutdown(&mut shutdown_rx) => return,
                    _ = tokio::time::sleep(ttl_duration) => {}
                }
                let Some(inner) = weak_inner.upgrade() else {
                    return;
                };
                let Ok(maybe_ctrl_tx) = inner.active_control_tx() else {
                    return;
                };
                let should_notify = {
                    let mut mgr = inner
                        .slice_manager
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let matches_gen = matches!(
                        mgr.entries.get(&slice_clone),
                        Some(SliceRetention::GraceTtl(g)) if g.generation == generation
                    );
                    if !matches_gen {
                        false
                    } else {
                        mgr.entries.remove(&slice_clone);
                        if !mgr.is_pinned(&slice_clone) {
                            mgr.pending_evictions.insert(slice_clone.clone());
                            true
                        } else {
                            false
                        }
                    }
                };
                if should_notify {
                    if let Some(ctrl_tx) = maybe_ctrl_tx {
                        let _ = ctrl_tx.send(SupervisorControl::SlicesChanged(None));
                    } else {
                        let _ = flush_offline_evictions(
                            &inner.actor_tx,
                            &inner.slice_manager,
                            &inner.status_tx,
                        )
                        .await;
                    }
                }
            });

            mgr.entries.insert(
                slice.clone(),
                SliceRetention::GraceTtl(GraceExpiry {
                    generation,
                    priority: released_opts.priority,
                    abort_handle: join.abort_handle(),
                }),
            );
            false
        }
    }
}

fn release_slice_handle_sync(inner: &Arc<ClientInner>, slice: &SliceId, handle_id: u64) {
    if release_slice_handle_locked(inner, slice, handle_id, false) {
        if let Ok(Some(ctrl_tx)) = inner.active_control_tx() {
            let _ = ctrl_tx.send(SupervisorControl::SlicesChanged(None));
        }
    }
}

async fn release_slice_handle_async(
    inner: &Arc<ClientInner>,
    slice: &SliceId,
    handle_id: u64,
    force_evict: bool,
) {
    if release_slice_handle_locked(inner, slice, handle_id, force_evict) {
        let _ = notify_supervisor_and_wait_inner(inner, |ack| {
            SupervisorControl::SlicesChanged(ack)
        })
        .await;

        if force_evict {
            let still_pending = {
                let mut mgr = inner
                    .slice_manager
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if !mgr.is_desired(slice) {
                    mgr.pending_evictions.remove(slice)
                } else {
                    false
                }
            };
            if still_pending {
                if let Ok(summary) = actor_evict_slice(&inner.actor_tx, slice.clone()).await {
                    update_status(&inner.status_tx, |s| {
                        s.pending_mutations = summary.pending_mutations;
                    });
                }
            }
        }
    }
}

struct SupervisorContext {
    config: SyncSessionConfig,
    channel_cache_max_bytes: u64,
    pending_channel_sync: Arc<StdMutex<PendingChannelSyncQueue>>,
    actor_tx: mpsc::UnboundedSender<ActorCmd>,
    slice_manager: Arc<StdMutex<SliceManager>>,
    channel_manager: Arc<StdMutex<ChannelManager>>,
    revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
    status_tx: watch::Sender<SyncStatus>,
    stop: StopSignal,
    control_rx: mpsc::UnboundedReceiver<SupervisorControl>,
}

enum ChannelSyncBgEvent {
    DigestEvaluated {
        request_id: u32,
        slice: Option<SliceId>,
        global_epoch: u64,
        slice_epoch: u64,
        candidates: Vec<PendingPull>,
    },
    PullApplied {
        request_id: u32,
        retry_full: Option<(PendingPull, u64, u64)>,
    },
}

struct InFlightDigestEval {
    slice: Option<SliceId>,
    channels: Vec<String>,
    global_epoch: u64,
    slice_epoch: u64,
}

/// Owns the session-local [`ChannelSyncCoordinator`] and automatically re-queues any unfinished
/// checks, digest evaluations, retries, or pulls whose cache epochs remain valid if the WebSocket
/// session ends for reconnect or token refresh (disarmed on explicit shutdown).
struct SessionChannelSync {
    coord: ChannelSyncCoordinator,
    pending_queue: Arc<StdMutex<PendingChannelSyncQueue>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
    in_flight_digest_evals: HashMap<u32, InFlightDigestEval>,
    requeue_on_drop: bool,
}

impl SessionChannelSync {
    fn new(
        pending_queue: Arc<StdMutex<PendingChannelSyncQueue>>,
        sync_epochs: Arc<ChannelSyncEpochs>,
    ) -> Self {
        Self {
            coord: ChannelSyncCoordinator::default(),
            pending_queue,
            sync_epochs,
            in_flight_digest_evals: HashMap::new(),
            requeue_on_drop: true,
        }
    }

    fn disarm_requeue(&mut self) {
        self.requeue_on_drop = false;
    }

    fn in_flight_digest_eval_count(&self) -> usize {
        self.in_flight_digest_evals.len()
    }

    fn track_digest_eval(&mut self, request_id: u32, eval: InFlightDigestEval) {
        self.in_flight_digest_evals.insert(request_id, eval);
    }

    fn finish_digest_eval(&mut self, request_id: u32) {
        self.in_flight_digest_evals.remove(&request_id);
    }

    fn purge_slice(&mut self, slice: &SliceId) {
        self.coord.purge_slice(slice);
        self.in_flight_digest_evals
            .retain(|_, ev| ev.slice.as_ref() != Some(slice));
    }

    fn clear_all(&mut self) {
        self.coord.clear_all();
        self.in_flight_digest_evals.clear();
    }
}

impl Drop for SessionChannelSync {
    fn drop(&mut self) {
        if !self.requeue_on_drop {
            return;
        }
        let mut pending = self
            .pending_queue
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(check) = self.coord.take_in_flight_check() {
            if self.sync_epochs.matches_opt(
                check.slice.as_ref(),
                check.global_epoch,
                check.slice_epoch,
            ) {
                pending.requeue_front(check.slice, check.channels);
            }
        }
        for retry_check in self.coord.drain_retry_checks() {
            if self.sync_epochs.matches_opt(
                retry_check.slice.as_ref(),
                retry_check.global_epoch,
                retry_check.slice_epoch,
            ) {
                pending.requeue_front(retry_check.slice, retry_check.channels);
            }
        }
        if let Some(pull) = self.coord.take_in_flight_pull() {
            if !pull.cancelled
                && self.sync_epochs.matches_opt(
                    pull.slice.as_ref(),
                    pull.global_epoch,
                    pull.slice_epoch,
                )
            {
                pending.requeue_front(pull.slice, vec![pull.channel]);
            }
        }
        if let Some(retry_pull) = self.coord.take_retry_pull() {
            if self.sync_epochs.matches_opt(
                retry_pull.pull.slice.as_ref(),
                retry_pull.pull.global_epoch,
                retry_pull.pull.slice_epoch,
            ) {
                pending.requeue_front(retry_pull.pull.slice, vec![retry_pull.pull.channel]);
            }
        }
        for (_, eval) in self.in_flight_digest_evals.drain() {
            if self.sync_epochs.matches_opt(
                eval.slice.as_ref(),
                eval.global_epoch,
                eval.slice_epoch,
            ) {
                pending.requeue_front(eval.slice, eval.channels);
            }
        }
        for pull in self.coord.drain_pending_pulls() {
            if self.sync_epochs.matches_opt(
                pull.slice.as_ref(),
                pull.global_epoch,
                pull.slice_epoch,
            ) {
                pending.enqueue(pull.slice, vec![pull.channel]);
            }
        }
    }
}

async fn remove_channels_for_slice_from_actor(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    slice: &SliceId,
    record_revoked: bool,
    reason: &str,
) {
    let (reply, rx) = oneshot::channel();
    if actor_tx
        .send(ActorCmd::RemoveChannelsForSlice {
            slice: slice.clone(),
            record_revoked,
            reply,
        })
        .is_err()
    {
        tracing::warn!(
            slice = %slice.0,
            reason = %reason,
            "failed to dispatch slice channel cache removal: sqlite actor closed"
        );
        return;
    }
    match rx.await {
        Ok(Ok(_removed)) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                slice = %slice.0,
                reason = %reason,
                error = %err,
                "failed to remove slice-owned channel cache entries"
            );
        }
        Err(_) => {
            tracing::warn!(
                slice = %slice.0,
                reason = %reason,
                "slice channel cache removal reply dropped"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_channel_sync_digests_worker(
    request_id: u32,
    actor_tx: mpsc::UnboundedSender<ActorCmd>,
    channel_manager: Arc<StdMutex<ChannelManager>>,
    revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
    expected_global_epoch: u64,
    expected_slice_epoch: u64,
    bg_tx: mpsc::UnboundedSender<ChannelSyncBgEvent>,
    slice: Option<SliceId>,
    digests: Vec<ChannelDigest>,
    effective_max_bytes: u64,
) -> AbortHandle {
    tokio::spawn(async move {
        let finish = |candidates: Vec<PendingPull>, slice: Option<SliceId>| {
            let _ = bg_tx.send(ChannelSyncBgEvent::DigestEvaluated {
                request_id,
                slice,
                global_epoch: expected_global_epoch,
                slice_epoch: expected_slice_epoch,
                candidates,
            });
        };

        if !sync_epochs.matches_opt(slice.as_ref(), expected_global_epoch, expected_slice_epoch) {
            finish(Vec::new(), slice);
            return;
        }
        let digest_keys: Vec<(String, String, i64)> = digests
            .iter()
            .map(|d| (d.channel.clone(), d.generation.clone(), d.seq))
            .collect();
        let (reply, rx) = oneshot::channel();
        if actor_tx
            .send(ActorCmd::InspectChannelSyncDigests {
                slice: slice.clone(),
                digests: digest_keys,
                expected_global_epoch,
                expected_slice_epoch,
                reply,
            })
            .is_err()
        {
            finish(Vec::new(), slice);
            return;
        }
        let versions = match rx.await {
            Ok(Ok(Some(versions))) => versions,
            Ok(Ok(None)) => {
                finish(Vec::new(), slice);
                return;
            }
            Ok(Err(err)) => {
                tracing::warn!(
                    slice = ?slice.as_ref().map(|s| s.0.as_str()),
                    error = %err,
                    "failed to prepare channel cache digests for ChannelSyncDigests"
                );
                finish(Vec::new(), slice);
                return;
            }
            Err(_) => {
                finish(Vec::new(), slice);
                return;
            }
        };

        if !sync_epochs.matches_opt(slice.as_ref(), expected_global_epoch, expected_slice_epoch) {
            finish(Vec::new(), slice);
            return;
        }

        let mut candidates = Vec::new();
        for digest in digests {
            if digest.bytes > effective_max_bytes {
                continue;
            }
            let is_revoked = revoked_channels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&digest.channel);
            if is_revoked {
                continue;
            }
            let is_active = channel_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_active(&digest.channel);
            if is_active {
                continue;
            }
            let (cached_generation, cached_seq) = match versions.get(&digest.channel) {
                Some(v) => {
                    if v.generation == digest.generation && v.seq >= digest.seq {
                        continue;
                    }
                    (Some(v.generation.clone()), Some(v.seq))
                }
                None => (None, None),
            };
            candidates.push(PendingPull {
                slice: slice.clone(),
                channel: digest.channel,
                digest_generation: digest.generation,
                digest_seq: digest.seq,
                digest_bytes: digest.bytes,
                cached_generation,
                cached_seq,
                global_epoch: expected_global_epoch,
                slice_epoch: expected_slice_epoch,
                retry_attempts: 0,
            });
        }

        if sync_epochs.matches_opt(slice.as_ref(), expected_global_epoch, expected_slice_epoch) {
            finish(candidates, slice);
        } else {
            finish(Vec::new(), slice);
        }
    })
    .abort_handle()
}

#[allow(clippy::too_many_arguments)]
fn spawn_channel_sync_apply_worker(
    actor_tx: mpsc::UnboundedSender<ActorCmd>,
    channel_manager: Arc<StdMutex<ChannelManager>>,
    revoked_channels: Arc<StdMutex<RevokedChannelsState>>,
    sync_epochs: Arc<ChannelSyncEpochs>,
    expected_global_epoch: u64,
    expected_slice_epoch: u64,
    bg_tx: mpsc::UnboundedSender<ChannelSyncBgEvent>,
    owner_slice: Option<SliceId>,
    frame: ChannelSyncBinaryFrame,
    digest_bytes: u64,
    effective_max_bytes: u64,
) -> AbortHandle {
    const MAX_MERGE_ATTEMPTS: usize = 3;

    tokio::spawn(async move {
        let request_id = frame.request_id;
        let finish = |retry_full: Option<PendingPull>| {
            let _ = bg_tx.send(ChannelSyncBgEvent::PullApplied {
                request_id,
                retry_full: retry_full
                    .map(|p| (p, expected_global_epoch, expected_slice_epoch)),
            });
        };

        // Guard against oversized payloads BEFORE reading SQLite or spawning a Yjs decode/merge.
        if (frame.payload.len() as u64) > effective_max_bytes {
            tracing::warn!(
                channel = %frame.channel,
                payload_bytes = frame.payload.len(),
                effective_max_bytes,
                "discarded oversized channel sync payload before decode"
            );
            finish(None);
            return;
        }

        let is_revoked = || {
            revoked_channels
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&frame.channel)
        };
        let is_active = || {
            channel_manager
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_active(&frame.channel)
        };

        for attempt in 0..MAX_MERGE_ATTEMPTS {
            if !sync_epochs.matches_opt(
                owner_slice.as_ref(),
                expected_global_epoch,
                expected_slice_epoch,
            ) || is_revoked()
                || is_active()
            {
                finish(None);
                return;
            }

            let (read_reply, read_rx) = oneshot::channel();
            if actor_tx
                .send(ActorCmd::ReadChannelCacheRecord {
                    channel: frame.channel.clone(),
                    reply: read_reply,
                })
                .is_err()
            {
                finish(None);
                return;
            }
            let existing = match read_rx.await {
                Ok(Ok(rec)) => rec,
                Ok(Err(err)) => {
                    tracing::warn!(
                        channel = %frame.channel,
                        error = %err,
                        "failed to read existing channel cache record before sync merge"
                    );
                    finish(None);
                    return;
                }
                Err(_) => {
                    finish(None);
                    return;
                }
            };
            let expected_used_at = existing.as_ref().map(|r| r.used_at);

            let frame_for_merge = frame.clone();
            let merged = match tokio::task::spawn_blocking(move || {
                merge_channel_sync_payload(existing, &frame_for_merge)
            })
            .await
            {
                Ok(outcome) => outcome,
                Err(err) => {
                    tracing::warn!(
                        channel = %frame.channel,
                        error = %err,
                        "yjs channel sync merge task failed"
                    );
                    finish(None);
                    return;
                }
            };

            match merged {
                MergeOutcome::Write { state, seq } => {
                    if (state.len() as u64) > effective_max_bytes
                        || !sync_epochs.matches_opt(
                            owner_slice.as_ref(),
                            expected_global_epoch,
                            expected_slice_epoch,
                        )
                        || is_revoked()
                        || is_active()
                    {
                        finish(None);
                        return;
                    }
                    let (write_reply, write_rx) = oneshot::channel();
                    if actor_tx
                        .send(ActorCmd::WriteSyncedChannelCache {
                            channel: frame.channel.clone(),
                            owner_slice: owner_slice.clone(),
                            generation: frame.generation.clone(),
                            seq,
                            state,
                            expected_used_at: Some(expected_used_at),
                            expected_global_epoch,
                            expected_slice_epoch,
                            reply: write_reply,
                        })
                        .is_err()
                    {
                        finish(None);
                        return;
                    }
                    match write_rx.await {
                        Ok(Ok(SyncedChannelCacheWrite::Conflict)) => {
                            if attempt + 1 < MAX_MERGE_ATTEMPTS {
                                tracing::debug!(
                                    channel = %frame.channel,
                                    attempt = attempt + 1,
                                    "channel cache updated concurrently during sync merge; retrying"
                                );
                                continue;
                            }
                            tracing::warn!(
                                channel = %frame.channel,
                                "channel sync write exhausted optimistic retry attempts"
                            );
                            finish(None);
                            return;
                        }
                        Ok(Ok(
                            SyncedChannelCacheWrite::Written | SyncedChannelCacheWrite::Skipped,
                        )) => {
                            finish(None);
                            return;
                        }
                        Ok(Err(err)) => {
                            tracing::warn!(
                                channel = %frame.channel,
                                error = %err,
                                "failed to persist synced channel cache"
                            );
                            finish(None);
                            return;
                        }
                        Err(_) => {
                            finish(None);
                            return;
                        }
                    }
                }
                MergeOutcome::RetryFull => {
                    finish(Some(PendingPull {
                        slice: owner_slice,
                        channel: frame.channel,
                        digest_generation: frame.generation,
                        digest_seq: frame.seq,
                        digest_bytes,
                        cached_generation: None,
                        cached_seq: None,
                        global_epoch: expected_global_epoch,
                        slice_epoch: expected_slice_epoch,
                        retry_attempts: 0,
                    }));
                    return;
                }
                MergeOutcome::InvalidPayload(msg) => {
                    tracing::warn!(channel = %frame.channel, error = %msg, "discarded malformed channel sync payload");
                    finish(None);
                    return;
                }
            }
        }
    })
    .abort_handle()
}

async fn pump_next_channel_sync_check<S>(
    ws_tx: &mut S,
    channel_sync: &mut SessionChannelSync,
    revoked_channels: &StdMutex<RevokedChannelsState>,
    effective_max_synced_bytes: u64,
    timeout: Duration,
) -> Result<(), ClientError>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let now = Instant::now();
    // Always disarm a matured `retry_check` timer into `ready_retry_check` BEFORE any early
    // return (especially `!has_headroom`) so the biased `next_deadline()` select arm never spins
    // and starves `ws_rx.next()` while pulls are draining.
    channel_sync.coord.promote_ready_retry_check(now);
    if effective_max_synced_bytes == 0
        || channel_sync.coord.has_in_flight_check()
        || channel_sync.coord.has_pending_retry_check(now)
    {
        return Ok(());
    }

    // Backpressure: pause sending new check batches when queued pulls + worst-case in-flight
    // digest evaluations would exceed `MAX_PENDING_CHANNEL_SYNC_PULLS` so batches beyond 256
    // channels wait cleanly in `PendingChannelSyncQueue` instead of overflowing the pull queue.
    let pending_pulls = channel_sync.coord.pending_pull_len();
    let eval_batches = channel_sync.in_flight_digest_eval_count();
    let reserved = pending_pulls
        .saturating_add(eval_batches.saturating_mul(MAX_CHANNEL_SYNC_CHECK_BATCH));
    let has_headroom = (pending_pulls == 0 && eval_batches == 0)
        || reserved.saturating_add(MAX_CHANNEL_SYNC_CHECK_BATCH)
            <= MAX_PENDING_CHANNEL_SYNC_PULLS;
    if !has_headroom {
        return Ok(());
    }

    let next_batch = loop {
        if let Some(retry) = channel_sync.coord.take_ready_retry_check(now) {
            if channel_sync.sync_epochs.matches_opt(
                retry.slice.as_ref(),
                retry.global_epoch,
                retry.slice_epoch,
            ) {
                break Some((
                    retry.slice,
                    retry.channels,
                    retry.global_epoch,
                    retry.slice_epoch,
                    retry.retry_attempts,
                ));
            }
            continue;
        }
        let popped = {
            let mut guard = channel_sync
                .pending_queue
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            guard.pop_next_batch(MAX_CHANNEL_SYNC_CHECK_BATCH)
        };
        break popped.map(|(slice, channels)| {
            let (global_epoch, slice_epoch) =
                channel_sync.sync_epochs.snapshot_opt(slice.as_ref());
            (slice, channels, global_epoch, slice_epoch, 0)
        });
    };

    if let Some((slice, channels, global_epoch, slice_epoch, retry_attempts)) = next_batch {
        let revocation_seq = revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .current_seq();
        let request_id = channel_sync.coord.start_check(
            slice,
            channels.clone(),
            global_epoch,
            slice_epoch,
            revocation_seq,
            retry_attempts,
        );
        let frame = ClientFrame::ChannelSyncCheck {
            request_id,
            channels,
        };
        send_client_frame(ws_tx, &frame, timeout).await?;
    }
    Ok(())
}

async fn pump_next_channel_sync_pull<S>(
    ws_tx: &mut S,
    channel_sync: &mut SessionChannelSync,
    channel_manager: &StdMutex<ChannelManager>,
    revoked_channels: &StdMutex<RevokedChannelsState>,
    effective_max_synced_bytes: u64,
    timeout: Duration,
) -> Result<(), ClientError>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let now = Instant::now();
    channel_sync.coord.promote_ready_retry_pull(now);
    if effective_max_synced_bytes == 0
        || channel_sync.coord.has_in_flight_pull()
        || channel_sync.coord.has_pending_retry_pull(now)
    {
        return Ok(());
    }
    let sync_epochs = &channel_sync.sync_epochs;
    let next = channel_sync.coord.pop_next_pull(|item| {
        if !sync_epochs.matches_opt(item.slice.as_ref(), item.global_epoch, item.slice_epoch) {
            return false;
        }
        let is_revoked = revoked_channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&item.channel);
        if is_revoked {
            return false;
        }
        let is_active = channel_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_active(&item.channel);
        !is_active
    });
    if let Some(req) = next {
        let frame = ClientFrame::ChannelSyncPull {
            request_id: req.request_id,
            channel: req.channel,
            generation: req.generation,
            since_seq: req.since_seq,
        };
        send_client_frame(ws_tx, &frame, timeout).await?;
    }
    Ok(())
}

async fn pump_channel_sync_queues<S>(
    ws_tx: &mut S,
    channel_sync: &mut SessionChannelSync,
    channel_manager: &StdMutex<ChannelManager>,
    revoked_channels: &StdMutex<RevokedChannelsState>,
    effective_max_synced_bytes: u64,
    timeout: Duration,
) -> Result<(), ClientError>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    pump_next_channel_sync_pull(
        ws_tx,
        channel_sync,
        channel_manager,
        revoked_channels,
        effective_max_synced_bytes,
        timeout,
    )
    .await?;
    pump_next_channel_sync_check(
        ws_tx,
        channel_sync,
        revoked_channels,
        effective_max_synced_bytes,
        timeout,
    )
    .await
}

async fn remove_channel_caches_from_actor(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    channels: Vec<String>,
    reason: &str,
) {
    if channels.is_empty() {
        return;
    }
    let (reply, rx) = oneshot::channel();
    if actor_tx
        .send(ActorCmd::RemoveChannelCaches { channels, reply })
        .is_err()
    {
        tracing::warn!(
            reason = %reason,
            "failed to dispatch batch channel cache removal: sqlite actor closed"
        );
        return;
    }
    match rx.await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                reason = %reason,
                error = %err,
                "failed to remove denied channel cache entries"
            );
        }
        Err(_) => {
            tracing::warn!(
                reason = %reason,
                "batch channel cache removal reply dropped"
            );
        }
    }
}

async fn remove_channel_cache_from_actor(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    channel: &str,
    reason: &str,
) {
    let (reply, rx) = oneshot::channel();
    if actor_tx
        .send(ActorCmd::RemoveChannelCache {
            channel: channel.to_string(),
            reply,
        })
        .is_err()
    {
        tracing::warn!(
            channel = %channel,
            reason = %reason,
            "failed to dispatch channel cache removal: sqlite actor closed"
        );
        return;
    }
    match rx.await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            tracing::warn!(
                channel = %channel,
                reason = %reason,
                error = %err,
                "failed to remove channel cache entry"
            );
        }
        Err(_) => {
            tracing::warn!(
                channel = %channel,
                reason = %reason,
                "channel cache removal reply dropped"
            );
        }
    }
}

enum SessionOutcome {
    Shutdown,
    RefreshToken,
    Reconnect(ClientError),
}

async fn run_supervisor(mut ctx: SupervisorContext) {
    let mut reconnect_attempts: u32 = 0;

    loop {
        if ctx.stop.is_stopped() {
            break;
        }

        drain_pending_controls(&mut ctx.control_rx);
        ctx.slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .reset_session();
        ctx.channel_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .on_disconnected();

        update_status(&ctx.status_tx, |s| {
            s.state = if reconnect_attempts == 0 {
                ConnectionState::Connecting
            } else {
                ConnectionState::Reconnecting
            };
            s.connected = false;
            s.synced_slices.clear();
            s.reconnect_attempts = reconnect_attempts;
        });

        match run_session(&mut ctx, &mut reconnect_attempts).await {
            SessionOutcome::Shutdown => break,
            SessionOutcome::RefreshToken => {
                // Proactive token refresh: reconnect immediately with zero backoff.
                continue;
            }
            SessionOutcome::Reconnect(err) => {
                ctx.slice_manager
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .reset_session();

                let err_msg = err.to_string();
                let is_auth = matches!(err, ClientError::Auth(_));
                let delay = compute_backoff(
                    ctx.config.initial_backoff,
                    ctx.config.max_backoff,
                    reconnect_attempts,
                    &ctx.config.client_id,
                );
                reconnect_attempts = reconnect_attempts.saturating_add(1);

                tracing::warn!(
                    client_id = %ctx.config.client_id,
                    attempt = reconnect_attempts,
                    backoff_ms = delay.as_millis() as u64,
                    error = %err_msg,
                    "warpsync session ended; scheduling reconnect"
                );

                update_status(&ctx.status_tx, |s| {
                    s.state = if is_auth {
                        ConnectionState::Error
                    } else {
                        ConnectionState::Reconnecting
                    };
                    s.connected = false;
                    s.synced_slices.clear();
                    s.reconnect_attempts = reconnect_attempts;
                    s.last_error = Some(err_msg);
                });

                if sleep_with_shutdown(
                    delay,
                    &mut ctx.stop,
                    &mut ctx.control_rx,
                    &ctx.actor_tx,
                    &ctx.slice_manager,
                    &ctx.status_tx,
                )
                .await
                {
                    break;
                }
            }
        }
    }

    drain_pending_controls(&mut ctx.control_rx);
    ctx.slice_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .reset_session();
    update_status(&ctx.status_tx, |s| {
        s.state = ConnectionState::Disconnected;
        s.connected = false;
        s.synced_slices.clear();
    });
}

async fn run_session(
    ctx: &mut SupervisorContext,
    reconnect_attempts: &mut u32,
) -> SessionOutcome {
    // 1. Fetch fresh token from TokenProvider.
    let session = tokio::select! {
        biased;
        _ = ctx.stop.wait() => return SessionOutcome::Shutdown,
        res = ctx.config.token_provider.fetch_token() => match res {
            Ok(session) => session,
            Err(err) => return SessionOutcome::Reconnect(err),
        }
    };

    {
        let mut mgr = ctx
            .slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mgr.pinned.set_session_default(session.slices);
    }

    // Flush any pending local evictions queued while disconnected before connecting.
    if let Err(outcome) = flush_offline_evictions(&ctx.actor_tx, &ctx.slice_manager, &ctx.status_tx).await {
        return outcome;
    }

    // 2. Establish WebSocket connection with timeout.
    ensure_rustls_provider();
    let ws_url = normalize_ws_url(&ctx.config.ws_url);
    // Edits are small and frequent, so send each at once rather than wait to fill a packet.
    let disable_nagle = true;
    let connect_fut = tokio_tungstenite::connect_async_with_config(&ws_url, None, disable_nagle);
    let ws_stream = tokio::select! {
        biased;
        _ = ctx.stop.wait() => return SessionOutcome::Shutdown,
        res = tokio::time::timeout(ctx.config.connect_timeout, connect_fut) => match res {
            Ok(Ok((stream, _resp))) => stream,
            Ok(Err(err)) => return SessionOutcome::Reconnect(ClientError::Transport(err.to_string())),
            Err(_) => return SessionOutcome::Reconnect(ClientError::Timeout),
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    // 3. Send ClientFrame::Hello.
    let hello = ClientFrame::Hello {
        token: session.token,
        client_id: ctx.config.client_id.clone(),
        protocol_version: PROTOCOL_VERSION,
    };
    if let Err(err) = send_client_frame(&mut ws_tx, &hello, ctx.config.connect_timeout).await {
        return SessionOutcome::Reconnect(err);
    }

    // 4. Wait for ServerFrame::Ready.
    let (slices_granted, expires_at_ms) = tokio::select! {
        biased;
        _ = ctx.stop.wait() => {
            close_ws_cleanly(&mut ws_tx).await;
            return SessionOutcome::Shutdown;
        }
        res = read_ready(&mut ws_rx, &mut ws_tx, ctx.config.connect_timeout) => match res {
            Ok(ready) => ready,
            Err(err) => {
                close_ws_cleanly(&mut ws_tx).await;
                return SessionOutcome::Reconnect(err);
            }
        }
    };

    // Successful handshake resets reconnect backoff counter and prior-session revocation tombstones.
    *reconnect_attempts = 0;
    ctx.revoked_channels
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clear_all();
    let mut session_workers = SessionWorkersGuard::new(Arc::clone(&ctx.sync_epochs));

    // 5. Inspect desired slices before applying Ready to SQLite.
    //    In identity-only JWT mode (`slices_granted.is_empty()`), never apply an empty initial
    //    Ready to SQLite so cached offline SQLite rows/cursors survive until `Subscribe`
    //    authorization responds with incremental `Ready` (allowed) and `SliceRevoked` (denied).
    let mut state = SessionState::new(Arc::clone(&ctx.slice_manager), &slices_granted);
    let desired_map = {
        let mgr = ctx
            .slice_manager
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mgr.resolve_desired_with_priority()
    };

    let ready_pending_mutations = if state.is_identity() {
        None
    } else {
        match actor_apply_frame(
            &ctx.actor_tx,
            ServerFrame::Ready {
                slices_granted,
                expires_at_ms,
            },
        )
        .await
        {
            Ok(summary) => Some(summary.pending_mutations),
            Err(ClientError::Closed) => {
                close_ws_cleanly(&mut ws_tx).await;
                return SessionOutcome::Shutdown;
            }
            Err(err) => {
                close_ws_cleanly(&mut ws_tx).await;
                return SessionOutcome::Reconnect(err);
            }
        }
    };

    let to_subscribe: Vec<SliceId> = desired_map
        .keys()
        .filter(|s| state.allows_subscribe(s))
        .cloned()
        .collect();

    let effective_max_synced_bytes = effective_max_synced_channel_bytes(
        ctx.config.max_synced_channel_bytes,
        ctx.channel_cache_max_bytes,
    );
    // Declared AFTER `session_workers` so it drops BEFORE `session_workers` bumps `global` epoch,
    // allowing unfinished checks/pulls with valid epochs to be requeued cleanly on reconnect.
    let mut channel_sync = SessionChannelSync::new(
        Arc::clone(&ctx.pending_channel_sync),
        Arc::clone(&ctx.sync_epochs),
    );
    let (channel_sync_bg_tx, mut channel_sync_bg_rx) =
        mpsc::unbounded_channel::<ChannelSyncBgEvent>();

    let mut initial_subs = match actor_build_subscriptions(&ctx.actor_tx, to_subscribe).await {
        Ok(subs) => subs,
        Err(ClientError::Closed) => {
            channel_sync.disarm_requeue();
            close_ws_cleanly(&mut ws_tx).await;
            return SessionOutcome::Shutdown;
        }
        Err(err) => {
            close_ws_cleanly(&mut ws_tx).await;
            return SessionOutcome::Reconnect(err);
        }
    };
    apply_priorities_and_sort(&mut initial_subs, &desired_map);

    if !initial_subs.is_empty() {
        let sub_frame = ClientFrame::Subscribe {
            slices: initial_subs.clone(),
        };
        if let Err(err) = send_client_frame(&mut ws_tx, &sub_frame, ctx.config.connect_timeout).await
        {
            close_ws_cleanly(&mut ws_tx).await;
            return SessionOutcome::Reconnect(err);
        }
    }

    // Rejoin any active binary channels on the freshly connected WebSocket.
    let initial_channels = ctx
        .channel_manager
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .desired_joins();
    for (channel, meta) in initial_channels {
        let join_frame = ClientFrame::ChannelJoin { channel, meta };
        if let Err(err) =
            send_client_frame(&mut ws_tx, &join_frame, ctx.config.connect_timeout).await
        {
            close_ws_cleanly(&mut ws_tx).await;
            return SessionOutcome::Reconnect(err);
        }
    }

    for sub in &initial_subs {
        state.mark_subscribed(sub);
    }

    publish_connected_status(
        &ctx.status_tx,
        &state,
        ready_pending_mutations,
        None,
        true,
    );

    // Flush any `sync_channels` batches queued while offline or connecting.
    if let Err(err) = pump_channel_sync_queues(
        &mut ws_tx,
        &mut channel_sync,
        &ctx.channel_manager,
        &ctx.revoked_channels,
        effective_max_synced_bytes,
        ctx.config.connect_timeout,
    )
    .await
    {
        close_ws_cleanly(&mut ws_tx).await;
        return SessionOutcome::Reconnect(err);
    }

    // 6. Set up proactive token refresh timer and WebSocket ping/pong keepalive.
    let refresh_at_ms =
        compute_refresh_at_ms(expires_at_ms, now_epoch_ms(), ctx.config.refresh_before_expiry);
    let refresh_sleep = tokio::time::sleep(next_sleep_until(refresh_at_ms));
    tokio::pin!(refresh_sleep);

    let mut ping_ticker =
        tokio::time::interval(ctx.config.ping_interval.max(Duration::from_millis(1)));
    ping_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so pings start after `ping_interval`.
    ping_ticker.tick().await;

    let mut pong_deadline: Option<Instant> = None;

    // 7. Main connected event loop.
    loop {
        tokio::select! {
            biased;
            _ = ctx.stop.wait() => {
                channel_sync.disarm_requeue();
                close_ws_cleanly(&mut ws_tx).await;
                return SessionOutcome::Shutdown;
            }
            _ = &mut refresh_sleep => {
                if now_epoch_ms() >= refresh_at_ms {
                    tracing::debug!(
                        client_id = %ctx.config.client_id,
                        "proactively refreshing authentication token before expiry"
                    );
                    close_ws_cleanly(&mut ws_tx).await;
                    return SessionOutcome::RefreshToken;
                }
                refresh_sleep
                    .as_mut()
                    .reset(Instant::now() + next_sleep_until(refresh_at_ms));
            }
            _ = ping_ticker.tick() => {
                if pong_deadline.is_none() {
                    if let Err(err) = send_ws_message(
                        &mut ws_tx,
                        Message::Ping(Default::default()),
                        ctx.config.connect_timeout,
                    ).await {
                        close_ws_cleanly(&mut ws_tx).await;
                        return SessionOutcome::Reconnect(err);
                    }
                    pong_deadline = Some(Instant::now() + ctx.config.pong_timeout);
                }
            }
            maybe_ctrl = ctx.control_rx.recv() => {
                match maybe_ctrl {
                    Some(SupervisorControl::SlicesChanged(ack)) => {
                        let (desired_map, evictions) = {
                            let mut mgr = ctx
                                .slice_manager
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            let desired = mgr.resolve_desired_with_priority();
                            let evictions: Vec<SliceId> = mgr
                                .pending_evictions
                                .iter()
                                .filter(|s| !desired.contains_key(*s))
                                .cloned()
                                .collect();
                            mgr.pending_evictions.clear();
                            (desired, evictions)
                        };

                        let target: BTreeSet<SliceId> = desired_map
                            .keys()
                            .filter(|s| state.allows_subscribe(s))
                            .cloned()
                            .collect();
                        let to_remove: Vec<SliceId> = state
                            .active_slices()
                            .into_iter()
                            .filter(|s| !target.contains(s))
                            .collect();
                        let to_add: Vec<SliceId> = target
                            .iter()
                            .filter(|s| !state.is_subscribed(s))
                            .cloned()
                            .collect();

                        if !to_remove.is_empty() {
                            let frame = ClientFrame::Unsubscribe {
                                slices: to_remove.clone(),
                            };
                            if let Err(err) =
                                send_client_frame(&mut ws_tx, &frame, ctx.config.connect_timeout).await
                            {
                                ack_control(ack);
                                close_ws_cleanly(&mut ws_tx).await;
                                return SessionOutcome::Reconnect(err);
                            }
                            for s in &to_remove {
                                state.mark_unsubscribed(s);
                            }
                        }

                        let mut latest_pending: Option<usize> = None;
                        for s in evictions {
                            if !target.contains(&s) {
                                ctx.sync_epochs.bump_slice(&s);
                                ctx.pending_channel_sync
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .purge_slice(&s);
                                channel_sync.purge_slice(&s);
                                match actor_evict_slice(&ctx.actor_tx, s.clone()).await {
                                    Ok(summary) => {
                                        latest_pending = Some(summary.pending_mutations);
                                        state.mark_evicted(s);
                                    }
                                    Err(ClientError::Closed) => {
                                        ack_control(ack);
                                        channel_sync.disarm_requeue();
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Shutdown;
                                    }
                                    Err(err) => {
                                        ack_control(ack);
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Reconnect(err);
                                    }
                                }
                            }
                        }

                        if !to_add.is_empty() {
                            {
                                let mut revoked = ctx
                                    .revoked_channels
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner());
                                for s in &to_add {
                                    revoked.clear_for_slice(s);
                                }
                            }
                            if state.clear_evicted_for(&to_add) {
                                let active_for_store = state.active_granted_for_store();
                                let reactivate_res = if state.is_identity() {
                                    actor_apply_grants(&ctx.actor_tx, active_for_store).await
                                } else {
                                    actor_apply_frame(
                                        &ctx.actor_tx,
                                        ServerFrame::Ready {
                                            slices_granted: active_for_store,
                                            expires_at_ms,
                                        },
                                    )
                                    .await
                                };
                                match reactivate_res {
                                    Ok(summary) => {
                                        latest_pending = Some(summary.pending_mutations);
                                    }
                                    Err(ClientError::Closed) => {
                                        ack_control(ack);
                                        channel_sync.disarm_requeue();
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Shutdown;
                                    }
                                    Err(err) => {
                                        ack_control(ack);
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Reconnect(err);
                                    }
                                }
                            }

                            let mut subs = match actor_build_subscriptions(&ctx.actor_tx, to_add).await {
                                Ok(subs) => subs,
                                Err(ClientError::Closed) => {
                                    ack_control(ack);
                                    channel_sync.disarm_requeue();
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Shutdown;
                                }
                                Err(err) => {
                                    ack_control(ack);
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                            };
                            apply_priorities_and_sort(&mut subs, &desired_map);
                            let frame = ClientFrame::Subscribe {
                                slices: subs.clone(),
                            };
                            if let Err(err) =
                                send_client_frame(&mut ws_tx, &frame, ctx.config.connect_timeout).await
                            {
                                ack_control(ack);
                                close_ws_cleanly(&mut ws_tx).await;
                                return SessionOutcome::Reconnect(err);
                            }
                            for sub in &subs {
                                state.mark_subscribed(sub);
                            }
                        }

                        publish_connected_status(
                            &ctx.status_tx,
                            &state,
                            latest_pending,
                            None,
                            false,
                        );
                        if let Err(err) = pump_channel_sync_queues(
                            &mut ws_tx,
                            &mut channel_sync,
                            &ctx.channel_manager,
                            &ctx.revoked_channels,
                            effective_max_synced_bytes,
                            ctx.config.connect_timeout,
                        )
                        .await
                        {
                            ack_control(ack);
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                        ack_control(ack);
                    }
                    Some(SupervisorControl::ForceResubscribe(ack)) => {
                        let desired_map = {
                            let mgr = ctx
                                .slice_manager
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            mgr.resolve_desired_with_priority()
                        };
                        let current = state.active_slices();
                        if !current.is_empty() {
                            let mut built = match actor_build_subscriptions(&ctx.actor_tx, current).await {
                                Ok(subs) => subs,
                                Err(ClientError::Closed) => {
                                    ack_control(ack);
                                    channel_sync.disarm_requeue();
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Shutdown;
                                }
                                Err(err) => {
                                    ack_control(ack);
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                            };
                            // Only re-subscribe slices whose cursors were cleared (all slices when
                            // `slice_tables` is `None`, or only affected slices when sliced rebuild
                            // is enabled).
                            built.retain(|sub| sub.cursor.is_none());
                            if !built.is_empty() {
                                apply_priorities_and_sort(&mut built, &desired_map);
                                let slices_to_resync: Vec<SliceId> =
                                    built.iter().map(|s| s.slice.clone()).collect();
                                let unsub = ClientFrame::Unsubscribe {
                                    slices: slices_to_resync.clone(),
                                };
                                if let Err(err) =
                                    send_client_frame(&mut ws_tx, &unsub, ctx.config.connect_timeout).await
                                {
                                    ack_control(ack);
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                                let resub = ClientFrame::Subscribe { slices: built };
                                if let Err(err) =
                                    send_client_frame(&mut ws_tx, &resub, ctx.config.connect_timeout).await
                                {
                                    ack_control(ack);
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                                for s in &slices_to_resync {
                                    state.on_resync_required(s);
                                }
                                publish_connected_status(
                                    &ctx.status_tx,
                                    &state,
                                    None,
                                    None,
                                    false,
                                );
                            }
                        }
                        ack_control(ack);
                    }
                    Some(SupervisorControl::ChannelSyncRequested) => {
                        if let Err(err) = pump_channel_sync_queues(
                            &mut ws_tx,
                            &mut channel_sync,
                            &ctx.channel_manager,
                            &ctx.revoked_channels,
                            effective_max_synced_bytes,
                            ctx.config.connect_timeout,
                        )
                        .await
                        {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                    }
                    Some(SupervisorControl::ChannelCacheCleared) => {
                        channel_sync.clear_all();
                    }
                    Some(SupervisorControl::ChannelJoin { channel, meta }) => {
                        channel_sync.coord.cancel_channel(&channel);
                        let frame = ClientFrame::ChannelJoin { channel, meta };
                        if let Err(err) =
                            send_client_frame(&mut ws_tx, &frame, ctx.config.connect_timeout).await
                        {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                        if let Err(err) = pump_channel_sync_queues(
                            &mut ws_tx,
                            &mut channel_sync,
                            &ctx.channel_manager,
                            &ctx.revoked_channels,
                            effective_max_synced_bytes,
                            ctx.config.connect_timeout,
                        )
                        .await
                        {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                    }
                    Some(SupervisorControl::ChannelLeave { channel_id }) => {
                        let frame = ClientFrame::ChannelLeave { channel_id };
                        if let Err(err) =
                            send_client_frame(&mut ws_tx, &frame, ctx.config.connect_timeout).await
                        {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                    }
                    Some(SupervisorControl::ChannelBinary(raw)) => {
                        if let Err(err) = send_ws_message(
                            &mut ws_tx,
                            Message::Binary(raw),
                            ctx.config.connect_timeout,
                        )
                        .await
                        {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                    }
                    None => {
                        channel_sync.disarm_requeue();
                        close_ws_cleanly(&mut ws_tx).await;
                        return SessionOutcome::Shutdown;
                    }
                }
            }
            Some(bg_ev) = channel_sync_bg_rx.recv() => {
                match bg_ev {
                    ChannelSyncBgEvent::DigestEvaluated {
                        request_id,
                        slice,
                        global_epoch,
                        slice_epoch,
                        candidates,
                    } => {
                        channel_sync.finish_digest_eval(request_id);
                        if ctx.sync_epochs.matches_opt(slice.as_ref(), global_epoch, slice_epoch) {
                            for candidate in candidates {
                                channel_sync.coord.enqueue_pull(candidate);
                            }
                        }
                    }
                    ChannelSyncBgEvent::PullApplied {
                        request_id,
                        retry_full,
                    } => {
                        channel_sync.coord.finish_in_flight_pull(request_id);
                        if let Some((retry, global_epoch, slice_epoch)) = retry_full {
                            if ctx.sync_epochs.matches_opt(
                                retry.slice.as_ref(),
                                global_epoch,
                                slice_epoch,
                            ) {
                                channel_sync.coord.enqueue_pull(retry);
                            }
                        }
                    }
                }
                if let Err(err) = pump_channel_sync_queues(
                    &mut ws_tx,
                    &mut channel_sync,
                    &ctx.channel_manager,
                    &ctx.revoked_channels,
                    effective_max_synced_bytes,
                    ctx.config.connect_timeout,
                )
                .await
                {
                    close_ws_cleanly(&mut ws_tx).await;
                    return SessionOutcome::Reconnect(err);
                }
            }
            _ = wait_pong_deadline(channel_sync.coord.next_deadline()) => {
                let now = Instant::now();
                let (timed_out_check, timed_out_pull) =
                    channel_sync.coord.expire_timed_out(now);
                if let Some(check) = timed_out_check {
                    tracing::warn!(
                        request_id = check.request_id,
                        slice = ?check.slice.as_ref().map(|s| s.0.as_str()),
                        count = check.channels.len(),
                        "channel_sync_check timed out; advancing check queue"
                    );
                }
                if let Some(timed_out) = timed_out_pull {
                    tracing::warn!(
                        request_id = timed_out.request_id,
                        channel = %timed_out.channel,
                        slice = ?timed_out.slice.as_ref().map(|s| s.0.as_str()),
                        "channel_sync_pull timed out; advancing pull queue"
                    );
                }
                if let Err(err) = pump_channel_sync_queues(
                    &mut ws_tx,
                    &mut channel_sync,
                    &ctx.channel_manager,
                    &ctx.revoked_channels,
                    effective_max_synced_bytes,
                    ctx.config.connect_timeout,
                )
                .await
                {
                    close_ws_cleanly(&mut ws_tx).await;
                    return SessionOutcome::Reconnect(err);
                }
            }
            maybe_msg = ws_rx.next() => {
                // Anything the server sends proves the connection works. Its pong may be waiting
                // behind a large snapshot.
                pong_deadline = None;
                match maybe_msg {
                    Some(Ok(Message::Text(text))) => {
                        let frame: ServerFrame = match deserialize_server_frame(text.as_str()) {
                            Ok(frame) => frame,
                            Err(err) => {
                                close_ws_cleanly(&mut ws_tx).await;
                                return SessionOutcome::Reconnect(ClientError::Protocol(format!(
                                    "failed to decode server frame: {err}"
                                )));
                            }
                        };

                        match frame {
                            ServerFrame::ChannelJoined {
                                channel,
                                channel_id,
                                meta,
                            } => {
                                ctx.revoked_channels
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .remove_channel(&channel);
                                let reply = ctx
                                    .channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .on_joined(channel, channel_id, meta);
                                if reply == JoinReply::Abandoned {
                                    let leave = ClientFrame::ChannelLeave { channel_id };
                                    if let Err(err) = send_client_frame(
                                        &mut ws_tx,
                                        &leave,
                                        ctx.config.connect_timeout,
                                    )
                                    .await
                                    {
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Reconnect(err);
                                    }
                                }
                                continue;
                            }
                            ServerFrame::ChannelRevoked {
                                channel,
                                channel_id,
                                reason,
                            } => {
                                channel_sync.coord.cancel_channel(&channel);
                                ctx.revoked_channels
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .insert_channel(channel.clone());
                                remove_channel_cache_from_actor(
                                    &ctx.actor_tx,
                                    &channel,
                                    "channel_revoked",
                                )
                                .await;
                                ctx.channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .on_revoked(channel, channel_id, reason);
                                if let Err(err) = pump_channel_sync_queues(
                                    &mut ws_tx,
                                    &mut channel_sync,
                                    &ctx.channel_manager,
                                    &ctx.revoked_channels,
                                    effective_max_synced_bytes,
                                    ctx.config.connect_timeout,
                                )
                                .await
                                {
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                                continue;
                            }
                            ServerFrame::ChannelError {
                                channel,
                                channel_id,
                                code,
                                message,
                                meta,
                            } => {
                                let sync_request_id = meta
                                    .as_ref()
                                    .and_then(|m| m.get("request_id"))
                                    .and_then(|v| v.as_u64())
                                    .and_then(|v| u32::try_from(v).ok());

                                if let Some(req_id) = sync_request_id {
                                    if let Some(finished_check) =
                                        channel_sync.coord.finish_in_flight_check(req_id)
                                    {
                                        if matches!(
                                            code.as_str(),
                                            "rate_limited" | "internal_error"
                                        ) && ctx.sync_epochs.matches_opt(
                                            finished_check.slice.as_ref(),
                                            finished_check.global_epoch,
                                            finished_check.slice_epoch,
                                        ) {
                                            if let Some(delay) = channel_sync
                                                .coord
                                                .schedule_check_retry(
                                                    finished_check,
                                                    Instant::now(),
                                                )
                                            {
                                                tracing::debug!(
                                                    request_id = req_id,
                                                    code = %code,
                                                    delay_ms = delay.as_millis(),
                                                    "channel_sync_check hit transient error; scheduled backoff retry"
                                                );
                                            } else {
                                                tracing::warn!(
                                                    request_id = req_id,
                                                    code = %code,
                                                    message = %message,
                                                    "channel_sync_check exhausted retries after transient error"
                                                );
                                            }
                                        } else {
                                            tracing::warn!(
                                                request_id = req_id,
                                                slice = ?finished_check.slice.as_ref().map(|s| s.0.as_str()),
                                                code = %code,
                                                message = %message,
                                                "channel_sync_check returned error"
                                            );
                                        }
                                        if let Err(err) = pump_channel_sync_queues(
                                            &mut ws_tx,
                                            &mut channel_sync,
                                            &ctx.channel_manager,
                                            &ctx.revoked_channels,
                                            effective_max_synced_bytes,
                                            ctx.config.connect_timeout,
                                        )
                                        .await
                                        {
                                            close_ws_cleanly(&mut ws_tx).await;
                                            return SessionOutcome::Reconnect(err);
                                        }
                                        continue;
                                    }
                                    let Some(finished) =
                                        channel_sync.coord.finish_in_flight_pull(req_id)
                                    else {
                                        // Stale error reply for a check/pull already cancelled,
                                        // purged, or timed out; ignore so it never wipes warm
                                        // cache or poisons `revoked_channels`.
                                        continue;
                                    };
                                    let target_channel =
                                        channel.unwrap_or_else(|| finished.channel.clone());
                                    if matches!(code.as_str(), "forbidden" | "unknown_channel") {
                                        channel_sync.coord.cancel_channel(&target_channel);
                                        ctx.revoked_channels
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner())
                                            .insert_channel(target_channel.clone());
                                        remove_channel_cache_from_actor(
                                            &ctx.actor_tx,
                                            &target_channel,
                                            &code,
                                        )
                                        .await;
                                    } else if matches!(
                                        code.as_str(),
                                        "rate_limited" | "internal_error"
                                    ) && !finished.cancelled
                                        && ctx.sync_epochs.matches_opt(
                                            finished.slice.as_ref(),
                                            finished.global_epoch,
                                            finished.slice_epoch,
                                        )
                                        && !ctx
                                            .revoked_channels
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner())
                                            .contains(&finished.channel)
                                        && !ctx
                                            .channel_manager
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner())
                                            .is_active(&finished.channel)
                                    {
                                        if let Some(delay) = channel_sync
                                            .coord
                                            .schedule_pull_retry(finished, Instant::now())
                                        {
                                            tracing::debug!(
                                                request_id = req_id,
                                                channel = %target_channel,
                                                code = %code,
                                                delay_ms = delay.as_millis(),
                                                "channel_sync_pull hit transient error; scheduled backoff retry"
                                            );
                                        } else {
                                            tracing::warn!(
                                                request_id = req_id,
                                                channel = %target_channel,
                                                code = %code,
                                                message = %message,
                                                "channel_sync_pull exhausted retries after transient error"
                                            );
                                        }
                                    }
                                    if let Err(err) = pump_channel_sync_queues(
                                        &mut ws_tx,
                                        &mut channel_sync,
                                        &ctx.channel_manager,
                                        &ctx.revoked_channels,
                                        effective_max_synced_bytes,
                                        ctx.config.connect_timeout,
                                    )
                                    .await
                                    {
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Reconnect(err);
                                    }
                                    continue;
                                }

                                let resolved_name = ctx
                                    .channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .resolve_channel_name(channel.as_deref(), channel_id);
                                if let Some(ref name) = resolved_name {
                                    match code.as_str() {
                                        "forbidden" | "unknown_channel" => {
                                            channel_sync.coord.cancel_channel(name);
                                            ctx.revoked_channels
                                                .lock()
                                                .unwrap_or_else(|p| p.into_inner())
                                                .insert_channel(name.clone());
                                            remove_channel_cache_from_actor(
                                                &ctx.actor_tx,
                                                name,
                                                &code,
                                            )
                                            .await;
                                        }
                                        "stale_generation" => {
                                            remove_channel_cache_from_actor(
                                                &ctx.actor_tx,
                                                name,
                                                "stale_generation",
                                            )
                                            .await;
                                        }
                                        _ => {}
                                    }
                                }
                                ctx.channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .on_error(channel, channel_id, code, message, meta);
                                continue;
                            }
                            ServerFrame::ChannelSyncDigests {
                                request_id,
                                channels,
                                denied,
                            } => {
                                let Some(inflight_check) =
                                    channel_sync.coord.finish_in_flight_check(request_id)
                                else {
                                    continue;
                                };
                                let epoch_valid = ctx.sync_epochs.matches_opt(
                                    inflight_check.slice.as_ref(),
                                    inflight_check.global_epoch,
                                    inflight_check.slice_epoch,
                                );
                                if epoch_valid {
                                    let denied_set: HashSet<&str> =
                                        denied.iter().map(String::as_str).collect();
                                    // Server authoritatively confirmed access for every checked
                                    // channel NOT in `denied` (including newly created empty docs
                                    // with no Postgres row yet). Clear any prior revocation
                                    // tombstone ONLY if no newer revocation landed after this
                                    // check started.
                                    {
                                        let mut revoked = ctx
                                            .revoked_channels
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner());
                                        for ch in &inflight_check.channels {
                                            if !denied_set.contains(ch.as_str()) {
                                                revoked.remove_channel_if_not_revoked_since(
                                                    ch,
                                                    inflight_check.revocation_seq,
                                                );
                                            }
                                        }
                                        for ch in &denied {
                                            revoked.insert_channel(ch.clone());
                                        }
                                    }
                                    if !denied.is_empty() {
                                        for ch in &denied {
                                            channel_sync.coord.cancel_channel(ch);
                                        }
                                        remove_channel_caches_from_actor(
                                            &ctx.actor_tx,
                                            denied,
                                            "channel_sync_denied",
                                        )
                                        .await;
                                    }
                                    if !channels.is_empty()
                                        && effective_max_synced_bytes > 0
                                        && ctx.sync_epochs.matches_opt(
                                            inflight_check.slice.as_ref(),
                                            inflight_check.global_epoch,
                                            inflight_check.slice_epoch,
                                        )
                                    {
                                        let eval_channels: Vec<String> =
                                            channels.iter().map(|d| d.channel.clone()).collect();
                                        channel_sync.track_digest_eval(
                                            request_id,
                                            InFlightDigestEval {
                                                slice: inflight_check.slice.clone(),
                                                channels: eval_channels,
                                                global_epoch: inflight_check.global_epoch,
                                                slice_epoch: inflight_check.slice_epoch,
                                            },
                                        );
                                        let handle = spawn_channel_sync_digests_worker(
                                            request_id,
                                            ctx.actor_tx.clone(),
                                            Arc::clone(&ctx.channel_manager),
                                            Arc::clone(&ctx.revoked_channels),
                                            Arc::clone(&ctx.sync_epochs),
                                            inflight_check.global_epoch,
                                            inflight_check.slice_epoch,
                                            channel_sync_bg_tx.clone(),
                                            inflight_check.slice,
                                            channels,
                                            effective_max_synced_bytes,
                                        );
                                        session_workers.track(handle);
                                    }
                                }
                                if let Err(err) = pump_channel_sync_queues(
                                    &mut ws_tx,
                                    &mut channel_sync,
                                    &ctx.channel_manager,
                                    &ctx.revoked_channels,
                                    effective_max_synced_bytes,
                                    ctx.config.connect_timeout,
                                )
                                .await
                                {
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                                continue;
                            }
                            other => {
                                let should_pump_after = matches!(
                                    other,
                                    ServerFrame::SliceRevoked { .. } | ServerFrame::Ready { .. }
                                );
                                match &other {
                                    ServerFrame::Ready { slices_granted, .. } => {
                                        let mut revoked = ctx
                                            .revoked_channels
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner());
                                        for s in slices_granted {
                                            revoked.clear_for_slice(s);
                                        }
                                    }
                                    ServerFrame::SliceRevoked { slice } => {
                                        ctx.sync_epochs.bump_slice(slice);
                                        ctx.pending_channel_sync
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner())
                                            .purge_slice(slice);
                                        channel_sync.purge_slice(slice);
                                        ctx.revoked_channels
                                            .lock()
                                            .unwrap_or_else(|p| p.into_inner())
                                            .insert_slice_revoked(slice, Vec::new());
                                        remove_channels_for_slice_from_actor(
                                            &ctx.actor_tx,
                                            slice,
                                            true,
                                            "slice_revoked",
                                        )
                                        .await;
                                        remove_channel_cache_from_actor(
                                            &ctx.actor_tx,
                                            &slice.0,
                                            "slice_revoked",
                                        )
                                        .await;
                                    }
                                    _ => {}
                                }
                                let outcome = handle_server_frame(
                                    other,
                                    &ctx.actor_tx,
                                    &ctx.status_tx,
                                    &mut state,
                                )
                                .await;

                                if let Some(session_outcome) = outcome {
                                    if matches!(session_outcome, SessionOutcome::Shutdown) {
                                        channel_sync.disarm_requeue();
                                    }
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return session_outcome;
                                }
                                if should_pump_after {
                                    if let Err(err) = pump_channel_sync_queues(
                                        &mut ws_tx,
                                        &mut channel_sync,
                                        &ctx.channel_manager,
                                        &ctx.revoked_channels,
                                        effective_max_synced_bytes,
                                        ctx.config.connect_timeout,
                                    )
                                    .await
                                    {
                                        close_ws_cleanly(&mut ws_tx).await;
                                        return SessionOutcome::Reconnect(err);
                                    }
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if let Err(err) = send_ws_message(
                            &mut ws_tx,
                            Message::Pong(payload),
                            ctx.config.connect_timeout,
                        ).await {
                            close_ws_cleanly(&mut ws_tx).await;
                            return SessionOutcome::Reconnect(err);
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(raw))) => {
                        if is_channel_sync_binary_frame(&raw) {
                            let frame = match ChannelSyncBinaryFrame::decode(raw) {
                                Ok(frame) => frame,
                                Err(err) => {
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(ClientError::Protocol(
                                        format!("failed to decode channel sync binary frame: {err}"),
                                    ));
                                }
                            };
                            let matched = channel_sync
                                .coord
                                .in_flight_pull()
                                .filter(|f| {
                                    f.request_id == frame.request_id && f.channel == frame.channel
                                })
                                .cloned();
                            let Some(inflight) = matched else {
                                continue;
                            };
                            let should_discard = inflight.cancelled
                                || !ctx.sync_epochs.matches_opt(
                                    inflight.slice.as_ref(),
                                    inflight.global_epoch,
                                    inflight.slice_epoch,
                                )
                                || ctx
                                    .revoked_channels
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .contains(&frame.channel)
                                || ctx
                                    .channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .is_active(&frame.channel);
                            if should_discard {
                                channel_sync.coord.finish_in_flight_pull(frame.request_id);
                                if let Err(err) = pump_channel_sync_queues(
                                    &mut ws_tx,
                                    &mut channel_sync,
                                    &ctx.channel_manager,
                                    &ctx.revoked_channels,
                                    effective_max_synced_bytes,
                                    ctx.config.connect_timeout,
                                )
                                .await
                                {
                                    close_ws_cleanly(&mut ws_tx).await;
                                    return SessionOutcome::Reconnect(err);
                                }
                                continue;
                            }
                            let handle = spawn_channel_sync_apply_worker(
                                ctx.actor_tx.clone(),
                                Arc::clone(&ctx.channel_manager),
                                Arc::clone(&ctx.revoked_channels),
                                Arc::clone(&ctx.sync_epochs),
                                inflight.global_epoch,
                                inflight.slice_epoch,
                                channel_sync_bg_tx.clone(),
                                inflight.slice,
                                frame,
                                inflight.digest_bytes,
                                effective_max_synced_bytes,
                            );
                            session_workers.track(handle);
                            continue;
                        }
                        match BinaryChannelFrame::decode(raw) {
                            Ok(decoded) => {
                                ctx.channel_manager
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .on_binary(decoded);
                            }
                            Err(err) => {
                                close_ws_cleanly(&mut ws_tx).await;
                                return SessionOutcome::Reconnect(ClientError::Protocol(format!(
                                    "failed to decode binary channel frame: {err}"
                                )));
                            }
                        }
                    }
                    Some(Ok(Message::Frame(_))) => {}
                    Some(Ok(Message::Close(_))) | None => {
                        return SessionOutcome::Reconnect(ClientError::Transport(
                            "websocket connection closed by peer".into(),
                        ));
                    }
                    Some(Err(err)) => {
                        return SessionOutcome::Reconnect(ClientError::Transport(err.to_string()));
                    }
                }
            }
            // After the read, so frames already received count.
            _ = wait_pong_deadline(pong_deadline) => {
                tracing::warn!(
                    client_id = %ctx.config.client_id,
                    "websocket pong timeout elapsed; reconnecting"
                );
                close_ws_cleanly(&mut ws_tx).await;
                return SessionOutcome::Reconnect(ClientError::Timeout);
            }
        }
    }
}

async fn handle_server_frame(
    frame: ServerFrame,
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    status_tx: &watch::Sender<SyncStatus>,
    state: &mut SessionState,
) -> Option<SessionOutcome> {
    // Buffer `SnapshotBegin` and `SnapshotChunk` locally per slice so the WebSocket reader
    // drains chunks back-to-back without stalling on the SQLite actor thread, then flush them in
    // one `ApplyFramesBatch` round-trip when `SnapshotPart` or `SnapshotEnd` arrives.
    match frame {
        ServerFrame::SnapshotBegin { ref slice, .. } => {
            let slice = slice.clone();
            state.begin_snapshot(&slice, frame);
            None
        }
        ServerFrame::SnapshotChunk { ref slice, .. } => {
            if let Some(buffer) = state.snapshot_buffer(slice) {
                buffer.push(frame);
            }
            None
        }
        ServerFrame::SnapshotPart { ref slice, .. } => {
            let mut frames = std::mem::take(state.snapshot_buffer(slice)?);
            frames.push(frame);
            // Once SQLite has the part, a reconnect continues after it.
            match actor_apply_frames_batch(actor_tx, frames).await {
                Ok(_) => None,
                Err(ClientError::Closed) => Some(SessionOutcome::Shutdown),
                Err(err) => Some(SessionOutcome::Reconnect(err)),
            }
        }
        ServerFrame::SnapshotEnd { ref slice, .. } => {
            let slice = slice.clone();
            let mut frames = std::mem::take(state.snapshot_buffer(&slice)?);
            frames.push(frame);
            let summary = match actor_apply_frames_batch(actor_tx, frames).await {
                Ok(summary) => summary,
                Err(ClientError::Closed) => return Some(SessionOutcome::Shutdown),
                Err(err) => return Some(SessionOutcome::Reconnect(err)),
            };
            state.on_snapshot_end(&slice);
            publish_connected_status(
                status_tx,
                state,
                Some(summary.pending_mutations),
                None,
                false,
            );
            None
        }
        ServerFrame::CaughtUp { slice, cursor } => {
            if !state.on_caught_up(&slice) {
                return None;
            }
            // Earlier frames were applied in order before this one was read, so local SQLite
            // already holds the whole backlog. Storing the cursor lets a slice that rarely
            // changes resume next time instead of downloading a snapshot.
            match actor_apply_frame(actor_tx, ServerFrame::CaughtUp { slice, cursor }).await {
                Ok(_) => {}
                Err(ClientError::Closed) => return Some(SessionOutcome::Shutdown),
                Err(err) => return Some(SessionOutcome::Reconnect(err)),
            }
            publish_connected_status(status_tx, state, None, None, false);
            None
        }
        other => {
            enum PostAction {
                None,
                Ready(Vec<SliceId>),
                SliceRevoked(SliceId),
                ResyncRequired(SliceId),
                ServerError { code: String, message: String },
            }

            let action = match &other {
                ServerFrame::Ready { slices_granted, .. } => {
                    PostAction::Ready(slices_granted.clone())
                }
                ServerFrame::SliceRevoked { slice } => PostAction::SliceRevoked(slice.clone()),
                ServerFrame::ResyncRequired { slice } => PostAction::ResyncRequired(slice.clone()),
                ServerFrame::Error { code, message } => PostAction::ServerError {
                    code: code.clone(),
                    message: message.clone(),
                },
                _ => PostAction::None,
            };

            let summary = match other {
                ServerFrame::Ready { slices_granted, .. } if state.is_identity() => {
                    let to_grant: Vec<SliceId> = slices_granted
                        .into_iter()
                        .filter(|s| !state.is_evicted(s))
                        .collect();
                    match actor_apply_grants(actor_tx, to_grant).await {
                        Ok(summary) => summary,
                        Err(ClientError::Closed) => return Some(SessionOutcome::Shutdown),
                        Err(err) => return Some(SessionOutcome::Reconnect(err)),
                    }
                }
                other => match actor_apply_frame(actor_tx, other).await {
                    Ok(summary) => summary,
                    Err(ClientError::Closed) => return Some(SessionOutcome::Shutdown),
                    Err(err) => return Some(SessionOutcome::Reconnect(err)),
                },
            };

            let mut error_note: Option<String> = None;

            match action {
                PostAction::None => {}
                PostAction::Ready(slices_granted) => {
                    state.on_ready(slices_granted);
                }
                PostAction::SliceRevoked(slice) => {
                    state.on_slice_revoked(&slice);
                }
                PostAction::ResyncRequired(slice) => {
                    state.on_resync_required(&slice);
                }
                PostAction::ServerError { code, message } => {
                    let formatted = format!("{code}: {message}");
                    if code == "token_expired" || code == "unauthorized" {
                        return Some(SessionOutcome::Reconnect(ClientError::Auth(formatted)));
                    }
                    state.on_error(&code, &message);
                    tracing::warn!(code = %code, message = %message, "received server error frame");
                    error_note = Some(formatted);
                }
            }

            publish_connected_status(
                status_tx,
                state,
                Some(summary.pending_mutations),
                error_note,
                false,
            );

            None
        }
    }
}

async fn read_ready<S, T>(
    ws_rx: &mut S,
    ws_tx: &mut T,
    timeout: Duration,
) -> Result<(Vec<SliceId>, u64), ClientError>
where
    S: futures_util::Stream<
            Item = Result<Message, tokio_tungstenite::tungstenite::Error>,
        > + Unpin,
    T: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let deadline = Instant::now() + timeout;
    loop {
        let next = tokio::time::timeout_at(deadline, ws_rx.next())
            .await
            .map_err(|_| ClientError::Timeout)?;

        match next {
            Some(Ok(Message::Ping(payload))) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                send_ws_message(ws_tx, Message::Pong(payload), remaining).await?;
            }
            Some(Ok(Message::Pong(_))) | Some(Ok(Message::Frame(_))) => {}
            Some(Ok(Message::Text(text))) => {
                let frame: ServerFrame =
                    deserialize_server_frame(text.as_str()).map_err(|err| {
                        ClientError::Protocol(format!("invalid handshake frame: {err}"))
                    })?;
                match frame {
                    ServerFrame::Ready {
                        slices_granted,
                        expires_at_ms,
                    } => return Ok((slices_granted, expires_at_ms)),
                    ServerFrame::Error { code, message } => {
                        let formatted = format!("{code}: {message}");
                        if code == "unauthorized" || code == "token_expired" {
                            return Err(ClientError::Auth(formatted));
                        }
                        return Err(ClientError::Protocol(formatted));
                    }
                    other => {
                        return Err(ClientError::Protocol(format!(
                            "expected ready frame during handshake, got {other:?}"
                        )));
                    }
                }
            }
            Some(Ok(Message::Binary(_))) => {
                return Err(ClientError::Protocol(
                    "expected JSON text frame during handshake".into(),
                ));
            }
            Some(Ok(Message::Close(_))) | None => {
                return Err(ClientError::Transport(
                    "connection closed during handshake".into(),
                ));
            }
            Some(Err(err)) => return Err(ClientError::Transport(err.to_string())),
        }
    }
}

async fn send_client_frame<T>(
    ws_tx: &mut T,
    frame: &ClientFrame,
    timeout: Duration,
) -> Result<(), ClientError>
where
    T: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let text = serde_json::to_string(frame)
        .map_err(|err| ClientError::Protocol(format!("failed to encode client frame: {err}")))?;
    send_ws_message(ws_tx, Message::Text(text.into()), timeout).await
}

async fn send_ws_message<T>(
    ws_tx: &mut T,
    msg: Message,
    timeout: Duration,
) -> Result<(), ClientError>
where
    T: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    tokio::time::timeout(timeout, ws_tx.send(msg))
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(|err| ClientError::Transport(err.to_string()))
}

async fn close_ws_cleanly<T>(ws_tx: &mut T)
where
    T: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, ws_tx.send(Message::Close(None))).await;
    let _ = tokio::time::timeout(CLOSE_TIMEOUT, ws_tx.close()).await;
}

async fn actor_apply_frame(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    frame: ServerFrame,
) -> Result<ApplyFrameSummary, ClientError> {
    let (reply, rx) = oneshot::channel();
    actor_tx
        .send(ActorCmd::ApplyFrame { frame, reply })
        .map_err(|_| ClientError::Closed)?;
    rx.await.map_err(|_| ClientError::Closed)?
}

async fn actor_apply_grants(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    slices_granted: Vec<SliceId>,
) -> Result<ApplyFrameSummary, ClientError> {
    let (reply, rx) = oneshot::channel();
    actor_tx
        .send(ActorCmd::ApplyGrants {
            slices_granted,
            reply,
        })
        .map_err(|_| ClientError::Closed)?;
    rx.await.map_err(|_| ClientError::Closed)?
}

async fn actor_apply_frames_batch(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    frames: Vec<ServerFrame>,
) -> Result<ApplyFrameSummary, ClientError> {
    let (reply, rx) = oneshot::channel();
    actor_tx
        .send(ActorCmd::ApplyFramesBatch { frames, reply })
        .map_err(|_| ClientError::Closed)?;
    rx.await.map_err(|_| ClientError::Closed)?
}

async fn actor_evict_slice(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    slice: SliceId,
) -> Result<ApplyFrameSummary, ClientError> {
    let (reply, rx) = oneshot::channel();
    actor_tx
        .send(ActorCmd::EvictSlice { slice, reply })
        .map_err(|_| ClientError::Closed)?;
    rx.await.map_err(|_| ClientError::Closed)?
}

async fn actor_build_subscriptions(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    desired_slices: Vec<SliceId>,
) -> Result<Vec<SliceSubscription>, ClientError> {
    let (reply, rx) = oneshot::channel();
    actor_tx
        .send(ActorCmd::BuildSubscriptions {
            desired_slices,
            reply,
        })
        .map_err(|_| ClientError::Closed)?;
    rx.await.map_err(|_| ClientError::Closed)?
}

async fn flush_offline_evictions(
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    slice_manager: &StdMutex<SliceManager>,
    status_tx: &watch::Sender<SyncStatus>,
) -> Result<(), SessionOutcome> {
    let evictions = {
        let mut mgr = slice_manager.lock().unwrap_or_else(|p| p.into_inner());
        let evictions: Vec<SliceId> = mgr
            .pending_evictions
            .iter()
            .filter(|s| !mgr.is_desired(s))
            .cloned()
            .collect();
        mgr.pending_evictions.clear();
        evictions
    };
    for slice in evictions {
        match actor_evict_slice(actor_tx, slice).await {
            Ok(summary) => {
                update_status(status_tx, |s| {
                    s.pending_mutations = summary.pending_mutations;
                });
            }
            Err(ClientError::Closed) => return Err(SessionOutcome::Shutdown),
            Err(err) => return Err(SessionOutcome::Reconnect(err)),
        }
    }
    Ok(())
}

fn publish_connected_status(
    status_tx: &watch::Sender<SyncStatus>,
    state: &SessionState,
    pending_mutations: Option<usize>,
    last_error: Option<String>,
    clear_error: bool,
) {
    let is_synced = state.all_synced();
    let active_vec = state.active_slices();
    let synced_vec = state.synced_slices();
    let next_state = if is_synced {
        ConnectionState::Synced
    } else {
        ConnectionState::Connected
    };

    update_status(status_tx, |s| {
        s.state = next_state;
        s.connected = true;
        s.active_slices = active_vec;
        s.synced_slices = synced_vec;
        s.reconnect_attempts = 0;
        if let Some(pending) = pending_mutations {
            s.pending_mutations = pending;
        }
        if clear_error {
            s.last_error = None;
        } else if last_error.is_some() {
            s.last_error = last_error;
        }
    });
}

fn update_status(status_tx: &watch::Sender<SyncStatus>, f: impl FnOnce(&mut SyncStatus)) {
    status_tx.send_if_modified(|current| {
        let mut next = current.clone();
        f(&mut next);
        if next != *current {
            *current = next;
            true
        } else {
            false
        }
    });
}

fn ack_control(ack: Option<oneshot::Sender<()>>) {
    if let Some(tx) = ack {
        let _ = tx.send(());
    }
}

fn drain_pending_controls(control_rx: &mut mpsc::UnboundedReceiver<SupervisorControl>) {
    while let Ok(ctrl) = control_rx.try_recv() {
        match ctrl {
            SupervisorControl::SlicesChanged(ack) | SupervisorControl::ForceResubscribe(ack) => {
                ack_control(ack);
            }
            SupervisorControl::ChannelSyncRequested
            | SupervisorControl::ChannelCacheCleared
            | SupervisorControl::ChannelJoin { .. }
            | SupervisorControl::ChannelLeave { .. }
            | SupervisorControl::ChannelBinary(_) => {}
        }
    }
}

async fn wait_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if *shutdown_rx.borrow() {
        return;
    }
    loop {
        if shutdown_rx.changed().await.is_err() || *shutdown_rx.borrow() {
            return;
        }
    }
}

async fn sleep_with_shutdown(
    delay: Duration,
    stop: &mut StopSignal,
    control_rx: &mut mpsc::UnboundedReceiver<SupervisorControl>,
    actor_tx: &mpsc::UnboundedSender<ActorCmd>,
    slice_manager: &StdMutex<SliceManager>,
    status_tx: &watch::Sender<SyncStatus>,
) -> bool {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        if stop.is_stopped() {
            return true;
        }
        tokio::select! {
            biased;
            _ = stop.wait() => {
                return true;
            }
            _ = &mut sleep => return false,
            maybe_ctrl = control_rx.recv() => {
                match maybe_ctrl {
                    Some(SupervisorControl::SlicesChanged(ack)) => {
                        if let Err(SessionOutcome::Shutdown) =
                            flush_offline_evictions(actor_tx, slice_manager, status_tx).await
                        {
                            ack_control(ack);
                            return true;
                        }
                        ack_control(ack);
                    }
                    Some(SupervisorControl::ForceResubscribe(ack)) => {
                        ack_control(ack);
                    }
                    Some(
                        SupervisorControl::ChannelSyncRequested
                        | SupervisorControl::ChannelCacheCleared
                        | SupervisorControl::ChannelJoin { .. }
                        | SupervisorControl::ChannelLeave { .. }
                        | SupervisorControl::ChannelBinary(_),
                    ) => {}
                    None => return true,
                }
            }
        }
    }
}

async fn wait_pong_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn compute_refresh_at_ms(
    expires_at_ms: u64,
    now_ms: u64,
    refresh_before_expiry: Duration,
) -> u64 {
    let remaining_ms = expires_at_ms.saturating_sub(now_ms);
    let rbe_ms = u64::try_from(refresh_before_expiry.as_millis()).unwrap_or(u64::MAX);
    let margin_ms = rbe_ms.min(remaining_ms / 4);
    let delay_ms = remaining_ms.saturating_sub(margin_ms);
    now_ms.saturating_add(delay_ms)
}

fn next_sleep_until(target_ms: u64) -> Duration {
    let remaining = target_ms.saturating_sub(now_epoch_ms());
    Duration::from_millis(remaining.min(MAX_TIMER_CHUNK_MS))
}

fn compute_backoff(initial: Duration, max: Duration, attempt: u32, client_id: &str) -> Duration {
    let base_ms = u64::try_from(initial.as_millis()).unwrap_or(u64::MAX).max(1);
    let max_ms = u64::try_from(max.as_millis())
        .unwrap_or(u64::MAX)
        .max(base_ms);
    let shift = attempt.min(30);
    let exp_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);

    // Deterministic FNV-1a hash of (client_id, attempt) for ±20% jitter (0.80x..1.20x), clamped to max_ms.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in client_id.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    for byte in attempt.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    let permille = 800 + (hash % 401);
    let jittered_ms = exp_ms.saturating_mul(permille) / 1000;
    Duration::from_millis(jittered_ms.min(max_ms).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_scales_exponentially_with_deterministic_jitter_and_cap() {
        let initial = Duration::from_millis(100);
        let max = Duration::from_secs(1);

        let d0 = compute_backoff(initial, max, 0, "client-a");
        let d0_repeat = compute_backoff(initial, max, 0, "client-a");
        assert_eq!(d0, d0_repeat);
        assert!(d0 >= Duration::from_millis(80) && d0 <= Duration::from_millis(120));

        let d1 = compute_backoff(initial, max, 1, "client-a");
        assert!(d1 >= Duration::from_millis(160) && d1 <= Duration::from_millis(240));

        let d10 = compute_backoff(initial, max, 10, "client-a");
        assert!(d10 >= Duration::from_millis(800) && d10 <= max);
    }

    #[test]
    fn refresh_schedule_respects_margin_and_short_ttl() {
        // Long TTL (60s) with 10s refresh_before_expiry -> margin = min(10s, 15s) = 10s -> delay = 50s.
        let now = 1_000_000;
        let target = compute_refresh_at_ms(now + 60_000, now, Duration::from_secs(10));
        assert_eq!(target, now + 50_000);

        // Short TTL (2s) with 1s refresh_before_expiry -> margin = min(1s, 0.5s) = 0.5s -> delay = 1.5s.
        let target_short = compute_refresh_at_ms(now + 2_000, now, Duration::from_secs(1));
        assert_eq!(target_short, now + 1_500);

        // Already expired -> immediate.
        let target_expired = compute_refresh_at_ms(now, now, Duration::from_secs(30));
        assert_eq!(target_expired, now);

        // Far future u64::MAX -> does not overflow.
        let target_far = compute_refresh_at_ms(u64::MAX, now, Duration::from_secs(30));
        assert!(target_far > now);
    }

    #[tokio::test]
    async fn snapshot_frames_batch_into_single_actor_handoff_and_clear_on_resync_or_revoke() {
        let (actor_tx, mut actor_rx) = mpsc::unbounded_channel::<ActorCmd>();
        let (status_tx, _status_rx) = watch::channel(SyncStatus {
            state: ConnectionState::Connected,
            connected: true,
            active_slices: vec![],
            synced_slices: vec![],
            pending_mutations: 0,
            reconnect_attempts: 0,
            last_error: None,
        });

        let slice_a = SliceId::new("workspace:a");
        let slice_b = SliceId::new("workspace:b");
        let slice_manager = Arc::new(StdMutex::new(SliceManager::default()));
        let mut state = SessionState::new(
            Arc::clone(&slice_manager),
            &[slice_a.clone(), slice_b.clone()],
        );
        state.mark_subscribed(&SliceSubscription::new(slice_a.clone(), None));
        state.mark_subscribed(&SliceSubscription::new(slice_b.clone(), None));

        // SnapshotBegin + 3 SnapshotChunks for slice_a must buffer locally with ZERO actor cmds.
        assert!(handle_server_frame(
            ServerFrame::SnapshotBegin {
                slice: slice_a.clone(),
                cursor: 10,
                resumed: false,
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());

        for i in 0..3 {
            assert!(handle_server_frame(
                ServerFrame::SnapshotChunk {
                    slice: slice_a.clone(),
                    table: "tasks".into(),
                    rows: vec![(format!("t{i}"), RowMap::new())],
                },
                &actor_tx,
                &status_tx,
                &mut state,
            )
            .await
            .is_none());
        }
        assert!(
            actor_rx.try_recv().is_err(),
            "SnapshotBegin and SnapshotChunk must not wake the actor thread"
        );
        assert!(matches!(
            state.slices.get(&slice_a),
            Some(SlicePhase::StreamingSnapshot(buf)) if buf.len() == 4
        ));

        // Spawn a mock actor task that counts commands and validates batch sizes.
        let mock_actor = tokio::spawn(async move {
            let mut batch_sizes = Vec::new();
            let mut single_frames = Vec::new();
            while let Some(cmd) = actor_rx.recv().await {
                match cmd {
                    ActorCmd::ApplyFramesBatch { frames, reply } => {
                        batch_sizes.push(frames.len());
                        let _ = reply.send(Ok(ApplyFrameSummary {
                            pending_mutations: 0,
                        }));
                    }
                    ActorCmd::ApplyFrame { frame, reply } => {
                        single_frames.push(frame);
                        let _ = reply.send(Ok(ApplyFrameSummary {
                            pending_mutations: 0,
                        }));
                    }
                    _ => {}
                }
            }
            (batch_sizes, single_frames)
        });

        // SnapshotEnd flushes all 5 frames (Begin + 3 Chunks + End) in ONE ApplyFramesBatch.
        assert!(handle_server_frame(
            ServerFrame::SnapshotEnd {
                slice: slice_a.clone(),
                cursor: 10,
                settled_request_ids: vec![],
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        // The snapshot is applied, but the slice is not synced until the server says so.
        assert!(matches!(
            state.slices.get(&slice_a),
            Some(SlicePhase::CatchingUp)
        ));
        assert!(!state.synced_slices().contains(&slice_a));

        assert!(handle_server_frame(
            ServerFrame::CaughtUp {
                slice: slice_a.clone(),
                cursor: 10,
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(matches!(state.slices.get(&slice_a), Some(SlicePhase::Synced)));
        assert!(state.synced_slices().contains(&slice_a));

        // Partial snapshot for slice_b cleared cleanly on ResyncRequired.
        assert!(handle_server_frame(
            ServerFrame::SnapshotBegin {
                slice: slice_b.clone(),
                cursor: 20,
                resumed: false,
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(handle_server_frame(
            ServerFrame::SnapshotChunk {
                slice: slice_b.clone(),
                table: "tasks".into(),
                rows: vec![("b1".into(), RowMap::new())],
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(matches!(
            state.slices.get(&slice_b),
            Some(SlicePhase::StreamingSnapshot(buf)) if buf.len() == 2
        ));

        assert!(handle_server_frame(
            ServerFrame::ResyncRequired {
                slice: slice_b.clone(),
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(matches!(
            state.slices.get(&slice_b),
            Some(SlicePhase::AwaitingSnapshot)
        ));

        // Partial snapshot for slice_b also cleared cleanly on SliceRevoked.
        assert!(handle_server_frame(
            ServerFrame::SnapshotBegin {
                slice: slice_b.clone(),
                cursor: 21,
                resumed: false,
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(handle_server_frame(
            ServerFrame::SliceRevoked {
                slice: slice_b.clone(),
            },
            &actor_tx,
            &status_tx,
            &mut state,
        )
        .await
        .is_none());
        assert!(!state.is_subscribed(&slice_b));
        assert!(!slice_manager
            .lock()
            .unwrap()
            .session_auth
            .contains_granted(&slice_b));

        drop(actor_tx);
        let (batch_sizes, single_frames) = mock_actor.await.unwrap();
        assert_eq!(batch_sizes, vec![5]);
        assert!(matches!(
            single_frames.as_slice(),
            [
                ServerFrame::CaughtUp { cursor: 10, .. },
                ServerFrame::ResyncRequired { .. },
                ServerFrame::SliceRevoked { .. },
            ]
        ));
    }

    #[tokio::test]
    async fn frames_of_a_snapshot_whose_slice_was_unsubscribed_never_reach_sqlite() {
        let (actor_tx, mut actor_rx) = mpsc::unbounded_channel::<ActorCmd>();
        let (status_tx, _status_rx) = watch::channel(SyncStatus::default());
        let slice = SliceId::new("workspace:a");
        let slice_manager = Arc::new(StdMutex::new(SliceManager::default()));
        let mut state = SessionState::new(slice_manager, std::slice::from_ref(&slice));
        let chunk = || ServerFrame::SnapshotChunk {
            slice: slice.clone(),
            table: "tasks".into(),
            rows: vec![("t".into(), RowMap::new())],
        };
        let rest = || {
            vec![
                chunk(),
                ServerFrame::SnapshotPart {
                    slice: slice.clone(),
                    position: "p".into(),
                },
                chunk(),
                ServerFrame::SnapshotEnd {
                    slice: slice.clone(),
                    cursor: 1,
                    settled_request_ids: vec![],
                },
            ]
        };

        state.mark_subscribed(&SliceSubscription::new(slice.clone(), None));
        let begin = ServerFrame::SnapshotBegin {
            slice: slice.clone(),
            cursor: 1,
            resumed: false,
        };
        for frame in [begin, chunk()] {
            assert!(handle_server_frame(frame, &actor_tx, &status_tx, &mut state).await.is_none());
        }
        state.mark_unsubscribed(&slice);
        for frame in rest() {
            assert!(handle_server_frame(frame, &actor_tx, &status_tx, &mut state).await.is_none());
        }
        // Nor after subscribing again, until the new snapshot begins.
        state.mark_subscribed(&SliceSubscription::new(slice.clone(), None));
        for frame in rest() {
            assert!(handle_server_frame(frame, &actor_tx, &status_tx, &mut state).await.is_none());
        }
        assert!(actor_rx.try_recv().is_err());
        assert!(matches!(state.slices.get(&slice), Some(SlicePhase::AwaitingSnapshot)));
    }

    #[test]
    fn slice_manager_merges_pinned_and_handles_with_min_priority_and_sorts() {
        let mut mgr = SliceManager::default();
        let s_pin = SliceId::new("slice:z_pinned");
        let s_high = SliceId::new("slice:m_high");
        let s_low = SliceId::new("slice:a_low");

        mgr.set_explicit_pinned(vec![s_pin.clone()]);
        mgr.acquire_handle(
            s_low.clone(),
            SliceOptions::default()
                .with_priority(3)
                .with_ttl(Duration::from_millis(100)),
        );
        mgr.acquire_handle(
            s_high.clone(),
            SliceOptions::default()
                .with_priority(2)
                .with_ttl(Duration::from_millis(50)),
        );
        mgr.acquire_handle(
            s_high.clone(),
            SliceOptions::default()
                .with_priority(1)
                .with_ttl(Duration::from_millis(200)),
        );
        // Handle on an already-pinned slice must keep priority 0 (min(0, 4) == 0).
        mgr.acquire_handle(s_pin.clone(), SliceOptions::default().with_priority(4));

        let desired = mgr.resolve_desired_with_priority();
        assert_eq!(desired.get(&s_pin), Some(&0));
        assert_eq!(desired.get(&s_high), Some(&1));
        assert_eq!(desired.get(&s_low), Some(&3));

        let mut subs = vec![
            SliceSubscription::new(s_low.clone(), None),
            SliceSubscription::new(s_high.clone(), Some(5)),
            SliceSubscription::new(s_pin.clone(), None),
        ];
        apply_priorities_and_sort(&mut subs, &desired);
        assert_eq!(subs[0].slice, s_pin);
        assert_eq!(subs[0].priority, 0);
        assert_eq!(subs[1].slice, s_high);
        assert_eq!(subs[1].priority, 1);
        assert_eq!(subs[1].cursor, Some(5));
        assert_eq!(subs[2].slice, s_low);
        assert_eq!(subs[2].priority, 3);
    }

    #[test]
    fn session_state_identity_auth_promotes_pending_auth_and_tracks_evictions() {
        let s_resumed = SliceId::new("workspace:resumed");
        let s_cold = SliceId::new("workspace:cold");
        let s_pipelined = SliceId::new("workspace:pipelined");
        let s_denied_resumed = SliceId::new("workspace:denied-resumed");
        let s_denied_cold = SliceId::new("workspace:denied-cold");

        // Identity mode starts with empty granted set.
        let slice_manager = Arc::new(StdMutex::new(SliceManager::default()));
        let mut state = SessionState::new(slice_manager, &[]);
        assert!(state.is_identity());
        assert!(state.allows_subscribe(&s_resumed));

        state.mark_subscribed(&SliceSubscription::new(s_resumed.clone(), Some(42)));
        state.mark_subscribed(&SliceSubscription::new(s_cold.clone(), None));
        state.mark_subscribed(&SliceSubscription::new(s_pipelined.clone(), Some(9)));
        state.mark_subscribed(&SliceSubscription::new(s_denied_resumed.clone(), Some(7)));
        state.mark_subscribed(&SliceSubscription::new(s_denied_cold.clone(), None));

        // None are synced yet because all five await server authorization.
        assert!(!state.all_synced());
        assert!(state.synced_slices().is_empty());
        assert_eq!(state.active_slices().len(), 5);

        // A partial Ready for batch 1 promotes only the granted slices and keeps in-flight
        // PendingAuth slices alive until their own Ready / SliceRevoked / Error arrives.
        state.on_ready(vec![s_resumed.clone(), s_cold.clone()]);
        assert!(matches!(
            state.slices.get(&s_resumed),
            Some(SlicePhase::CatchingUp)
        ));
        assert!(matches!(
            state.slices.get(&s_cold),
            Some(SlicePhase::AwaitingSnapshot)
        ));
        assert!(matches!(
            state.slices.get(&s_pipelined),
            Some(SlicePhase::PendingAuth {
                resumed_from_cursor: true
            })
        ));
        assert!(matches!(
            state.slices.get(&s_denied_resumed),
            Some(SlicePhase::PendingAuth {
                resumed_from_cursor: true
            })
        ));
        assert!(matches!(
            state.slices.get(&s_denied_cold),
            Some(SlicePhase::PendingAuth {
                resumed_from_cursor: false
            })
        ));

        // Explicit revocation and forbidden_slice errors remove denied slices.
        state.on_slice_revoked(&s_denied_resumed);
        state.on_error(
            "forbidden_slice",
            &format!("slice {s_denied_cold:?} not granted"),
        );
        assert!(!state.is_subscribed(&s_denied_resumed));
        assert!(!state.is_subscribed(&s_denied_cold));

        // Second incremental Ready promotes the pipelined slice without dropping batch 1.
        state.on_ready(vec![s_pipelined.clone()]);
        assert!(matches!(
            state.slices.get(&s_pipelined),
            Some(SlicePhase::CatchingUp)
        ));
        assert!(state.is_subscribed(&s_resumed));
        assert!(state.is_subscribed(&s_cold));

        // `CaughtUp` for a slice still waiting on its snapshot changes nothing.
        state.on_caught_up(&s_cold);
        assert!(matches!(
            state.slices.get(&s_cold),
            Some(SlicePhase::AwaitingSnapshot)
        ));

        state.on_caught_up(&s_resumed);
        state.on_caught_up(&s_pipelined);
        assert_eq!(
            state.synced_slices(),
            vec![s_pipelined.clone(), s_resumed.clone()]
        );

        // Snapshot completion alone is not enough; `CaughtUp` makes the whole session Synced.
        state.on_snapshot_end(&s_cold);
        assert!(!state.all_synced());
        state.on_caught_up(&s_cold);
        assert!(state.all_synced());

        // Eviction in identity mode survives unrelated Ready frames until cleared on re-subscribe.
        state.mark_unsubscribed(&s_cold);
        state.mark_evicted(s_cold.clone());
        state.on_ready(vec![s_resumed.clone(), s_cold.clone(), s_pipelined.clone()]);
        assert!(state.is_evicted(&s_cold));
        assert_eq!(
            state.active_granted_for_store(),
            vec![s_pipelined.clone(), s_resumed.clone()]
        );
        assert!(state.clear_evicted_for(std::slice::from_ref(&s_cold)));
        assert!(!state.is_evicted(&s_cold));
        assert!(!state.clear_evicted_for(std::slice::from_ref(&s_cold)));
    }

    #[test]
    fn a_join_reply_nobody_waits_for_is_reported_as_abandoned() {
        let mut channels = ChannelManager::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (handle, is_first, _) = channels.register("doc:d1", None, tx.clone());
        assert!(is_first);

        // Left before the server replied: there is no id to send a leave for yet.
        assert_eq!(channels.unregister("doc:d1", handle), None);
        assert_eq!(
            channels.on_joined("doc:d1".into(), 7, None),
            JoinReply::Abandoned
        );
        assert!(channels.by_id.is_empty());

        // Opened again: the next reply belongs to the new handle.
        let (handle, _, _) = channels.register("doc:d1", None, tx);
        assert_eq!(
            channels.on_joined("doc:d1".into(), 7, None),
            JoinReply::Accepted
        );
        assert!(matches!(rx.try_recv(), Ok(ChannelEvent::Joined { .. })));
        assert_eq!(channels.unregister("doc:d1", handle), Some(7));
    }

    #[tokio::test]
    async fn channel_sync_apply_worker_retries_on_concurrent_local_write_conflict() {
        use yrs::updates::decoder::Decode;
        use yrs::{Doc, GetString, ReadTxn, StateVector, Text, Transact, Update};

        let make_state = |cid: u64, content: &str| {
            let doc = Doc::with_client_id(cid);
            let txt = doc.get_or_insert_text("body");
            let mut txn = doc.transact_mut();
            txt.insert(&mut txn, 0, content);
            txn.encode_state_as_update_v1(&StateVector::default())
        };

        let base = make_state(1, "Base");
        let local_concurrent = {
            let doc = Doc::with_client_id(2);
            {
                let mut txn = doc.transact_mut();
                txn.apply_update(Update::decode_v1(&base).unwrap()).unwrap();
            }
            let txt = doc.get_or_insert_text("body");
            let mut txn = doc.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [concurrent-local]");
            txn.encode_state_as_update_v1(&StateVector::default())
        };
        let remote_delta = {
            let doc = Doc::with_client_id(3);
            {
                let mut txn = doc.transact_mut();
                txn.apply_update(Update::decode_v1(&base).unwrap()).unwrap();
            }
            let txt = doc.get_or_insert_text("body");
            let mut txn = doc.transact_mut();
            let end = txt.len(&txn);
            txt.insert(&mut txn, end, " [remote]");
            txn.encode_update_v1()
        };

        let (actor_tx, mut actor_rx) = mpsc::unbounded_channel();
        let (bg_tx, mut bg_rx) = mpsc::unbounded_channel();
        let channel_manager = Arc::new(StdMutex::new(ChannelManager::default()));
        let revoked_channels = Arc::new(StdMutex::new(RevokedChannelsState::default()));
        let sync_epochs = Arc::new(ChannelSyncEpochs::default());
        let slice = SliceId::new("space:s1");
        let (g, s) = sync_epochs.snapshot(&slice);

        let frame = ChannelSyncBinaryFrame {
            request_id: 9,
            seq: 2,
            is_full_snapshot: false,
            channel: "doc:d1".into(),
            generation: "gen1".into(),
            payload: remote_delta.into(),
        };

        let _handle = spawn_channel_sync_apply_worker(
            actor_tx,
            channel_manager,
            revoked_channels,
            sync_epochs,
            g,
            s,
            bg_tx,
            Some(slice),
            frame,
            64,
            1024 * 1024,
        );

        // Attempt 1: Read returns `base` at used_at=100; Write hits Conflict because a concurrent
        // local write advanced used_at to 101 while spawn_blocking was merging!
        match actor_rx.recv().await.unwrap() {
            ActorCmd::ReadChannelCacheRecord { channel, reply } => {
                assert_eq!(channel, "doc:d1");
                let _ = reply.send(Ok(Some(ChannelCacheRecord {
                    generation: "gen1".into(),
                    seq: 1,
                    used_at: 100,
                    state: base.clone(),
                })));
            }
            _ => panic!("expected first ReadChannelCacheRecord"),
        }
        match actor_rx.recv().await.unwrap() {
            ActorCmd::WriteSyncedChannelCache {
                expected_used_at,
                reply,
                ..
            } => {
                assert_eq!(expected_used_at, Some(Some(100)));
                let _ = reply.send(Ok(SyncedChannelCacheWrite::Conflict));
            }
            _ => panic!("expected first WriteSyncedChannelCache"),
        }

        // Attempt 2: Worker re-reads latest state (`local_concurrent` at used_at=101) and re-merges!
        match actor_rx.recv().await.unwrap() {
            ActorCmd::ReadChannelCacheRecord { channel, reply } => {
                assert_eq!(channel, "doc:d1");
                let _ = reply.send(Ok(Some(ChannelCacheRecord {
                    generation: "gen1".into(),
                    seq: 1,
                    used_at: 101,
                    state: local_concurrent.clone(),
                })));
            }
            _ => panic!("expected second ReadChannelCacheRecord after Conflict"),
        }
        let persisted_state = match actor_rx.recv().await.unwrap() {
            ActorCmd::WriteSyncedChannelCache {
                expected_used_at,
                seq,
                state,
                reply,
                ..
            } => {
                assert_eq!(expected_used_at, Some(Some(101)));
                assert_eq!(seq, 2);
                let _ = reply.send(Ok(SyncedChannelCacheWrite::Written));
                state
            }
            _ => panic!("expected second WriteSyncedChannelCache after Conflict"),
        };

        let merged_doc = Doc::new();
        merged_doc
            .transact_mut()
            .apply_update(Update::decode_v1(&persisted_state).unwrap())
            .unwrap();
        let text = merged_doc
            .get_or_insert_text("body")
            .get_string(&merged_doc.transact());
        assert!(text.contains("Base"), "missing Base: {text}");
        assert!(
            text.contains("[concurrent-local]"),
            "concurrent offline edit must survive TOCTOU retry: {text}"
        );
        assert!(
            text.contains("[remote]"),
            "remote delta must be present after retry: {text}"
        );

        assert!(matches!(
            bg_rx.recv().await,
            Some(ChannelSyncBgEvent::PullApplied {
                request_id: 9,
                retry_full: None,
            })
        ));
    }

    #[test]
    fn channel_sync_epochs_caps_per_slice_and_bumps_global() {
        let epochs = ChannelSyncEpochs::default();
        let first = SliceId::new("space:0");
        let (g0, s0) = epochs.snapshot(&first);

        for i in 0..MAX_TRACKED_SLICE_EPOCHS {
            epochs.bump_slice(&SliceId::new(format!("space:{i}")));
        }
        assert_eq!(epochs.global.load(Ordering::Acquire), g0);
        assert_eq!(
            epochs.per_slice.lock().unwrap().len(),
            MAX_TRACKED_SLICE_EPOCHS
        );

        // Inserting the (MAX_TRACKED_SLICE_EPOCHS + 1)-th distinct slice must bump global
        // and clear the map so memory stays strictly bounded.
        epochs.bump_slice(&SliceId::new("space:overflow"));
        assert_eq!(epochs.global.load(Ordering::Acquire), g0 + 1);
        assert_eq!(epochs.per_slice.lock().unwrap().len(), 1);
        assert!(!epochs.matches(&first, g0, s0));
    }

    #[test]
    fn revoked_channels_prunes_by_slice_and_guards_newer_revocation() {
        let mut revoked = RevokedChannelsState::default();
        let s1 = SliceId::new("space:s1");

        revoked.insert_slice_revoked(&s1, vec!["doc:a".into(), "doc:b".into()]);
        assert_eq!(revoked.by_slice.get(&s1).map(HashSet::len), Some(2));
        let seq_after_first = revoked.current_seq();

        // Removing a channel whose revocation happened at <= check_seq succeeds and prunes by_slice.
        assert!(revoked.remove_channel_if_not_revoked_since("doc:a", seq_after_first));
        assert!(!revoked.contains("doc:a"));
        assert_eq!(revoked.by_slice.get(&s1).map(HashSet::len), Some(1));

        // A newer revocation arriving after check_seq (e.g. ChannelRevoked mid-check) MUST NOT
        // be cleared by the older check's confirmation!
        let check_seq = revoked.current_seq();
        revoked.insert_channel("doc:b".into());
        assert!(!revoked.remove_channel_if_not_revoked_since("doc:b", check_seq));
        assert!(revoked.contains("doc:b"));

        // Removing doc:b unconditionally prunes the now-empty slice entry from by_slice.
        revoked.remove_channel("doc:b");
        assert!(!revoked.by_slice.contains_key(&s1));
    }

    #[test]
    fn session_channel_sync_drop_filters_stale_pending_pulls_and_requeues_digest_evals() {
        let pending_queue = Arc::new(StdMutex::new(PendingChannelSyncQueue::default()));
        let epochs = Arc::new(ChannelSyncEpochs::default());
        let s_valid = SliceId::new("space:valid");
        let s_stale = SliceId::new("space:stale");
        let (gv, sv) = epochs.snapshot(&s_valid);
        let (gs, ss) = epochs.snapshot(&s_stale);

        {
            let mut session =
                SessionChannelSync::new(Arc::clone(&pending_queue), Arc::clone(&epochs));
            session.coord.enqueue_pull(PendingPull {
                slice: Some(s_valid.clone()),
                channel: "doc:pull-valid".into(),
                digest_generation: "g1".into(),
                digest_seq: 1,
                digest_bytes: 16,
                cached_generation: None,
                cached_seq: None,
                global_epoch: gv,
                slice_epoch: sv,
                retry_attempts: 0,
            });
            session.coord.enqueue_pull(PendingPull {
                slice: Some(s_stale.clone()),
                channel: "doc:pull-stale".into(),
                digest_generation: "g1".into(),
                digest_seq: 1,
                digest_bytes: 16,
                cached_generation: None,
                cached_seq: None,
                global_epoch: gs,
                slice_epoch: ss,
                retry_attempts: 0,
            });
            session.track_digest_eval(
                10,
                InFlightDigestEval {
                    slice: Some(s_valid.clone()),
                    channels: vec!["doc:eval-valid".into()],
                    global_epoch: gv,
                    slice_epoch: sv,
                },
            );
            session.track_digest_eval(
                11,
                InFlightDigestEval {
                    slice: Some(s_stale.clone()),
                    channels: vec!["doc:eval-stale".into()],
                    global_epoch: gs,
                    slice_epoch: ss,
                },
            );

            // Also verify promoted `ready_retry_check` is epoch-filtered on Drop.
            let t0 = Instant::now();
            let req_valid = session.coord.start_check(
                Some(s_valid.clone()),
                vec!["doc:ready-retry-valid".into()],
                gv,
                sv,
                0,
                0,
            );
            let failed_valid = session.coord.finish_in_flight_check(req_valid).unwrap();
            let delay = session.coord.schedule_check_retry(failed_valid, t0).unwrap();
            assert!(session.coord.promote_ready_retry_check(t0 + delay));

            // Simulate concurrent evict_slice / SliceRevoked bumping s_stale BEFORE session drops.
            epochs.bump_slice(&s_stale);
        }

        let mut q = pending_queue.lock().unwrap();
        let mut requeued = Vec::new();
        while let Some((slice, chs)) = q.pop_next_batch(64) {
            requeued.push((slice, chs));
        }
        assert_eq!(
            requeued,
            vec![(
                Some(s_valid),
                vec![
                    "doc:eval-valid".to_string(),
                    "doc:ready-retry-valid".to_string(),
                    "doc:pull-valid".to_string()
                ]
            )]
        );
    }
}

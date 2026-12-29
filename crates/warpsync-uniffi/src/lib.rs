//! UniFFI mobile bindings (Swift/iOS & Kotlin/Android) for WarpSync.

use serde::Serialize;
use serde_json::Value as JsonValue;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use warpsync_client::{
    ChannelEvent, ChannelHandle, ClientError, LocalClientConfig, LocalWriteResult, MutationOutcome,
    ReadTxHandle, SliceHandle, SliceOptions, StaticTokenProvider, SyncSessionConfig,
    WarpSyncClient, WarpSyncClientConfig, WriteTxHandle, DEFAULT_READ_POOL_SIZE,
};
use warpsync_protocol::{RequestId, RowOp, SliceId};
use warpsync_sqlite::{SchemaDef, SchemaDiffReport, SqlValue};

uniffi::setup_scaffolding!();

/// Errors returned across the UniFFI boundary to Swift and Kotlin callers.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum MobileSyncError {
    #[error("invalid input: {msg}")]
    InvalidInput { msg: String },
    #[error("sync client error: {msg}")]
    Client { msg: String },
    #[error("client is closed")]
    Closed,
}

/// What happened when the app sent a mutation to its server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum MobileMutationOutcome {
    /// The server took the write. The local edit stays until the change syncs back.
    Accepted,
    /// The server refused the write. The local edit is rolled back.
    Rejected,
    /// The server could not be reached, or failed. The mutation is handed out again later.
    Retry,
}

/// Connection and runtime configuration passed from Swift or Kotlin into
/// [`WarpSyncMobileClient::connect`].
///
/// `schema_json` accepts a serialized `SchemaDef`, including optional `source_name`
/// on columns to alias wire column names (e.g. `snake_case`) to local SQLite column names.
#[derive(Debug, Clone, uniffi::Record)]
pub struct MobileConnectOptions {
    pub ws_url: String,
    pub client_id: String,
    pub db_path: Option<String>,
    pub token: String,
    pub slices: Vec<String>,
    pub schema_json: String,
    pub initial_backoff_ms: Option<u32>,
    pub max_backoff_ms: Option<u32>,
    pub refresh_before_expiry_ms: Option<u32>,
    pub ping_interval_ms: Option<u32>,
    pub pong_timeout_ms: Option<u32>,
    pub connect_timeout_ms: Option<u32>,
    #[uniffi(default = None)]
    pub slice_tables: Option<HashMap<String, Vec<String>>>,
    #[uniffi(default = None)]
    pub channel_cache_max_bytes: Option<u64>,
    #[uniffi(default = None)]
    pub max_synced_channel_bytes: Option<u64>,
}

/// Configuration for opening an offline-first local SQLite database via
/// [`WarpSyncMobileClient::open_local`].
///
/// `schema_json` accepts a serialized `SchemaDef`, including optional `source_name`
/// on columns to alias wire column names (e.g. `snake_case`) to local SQLite column names.
#[derive(Debug, Clone, uniffi::Record)]
pub struct MobileLocalOptions {
    pub db_path: Option<String>,
    pub schema_json: String,
    #[uniffi(default = None)]
    pub slice_tables: Option<HashMap<String, Vec<String>>>,
    #[uniffi(default = None)]
    pub read_pool_size: Option<u32>,
    #[uniffi(default = None)]
    pub channel_cache_max_bytes: Option<u64>,
}

/// Configuration for attaching a WebSocket sync session via
/// [`WarpSyncMobileClient::connect_sync`].
#[derive(Debug, Clone, uniffi::Record)]
pub struct MobileSyncSessionOptions {
    pub ws_url: String,
    pub client_id: String,
    pub token: String,
    pub slices: Vec<String>,
    #[uniffi(default = None)]
    pub initial_backoff_ms: Option<u32>,
    #[uniffi(default = None)]
    pub max_backoff_ms: Option<u32>,
    #[uniffi(default = None)]
    pub refresh_before_expiry_ms: Option<u32>,
    #[uniffi(default = None)]
    pub ping_interval_ms: Option<u32>,
    #[uniffi(default = None)]
    pub pong_timeout_ms: Option<u32>,
    #[uniffi(default = None)]
    pub connect_timeout_ms: Option<u32>,
    #[uniffi(default = None)]
    pub max_synced_channel_bytes: Option<u64>,
}

/// Options controlling sync priority and post-unsubscribe TTL retention for
/// [`WarpSyncMobileClient::subscribe_slice`].
#[derive(Debug, Clone, uniffi::Record)]
pub struct MobileSliceOptions {
    #[uniffi(default = 0)]
    pub priority: u8,
    #[uniffi(default = None)]
    pub ttl_ms: Option<u64>,
}

/// Result of executing a local SQL statement or batch against co-located non-synced tables.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct MobileLocalWriteResult {
    pub rows_affected: u64,
    pub touched_tables: Vec<String>,
}

/// Cached binary payload and history generation for a multiplexed channel stored in local SQLite.
#[derive(Debug, Clone, PartialEq, Eq, uniffi::Record)]
pub struct MobileChannelCacheEntry {
    pub generation: String,
    pub state: Vec<u8>,
}

/// Callback interface implemented by Swift/Kotlin code to observe reactive SQLite queries.
#[uniffi::export(callback_interface)]
pub trait QueryObserver: Send + Sync {
    fn on_rows(&self, rows_json: String);
}

/// Callback interface implemented by Swift/Kotlin code to observe table-level SQLite changes.
#[uniffi::export(callback_interface)]
pub trait TableChangeObserver: Send + Sync {
    fn on_tables_changed(&self, tables: Vec<String>);
}

/// Callback interface implemented by Swift/Kotlin code to observe sync status transitions.
#[uniffi::export(callback_interface)]
pub trait StatusObserver: Send + Sync {
    fn on_status_changed(&self, status_json: String);
}

/// Callback interface implemented by Swift/Kotlin code to observe multiplexed binary channels.
#[uniffi::export(callback_interface)]
pub trait ChannelObserver: Send + Sync {
    fn on_joined(&self, channel: String, channel_id: u32, meta_json: Option<String>);
    fn on_binary(&self, channel: String, channel_id: u32, kind: u8, payload: Vec<u8>);
    fn on_revoked(&self, channel: String, channel_id: u32, reason: Option<String>);
    fn on_error(&self, channel: String, code: String, message: String, meta_json: Option<String>);
    fn on_disconnected(&self, channel: String);
}

#[derive(Serialize)]
struct SchemaDiffReportJson {
    created_tables: Vec<String>,
    rebuilt_tables: Vec<String>,
    dropped_tables: Vec<String>,
    added_columns: Vec<(String, String)>,
    created_indexes: Vec<String>,
    dropped_indexes: Vec<String>,
    resync_triggered: bool,
}

impl From<SchemaDiffReport> for SchemaDiffReportJson {
    fn from(r: SchemaDiffReport) -> Self {
        Self {
            created_tables: r.created_tables,
            rebuilt_tables: r.rebuilt_tables,
            dropped_tables: r.dropped_tables,
            added_columns: r.added_columns,
            created_indexes: r.created_indexes,
            dropped_indexes: r.dropped_indexes,
            resync_triggered: r.resync_triggered,
        }
    }
}

struct CancellableTaskEntry {
    cancelled: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct SubscriptionRegistry {
    closed: bool,
    tasks: HashMap<u64, JoinHandle<()>>,
    table_tasks: HashMap<u64, CancellableTaskEntry>,
    status_tasks: HashMap<u64, CancellableTaskEntry>,
    channel_tasks: HashMap<u64, CancellableTaskEntry>,
    next_status_id: u64,
    next_channel_id: u64,
}

fn block_on_runtime<F: Future>(runtime: &Runtime, fut: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| runtime.block_on(fut))
    } else {
        runtime.block_on(fut)
    }
}

fn try_block_on_runtime<F: Future>(runtime: &Runtime, fut: F) -> Option<F::Output> {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            Some(tokio::task::block_in_place(|| runtime.block_on(fut)))
        }
        Ok(_) => None,
        Err(_) => Some(runtime.block_on(fut)),
    }
}

/// Ref-counted handle for a joined multiplexed binary channel acquired via
/// [`WarpSyncMobileClient::join_channel`].
#[derive(uniffi::Object)]
pub struct MobileChannelHandle {
    channel: String,
    sub_id: u64,
    handle: StdMutex<Option<ChannelHandle>>,
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileChannelHandle {
    /// Returns the channel name managed by this handle.
    pub fn channel(&self) -> String {
        self.channel.clone()
    }

    /// Returns the server-assigned canonical `channel_id` when joined, or `None` while offline.
    pub fn channel_id(&self) -> Option<u32> {
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.as_ref().and_then(|h| h.channel_id())
    }

    /// Sends a binary payload (`kind`, `payload`) on this channel.
    pub fn send_binary(&self, kind: u8, payload: Vec<u8>) -> Result<(), MobileSyncError> {
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        handle.send_binary(kind, &payload).map_err(client_err)
    }

    /// Leaves this channel and stops forwarding events. Idempotent.
    pub fn leave(&self) {
        let maybe_handle = {
            let mut guard = self
                .handle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.take()
        };
        if let Some(handle) = maybe_handle {
            handle.leave();
        }
        let maybe_entry = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.channel_tasks.remove(&self.sub_id)
        };
        if let Some(entry) = maybe_entry {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
            let _ = try_block_on_runtime(&self.runtime, entry.handle);
        }
    }
}

impl Drop for MobileChannelHandle {
    fn drop(&mut self) {
        self.leave();
    }
}

/// Ref-counted subscription handle for a single dynamic slice acquired via
/// [`WarpSyncMobileClient::subscribe_slice`].
#[derive(uniffi::Object)]
pub struct MobileSliceHandle {
    slice: String,
    handle: StdMutex<Option<SliceHandle>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileSliceHandle {
    /// Returns the slice identifier managed by this handle.
    pub fn slice(&self) -> String {
        self.slice.clone()
    }

    /// Decrements the slice's refcount and releases this handle. When the refcount reaches zero
    /// (and the slice is not pinned), stops live updates while keeping local SQLite rows and
    /// cursor warm (or starts the configured TTL grace timer before unsubscribing and evicting).
    /// Idempotent.
    pub fn unsubscribe(&self) {
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(handle) = handle {
            block_on_runtime(&self.runtime, handle.unsubscribe());
        }
    }

    /// Decrements the slice's refcount and releases this handle. When the refcount reaches zero
    /// (and the slice is not pinned), immediately unsubscribes and evicts local SQLite rows and
    /// cursor without waiting for any TTL grace timer. Idempotent.
    pub fn unsubscribe_and_evict(&self) {
        let handle = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(handle) = handle {
            block_on_runtime(&self.runtime, handle.unsubscribe_and_evict());
        }
    }
}

/// Active table-level change subscription returned by [`WarpSyncMobileClient::subscribe_tables`].
///
/// Calling [`Self::unsubscribe`] or dropping this object cancels the forwarding task cleanly.
#[derive(uniffi::Object)]
pub struct MobileTableSubscription {
    id: u64,
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileTableSubscription {
    /// Unsubscribes and cancels the background forwarding task. Idempotent.
    pub fn unsubscribe(&self) {
        let maybe_entry = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.table_tasks.remove(&self.id)
        };
        if let Some(entry) = maybe_entry {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
            let _ = block_on_runtime(&self.runtime, entry.handle);
        }
    }
}

impl Drop for MobileTableSubscription {
    fn drop(&mut self) {
        let maybe_entry = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.table_tasks.remove(&self.id)
        };
        if let Some(entry) = maybe_entry {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
    }
}

/// Active sync status subscription returned by [`WarpSyncMobileClient::subscribe_status`].
///
/// Calling [`Self::unsubscribe`] or dropping this object cancels the forwarding task cleanly.
#[derive(uniffi::Object)]
pub struct MobileStatusSubscription {
    id: u64,
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileStatusSubscription {
    /// Unsubscribes and cancels the background status forwarding task. Idempotent.
    pub fn unsubscribe(&self) {
        let maybe_entry = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.status_tasks.remove(&self.id)
        };
        if let Some(entry) = maybe_entry {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
            let _ = block_on_runtime(&self.runtime, entry.handle);
        }
    }
}

impl Drop for MobileStatusSubscription {
    fn drop(&mut self) {
        let maybe_entry = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.status_tasks.remove(&self.id)
        };
        if let Some(entry) = maybe_entry {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
    }
}

/// Interactive `BEGIN IMMEDIATE` write transaction handle returned by
/// [`WarpSyncMobileClient::begin_write_tx`].
///
/// Accumulates touched tables across statements and notifies reactive queries/table observers
/// atomically on [`Self::commit`]. Dropping this object without committing guarantees a clean
/// rollback with zero notifications.
#[derive(uniffi::Object)]
pub struct MobileWriteTx {
    tx: StdMutex<Option<WriteTxHandle>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileWriteTx {
    /// Executes a typed SQL query inside this write transaction and returns rows as a JSON array.
    pub fn query_json(&self, sql: String, params_json: String) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let rows = block_on_runtime(&self.runtime, handle.query(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&rows).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize query rows: {err}"),
        })
    }

    /// Executes a raw SQL query inside this write transaction and returns JSON
    /// `{ "column_names": [...], "rows": [...] }`.
    pub fn query_raw_json(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let raw = block_on_runtime(&self.runtime, handle.query_raw(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&raw).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize raw query result: {err}"),
        })
    }

    /// Executes a parameterized SQL statement against co-located local tables inside this transaction.
    pub fn execute_local(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let res = block_on_runtime(&self.runtime, handle.execute_local(&sql, &params))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a SQL batch against co-located local tables inside this transaction.
    pub fn execute_local_batch(&self, sql: String) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let res = block_on_runtime(&self.runtime, handle.execute_local_batch(&sql))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a parameterized local SQL statement once per row in `param_rows_json` inside this
    /// transaction.
    pub fn execute_local_many(
        &self,
        sql: String,
        param_rows_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let param_rows = parse_json_param_rows(&param_rows_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let res = block_on_runtime(&self.runtime, handle.execute_local_many(&sql, param_rows))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a SQL statement without synced-table write denial inside this transaction.
    pub fn execute_unchecked(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let res = block_on_runtime(&self.runtime, handle.execute_unchecked(&sql, &params))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a parameterized SQL statement once per row in `param_rows_json` without
    /// synced-table write denial inside this transaction.
    pub fn execute_unchecked_many(
        &self,
        sql: String,
        param_rows_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let param_rows = parse_json_param_rows(&param_rows_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let res = block_on_runtime(
            &self.runtime,
            handle.execute_unchecked_many(&sql, param_rows),
        )
        .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Commits the write transaction and triggers reactive query/table notifications.
    pub fn commit(&self) -> Result<(), MobileSyncError> {
        let handle = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or(MobileSyncError::Closed)?;
        block_on_runtime(&self.runtime, handle.commit()).map_err(client_err)
    }

    /// Rolls back the write transaction cleanly without firing notifications.
    pub fn rollback(&self) -> Result<(), MobileSyncError> {
        let handle = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or(MobileSyncError::Closed)?;
        block_on_runtime(&self.runtime, handle.rollback()).map_err(client_err)
    }
}

impl Drop for MobileWriteTx {
    fn drop(&mut self) {
        let handle = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = try_block_on_runtime(&self.runtime, handle.rollback());
        }
    }
}

/// Interactive `BEGIN DEFERRED` read transaction handle returned by
/// [`WarpSyncMobileClient::begin_read_tx`].
///
/// Provides a consistent read snapshot across multiple queries (running on the WAL read pool for
/// file-backed databases). Calling [`Self::finish`] or dropping this object returns the connection
/// to the read pool cleanly.
#[derive(uniffi::Object)]
pub struct MobileReadTx {
    tx: StdMutex<Option<ReadTxHandle>>,
    runtime: Arc<Runtime>,
}

#[uniffi::export]
impl MobileReadTx {
    /// Executes a typed SQL query against this read snapshot and returns rows as a JSON array.
    pub fn query_json(&self, sql: String, params_json: String) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let rows = block_on_runtime(&self.runtime, handle.query(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&rows).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize query rows: {err}"),
        })
    }

    /// Executes a raw SQL query against this read snapshot and returns JSON
    /// `{ "column_names": [...], "rows": [...] }`.
    pub fn query_raw_json(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let guard = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let handle = guard.as_ref().ok_or(MobileSyncError::Closed)?;
        let raw = block_on_runtime(&self.runtime, handle.query_raw(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&raw).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize raw query result: {err}"),
        })
    }

    /// Ends the read transaction and returns the underlying connection to the read pool. Idempotent.
    pub fn finish(&self) {
        let handle = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = block_on_runtime(&self.runtime, handle.finish());
        }
    }
}

impl Drop for MobileReadTx {
    fn drop(&mut self) {
        let handle = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(handle) = handle {
            let _ = try_block_on_runtime(&self.runtime, handle.finish());
        }
    }
}

/// UniFFI-exported WarpSync client owning its own multi-threaded Tokio runtime so
/// Swift and Kotlin applications never need to manage async runtimes.
#[derive(uniffi::Object)]
pub struct WarpSyncMobileClient {
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
    client: WarpSyncClient,
    token_provider: StdMutex<Option<Arc<StaticTokenProvider>>>,
    runtime: Arc<Runtime>,
}

impl Drop for WarpSyncMobileClient {
    fn drop(&mut self) {
        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.closed = true;
        for (_, handle) in guard.tasks.drain() {
            handle.abort();
        }
        for (_, entry) in guard.table_tasks.drain() {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
        for (_, entry) in guard.status_tasks.drain() {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
        for (_, entry) in guard.channel_tasks.drain() {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
    }
}

impl WarpSyncMobileClient {
    fn block_on<F: Future>(&self, fut: F) -> F::Output {
        block_on_runtime(&self.runtime, fut)
    }
}

#[uniffi::export]
impl WarpSyncMobileClient {
    /// Connects a new WarpSync client backed by local typed SQLite and an automatic
    /// reconnecting WebSocket supervisor.
    #[uniffi::constructor]
    pub fn connect(options: MobileConnectOptions) -> Result<Arc<Self>, MobileSyncError> {
        let schema: SchemaDef =
            serde_json::from_str(&options.schema_json).map_err(|err| {
                MobileSyncError::InvalidInput {
                    msg: format!("invalid schema_json: {err}"),
                }
            })?;

        let mut config = WarpSyncClientConfig::new(options.ws_url, options.client_id);
        config.db_path = options.db_path.map(PathBuf::from);
        if let Some(slice_tables) = options.slice_tables {
            config.slice_tables = Some(slice_tables.into_iter().collect());
        }
        config.channel_cache_max_bytes = options.channel_cache_max_bytes;
        if let Some(max_bytes) = options.max_synced_channel_bytes {
            config.max_synced_channel_bytes = max_bytes;
        }

        if let Some(ms) = options.initial_backoff_ms {
            config.initial_backoff = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.max_backoff_ms {
            config.max_backoff = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.refresh_before_expiry_ms {
            config.refresh_before_expiry = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.ping_interval_ms {
            config.ping_interval = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.pong_timeout_ms {
            config.pong_timeout = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.connect_timeout_ms {
            config.connect_timeout = Duration::from_millis(u64::from(ms));
        }

        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("warpsync-mobile")
                .build()
                .map_err(|err| MobileSyncError::Client {
                    msg: format!("failed to create tokio runtime: {err}"),
                })?,
        );

        let slice_ids: Vec<SliceId> = options.slices.into_iter().map(SliceId::new).collect();
        let token_provider = Arc::new(StaticTokenProvider::new(options.token, slice_ids));

        let client = runtime
            .block_on(WarpSyncClient::connect(
                config,
                schema,
                token_provider.clone(),
            ))
            .map_err(client_err)?;

        Ok(Arc::new(Self {
            subscriptions: Arc::new(StdMutex::new(SubscriptionRegistry::default())),
            client,
            token_provider: StdMutex::new(Some(token_provider)),
            runtime,
        }))
    }

    /// Opens an offline-first local SQLite database without starting any WebSocket sync session.
    ///
    /// Local queries, writes, reactive subscriptions, and interactive transactions work
    /// immediately. Call [`Self::connect_sync`] later to attach live WebSocket sync.
    #[uniffi::constructor]
    pub fn open_local(options: MobileLocalOptions) -> Result<Arc<Self>, MobileSyncError> {
        let schema: SchemaDef =
            serde_json::from_str(&options.schema_json).map_err(|err| {
                MobileSyncError::InvalidInput {
                    msg: format!("invalid schema_json: {err}"),
                }
            })?;

        let config = LocalClientConfig {
            db_path: options.db_path.map(PathBuf::from),
            schema,
            slice_tables: options.slice_tables.unwrap_or_default(),
            read_pool_size: options
                .read_pool_size
                .map(|n| n as usize)
                .unwrap_or(DEFAULT_READ_POOL_SIZE),
            channel_cache_max_bytes: options.channel_cache_max_bytes,
        };

        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("warpsync-mobile")
                .build()
                .map_err(|err| MobileSyncError::Client {
                    msg: format!("failed to create tokio runtime: {err}"),
                })?,
        );

        let client = runtime
            .block_on(WarpSyncClient::open_local(config))
            .map_err(client_err)?;

        Ok(Arc::new(Self {
            subscriptions: Arc::new(StdMutex::new(SubscriptionRegistry::default())),
            client,
            token_provider: StdMutex::new(None),
            runtime,
        }))
    }

    /// Attaches (or replaces) the background WebSocket sync session against the open local
    /// SQLite database.
    pub fn connect_sync(&self, options: MobileSyncSessionOptions) -> Result<(), MobileSyncError> {
        let slice_ids: Vec<SliceId> = options.slices.into_iter().map(SliceId::new).collect();
        let token_provider = Arc::new(StaticTokenProvider::new(options.token, slice_ids.clone()));

        let mut sync_config =
            SyncSessionConfig::new(options.ws_url, options.client_id, token_provider.clone());
        sync_config.initial_slices = slice_ids;
        if let Some(max_bytes) = options.max_synced_channel_bytes {
            sync_config.max_synced_channel_bytes = max_bytes;
        }
        if let Some(ms) = options.initial_backoff_ms {
            sync_config.initial_backoff = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.max_backoff_ms {
            sync_config.max_backoff = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.refresh_before_expiry_ms {
            sync_config.refresh_before_expiry = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.ping_interval_ms {
            sync_config.ping_interval = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.pong_timeout_ms {
            sync_config.pong_timeout = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = options.connect_timeout_ms {
            sync_config.connect_timeout = Duration::from_millis(u64::from(ms));
        }

        self.block_on(self.client.connect_sync(sync_config))
            .map_err(client_err)?;
        *self
            .token_provider
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(token_provider);
        Ok(())
    }

    /// Stops only the WebSocket sync session and transitions status to `Disconnected`, keeping
    /// local SQLite reads, writes, transactions, and reactive subscriptions alive.
    pub fn disconnect_sync(&self) -> Result<(), MobileSyncError> {
        self.block_on(self.client.disconnect_sync())
            .map_err(client_err)
    }

    /// Joins a multiplexed binary channel on the existing WarpSync WebSocket and forwards events
    /// to `observer`.
    pub fn join_channel(
        &self,
        channel: String,
        meta_json: Option<String>,
        observer: Box<dyn ChannelObserver>,
    ) -> Result<Arc<MobileChannelHandle>, MobileSyncError> {
        let meta = match meta_json {
            Some(ref raw) if !raw.trim().is_empty() => {
                Some(serde_json::from_str::<serde_json::Value>(raw).map_err(|err| {
                    MobileSyncError::InvalidInput {
                        msg: format!("invalid channel meta_json: {err}"),
                    }
                })?)
            }
            _ => None,
        };

        {
            let guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed {
                return Err(MobileSyncError::Closed);
            }
        }

        let (handle, mut rx) = self
            .client
            .join_channel(channel.clone(), meta)
            .map_err(client_err)?;
        let observer: Arc<dyn ChannelObserver> = Arc::from(observer);

        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            handle.leave();
            return Err(MobileSyncError::Closed);
        }
        let sub_id = guard.next_channel_id;
        guard.next_channel_id = guard.next_channel_id.wrapping_add(1);

        let cancelled = Arc::new(AtomicBool::new(false));
        let task_cancelled = Arc::clone(&cancelled);
        let task = self.runtime.spawn(async move {
            while let Some(ev) = rx.recv().await {
                if task_cancelled.load(Ordering::Acquire) {
                    break;
                }
                match ev {
                    ChannelEvent::Joined {
                        channel,
                        channel_id,
                        meta,
                    } => {
                        let meta_str = meta.and_then(|v| serde_json::to_string(&v).ok());
                        observer.on_joined(channel, channel_id, meta_str);
                    }
                    ChannelEvent::Binary {
                        channel,
                        channel_id,
                        kind,
                        payload,
                    } => {
                        observer.on_binary(channel, channel_id, kind, Vec::from(payload));
                    }
                    ChannelEvent::Revoked {
                        channel,
                        channel_id,
                        reason,
                    } => {
                        observer.on_revoked(channel, channel_id, reason);
                    }
                    ChannelEvent::Error {
                        channel,
                        code,
                        message,
                        meta,
                    } => {
                        let meta_str = meta.and_then(|v| serde_json::to_string(&v).ok());
                        observer.on_error(channel, code, message, meta_str);
                    }
                    ChannelEvent::Disconnected { channel } => {
                        observer.on_disconnected(channel);
                    }
                }
            }
        });
        guard.channel_tasks.insert(
            sub_id,
            CancellableTaskEntry {
                cancelled,
                handle: task,
            },
        );

        Ok(Arc::new(MobileChannelHandle {
            channel,
            sub_id,
            handle: StdMutex::new(Some(handle)),
            subscriptions: Arc::clone(&self.subscriptions),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Sends a binary payload on a joined channel by name.
    pub fn send_channel_binary(
        &self,
        channel: String,
        kind: u8,
        payload: Vec<u8>,
    ) -> Result<(), MobileSyncError> {
        self.client
            .send_channel_binary(&channel, kind, &payload)
            .map_err(client_err)
    }

    /// Reads the cached binary state and generation for `channel` from local SQLite, touching
    /// `used_at` for LRU retention when found.
    pub fn read_channel_cache(
        &self,
        channel: String,
    ) -> Result<Option<MobileChannelCacheEntry>, MobileSyncError> {
        let entry = self
            .block_on(self.client.read_channel_cache(&channel))
            .map_err(client_err)?;
        Ok(entry.map(|e| MobileChannelCacheEntry {
            generation: e.generation,
            state: e.state,
        }))
    }

    /// Writes (upserts) a channel's cached generation and binary state into local SQLite,
    /// enforcing the configured byte budget via LRU eviction.
    pub fn write_channel_cache(
        &self,
        channel: String,
        generation: String,
        state: Vec<u8>,
    ) -> Result<(), MobileSyncError> {
        self.block_on(self.client.write_channel_cache(&channel, &generation, state))
            .map_err(client_err)
    }

    /// Removes the cached entry for `channel` from local SQLite, if present.
    pub fn remove_channel_cache(&self, channel: String) -> Result<(), MobileSyncError> {
        self.block_on(self.client.remove_channel_cache(&channel))
            .map_err(client_err)
    }

    /// Removes all entries from the SQLite channel disk cache.
    pub fn clear_channel_cache(&self) -> Result<(), MobileSyncError> {
        self.block_on(self.client.clear_channel_cache())
            .map_err(client_err)
    }

    /// Requests background Yjs channel sync for `channels`, optionally associating ownership with
    /// `slice` in `__warpsync_channel_slices`.
    pub fn sync_channels(
        &self,
        channels: Vec<String>,
        slice: Option<String>,
    ) -> Result<(), MobileSyncError> {
        self.block_on(
            self.client
                .sync_channels(channels, slice.map(SliceId::new)),
        )
        .map_err(client_err)
    }

    /// Subscribes to sync status changes and pushes JSON-serialized [`SyncStatus`] updates to
    /// `observer` immediately and on every subsequent transition.
    pub fn subscribe_status(
        &self,
        observer: Box<dyn StatusObserver>,
    ) -> Result<Arc<MobileStatusSubscription>, MobileSyncError> {
        {
            let guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed {
                return Err(MobileSyncError::Closed);
            }
        }

        let mut status_rx = self.client.subscribe_status();
        let initial_status = status_rx.borrow_and_update().clone();
        let observer: Arc<dyn StatusObserver> = Arc::from(observer);

        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            return Err(MobileSyncError::Closed);
        }

        let sub_id = guard.next_status_id;
        guard.next_status_id = guard.next_status_id.wrapping_add(1);

        let cancelled = Arc::new(AtomicBool::new(false));
        let task_cancelled = Arc::clone(&cancelled);
        let task = self.runtime.spawn(async move {
            let mut pending_initial = Some(initial_status);
            loop {
                if task_cancelled.load(Ordering::Acquire) {
                    break;
                }
                let status = match pending_initial.take() {
                    Some(s) => s,
                    None => {
                        if status_rx.changed().await.is_err() {
                            break;
                        }
                        if task_cancelled.load(Ordering::Acquire) {
                            break;
                        }
                        status_rx.borrow_and_update().clone()
                    }
                };
                let Ok(json) = serde_json::to_string(&status) else {
                    break;
                };
                let obs = Arc::clone(&observer);
                let cb_cancelled = Arc::clone(&task_cancelled);
                if tokio::task::spawn_blocking(move || {
                    if !cb_cancelled.load(Ordering::Acquire) {
                        obs.on_status_changed(json);
                    }
                })
                .await
                .is_err()
                {
                    break;
                }
            }
        });

        guard.status_tasks.insert(
            sub_id,
            CancellableTaskEntry {
                cancelled,
                handle: task,
            },
        );

        Ok(Arc::new(MobileStatusSubscription {
            id: sub_id,
            subscriptions: Arc::clone(&self.subscriptions),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Replaces the authentication token and default slices used on subsequent reconnects/refreshes.
    pub fn update_token(&self, token: String, slices: Vec<String>) {
        let slice_ids: Vec<SliceId> = slices.into_iter().map(SliceId::new).collect();
        let provider = self
            .token_provider
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(provider) = provider {
            provider.update(token, slice_ids);
        }
    }

    /// Waits until the client is connected and every subscribed slice has finished syncing.
    pub fn wait_synced(&self, timeout_ms: u32) -> Result<(), MobileSyncError> {
        let timeout = Duration::from_millis(u64::from(timeout_ms));
        self.block_on(self.client.wait_synced(timeout))
            .map_err(client_err)
    }

    /// Waits until `slice` has finished syncing on the current connection.
    pub fn wait_for_slice(&self, slice: String, timeout_ms: u64) -> Result<(), MobileSyncError> {
        let timeout = Duration::from_millis(timeout_ms);
        self.block_on(self.client.wait_for_slice(&SliceId::new(slice), timeout))
            .map_err(client_err)
    }

    /// Waits until every request ID in `request_ids` has been observed as committed into local
    /// SQLite (via incoming `Tx` deltas or `SnapshotEnd.settled_request_ids`).
    pub fn wait_for_requests(
        &self,
        request_ids: Vec<String>,
        timeout_ms: u64,
    ) -> Result<(), MobileSyncError> {
        let timeout = Duration::from_millis(timeout_ms);
        self.block_on(self.client.wait_for_requests(&request_ids, timeout))
            .map_err(client_err)
    }

    /// Returns `true` if `request_id` has recently been observed as committed into local SQLite.
    pub fn is_request_settled(&self, request_id: String) -> bool {
        self.client.is_request_settled(&request_id)
    }

    /// Waits until every desired granted slice with `priority <= max_priority` has finished syncing.
    pub fn wait_for_priority(
        &self,
        max_priority: u8,
        timeout_ms: u64,
    ) -> Result<(), MobileSyncError> {
        let timeout = Duration::from_millis(timeout_ms);
        self.block_on(self.client.wait_for_priority(max_priority, timeout))
            .map_err(client_err)
    }

    /// Acquires a ref-counted, priority/TTL-aware subscription handle for `slice`.
    pub fn subscribe_slice(
        &self,
        slice: String,
        options: MobileSliceOptions,
    ) -> Result<Arc<MobileSliceHandle>, MobileSyncError> {
        let mut slice_options = SliceOptions::default().with_priority(options.priority);
        if let Some(ttl_ms) = options.ttl_ms {
            slice_options = slice_options.with_ttl(Duration::from_millis(ttl_ms));
        }

        let handle = self
            .block_on(
                self.client
                    .subscribe_slice(SliceId::new(slice.clone()), slice_options),
            )
            .map_err(client_err)?;

        Ok(Arc::new(MobileSliceHandle {
            slice,
            handle: StdMutex::new(Some(handle)),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Explicitly unsubscribes and evicts `slice` from local SQLite state (deleting local rows,
    /// cursor, and pending mutations for that slice and notifying reactive queries/observers).
    pub fn evict_slice(&self, slice: String) -> Result<(), MobileSyncError> {
        self.block_on(self.client.evict_slice(&SliceId::new(slice)))
            .map_err(client_err)
    }

    /// Executes a parameterized SQL statement against co-located local (non-synced) tables
    /// with authorizer protection against writes to synced or `_sync_*` tables.
    pub fn execute_local(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let res = self
            .block_on(self.client.execute_local(sql, params))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a SQL batch against co-located local (non-synced) tables (including FTS5 virtual
    /// tables and indexes) with authorizer protection against writes to synced or `_sync_*` tables.
    pub fn execute_local_batch(
        &self,
        sql: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let res = self
            .block_on(self.client.execute_local_batch(sql))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a parameterized local SQL statement once per row in `param_rows_json` atomically
    /// with authorizer protection against writes to synced or `_sync_*` tables.
    pub fn execute_local_many(
        &self,
        sql: String,
        param_rows_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let param_rows = parse_json_param_rows(&param_rows_json)?;
        let res = self
            .block_on(self.client.execute_local_many(&sql, param_rows))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a SQL statement without synced-table write denial (explicit test/migration escape
    /// hatch), still notifying reactive queries and table observers.
    pub fn execute_unchecked(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let res = self
            .block_on(self.client.execute_unchecked(&sql, &params))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Executes a parameterized SQL statement once per row in `param_rows_json` without
    /// synced-table write denial (explicit test/migration escape hatch), still notifying reactive
    /// queries and table observers.
    pub fn execute_unchecked_many(
        &self,
        sql: String,
        param_rows_json: String,
    ) -> Result<MobileLocalWriteResult, MobileSyncError> {
        let param_rows = parse_json_param_rows(&param_rows_json)?;
        let res = self
            .block_on(self.client.execute_unchecked_many(&sql, param_rows))
            .map_err(client_err)?;
        Ok(to_mobile_write_result(res))
    }

    /// Begins an interactive `BEGIN IMMEDIATE` write transaction on the dedicated SQLite actor.
    pub fn begin_write_tx(&self) -> Result<Arc<MobileWriteTx>, MobileSyncError> {
        let handle = self
            .block_on(self.client.begin_write_tx())
            .map_err(client_err)?;
        Ok(Arc::new(MobileWriteTx {
            tx: StdMutex::new(Some(handle)),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Begins an interactive `BEGIN DEFERRED` read transaction providing a consistent snapshot
    /// across multiple queries (running on the WAL read pool for file-backed databases).
    pub fn begin_read_tx(&self) -> Result<Arc<MobileReadTx>, MobileSyncError> {
        let handle = self
            .block_on(self.client.begin_read_tx())
            .map_err(client_err)?;
        Ok(Arc::new(MobileReadTx {
            tx: StdMutex::new(Some(handle)),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Registers a table-level change listener invoked whenever any matching local SQLite table
    /// changes (from snapshots, live deltas, optimistic writes, rejections, evictions, or local writes).
    pub fn subscribe_tables(
        &self,
        tables: Option<Vec<String>>,
        observer: Box<dyn TableChangeObserver>,
    ) -> Result<Arc<MobileTableSubscription>, MobileSyncError> {
        {
            let guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed {
                return Err(MobileSyncError::Closed);
            }
        }

        let table_filter: Option<BTreeSet<String>> = tables.map(|t| t.into_iter().collect());
        let mut table_sub = self
            .block_on(self.client.subscribe_tables(table_filter))
            .map_err(client_err)?;
        let sub_id = table_sub.id();

        let observer: Arc<dyn TableChangeObserver> = Arc::from(observer);
        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            drop(table_sub);
            return Err(MobileSyncError::Closed);
        }

        let cancelled = Arc::new(AtomicBool::new(false));
        let task_cancelled = Arc::clone(&cancelled);
        let task = self.runtime.spawn(async move {
            while let Some(event) = table_sub.next().await {
                if task_cancelled.load(Ordering::Acquire) {
                    break;
                }
                let changed: Vec<String> = event.tables.into_iter().collect();
                if changed.is_empty() {
                    continue;
                }
                let obs = Arc::clone(&observer);
                let cb_cancelled = Arc::clone(&task_cancelled);
                if tokio::task::spawn_blocking(move || {
                    if !cb_cancelled.load(Ordering::Acquire) {
                        obs.on_tables_changed(changed);
                    }
                })
                .await
                .is_err()
                {
                    break;
                }
            }
        });

        guard.table_tasks.insert(
            sub_id,
            CancellableTaskEntry {
                cancelled,
                handle: task,
            },
        );

        Ok(Arc::new(MobileTableSubscription {
            id: sub_id,
            subscriptions: Arc::clone(&self.subscriptions),
            runtime: Arc::clone(&self.runtime),
        }))
    }

    /// Executes a typed parameterized SQL query against the local SQLite database and returns
    /// the resulting rows as a JSON array string (running on the WAL read pool for file-backed DBs).
    pub fn query_json(
        &self,
        sql: String,
        params_json: Option<String>,
    ) -> Result<String, MobileSyncError> {
        let sql_params = parse_params_json(params_json)?;
        let rows = self
            .block_on(self.client.query(sql, sql_params))
            .map_err(client_err)?;
        serde_json::to_string(&rows).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize query rows: {err}"),
        })
    }

    /// Executes a typed SQL query using JSON bind parameters on the WAL read pool (or SQLite actor
    /// for `:memory:` DBs) and returns the resulting rows as a JSON array string.
    pub fn query_sql_json(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let rows = self
            .block_on(self.client.query_rows(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&rows).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize query rows: {err}"),
        })
    }

    /// Executes a raw SQL query using JSON bind parameters on the WAL read pool (or SQLite actor
    /// for `:memory:` DBs) and returns JSON `{ "column_names": [...], "rows": [...] }`.
    pub fn query_raw_json(
        &self,
        sql: String,
        params_json: String,
    ) -> Result<String, MobileSyncError> {
        let params = parse_json_values(&params_json)?;
        let raw = self
            .block_on(self.client.query_raw(&sql, &params))
            .map_err(client_err)?;
        serde_json::to_string(&raw).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize raw query result: {err}"),
        })
    }

    /// Registers a reactive SQL query subscription and invokes `observer.on_rows(rows_json)`
    /// immediately and whenever any watched table changes with a different result set.
    pub fn subscribe_query(
        &self,
        sql: String,
        params_json: Option<String>,
        watched_tables: Option<Vec<String>>,
        observer: Box<dyn QueryObserver>,
    ) -> Result<u64, MobileSyncError> {
        let sql_params = parse_params_json(params_json)?;

        {
            let guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if guard.closed {
                return Err(MobileSyncError::Closed);
            }
        }

        let mut sub = self
            .block_on(self.client.subscribe_query(sql, sql_params, watched_tables))
            .map_err(client_err)?;
        let sub_id = sub.id().0;

        let observer: Arc<dyn QueryObserver> = Arc::from(observer);
        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            drop(sub);
            return Err(MobileSyncError::Closed);
        }

        let task = self.runtime.spawn(async move {
            while let Some(rows) = sub.recv().await {
                match serde_json::to_string(&rows) {
                    Ok(json) => {
                        let obs = Arc::clone(&observer);
                        if tokio::task::spawn_blocking(move || obs.on_rows(json))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        guard.tasks.insert(sub_id, task);
        Ok(sub_id)
    }

    /// Unsubscribes an active reactive query subscription by ID and stops its forwarder task.
    pub fn unsubscribe_query(&self, subscription_id: u64) -> bool {
        let maybe_handle = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.tasks.remove(&subscription_id)
        };

        if let Some(handle) = maybe_handle {
            handle.abort();
            let _ = self.block_on(handle);
            true
        } else {
            false
        }
    }

    /// Applies the ops to local SQLite at once and queues the mutation, with no payload.
    pub fn mutate_optimistic(
        &self,
        request_id: String,
        slice: String,
        ops_json: String,
    ) -> Result<(), MobileSyncError> {
        self.mutate(request_id, slice, ops_json, None)
    }

    /// Applies the ops to local SQLite at once and queues the mutation for sending.
    ///
    /// `payload_json` is whatever the app's sender needs to make the real write. It comes back
    /// from [`Self::next_mutation`].
    pub fn mutate(
        &self,
        request_id: String,
        slice: String,
        ops_json: String,
        payload_json: Option<String>,
    ) -> Result<(), MobileSyncError> {
        let row_ops: Vec<RowOp> = serde_json::from_str(&ops_json).map_err(|err| {
            MobileSyncError::InvalidInput {
                msg: format!("invalid ops_json: {err}"),
            }
        })?;
        let payload: Option<JsonValue> = payload_json
            .map(|raw| serde_json::from_str(&raw))
            .transpose()
            .map_err(|err| MobileSyncError::InvalidInput {
                msg: format!("invalid payload_json: {err}"),
            })?
            .filter(|value: &JsonValue| !value.is_null());
        self.block_on(self.client.mutate(
            RequestId::new(request_id),
            SliceId::new(slice),
            row_ops,
            payload,
        ))
        .map_err(client_err)
    }

    /// Every mutation that has not settled yet, oldest first, as a JSON array.
    pub fn pending_mutations(&self) -> Result<String, MobileSyncError> {
        let pending = self
            .block_on(self.client.pending_mutations())
            .map_err(client_err)?;
        serde_json::to_string(&pending).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize pending mutations: {err}"),
        })
    }

    /// Blocks until there is a mutation to send, and returns it as JSON: the oldest one whose
    /// slice is caught up. Returns `None` when [`Self::stop_sending`] is called while waiting.
    ///
    /// Call this in a loop on a background thread. Send the mutation to your server, then
    /// report the result with [`Self::complete_mutation`] to let the next one out.
    pub fn next_mutation(&self) -> Result<Option<String>, MobileSyncError> {
        let Some(next) = self
            .block_on(self.client.next_mutation())
            .map_err(client_err)?
        else {
            return Ok(None);
        };
        serde_json::to_string(&next)
            .map(Some)
            .map_err(|err| MobileSyncError::Client {
                msg: format!("failed to serialize mutation: {err}"),
            })
    }

    /// Reports what happened to a mutation from [`Self::next_mutation`].
    pub fn complete_mutation(
        &self,
        request_id: String,
        outcome: MobileMutationOutcome,
    ) -> Result<(), MobileSyncError> {
        let outcome = match outcome {
            MobileMutationOutcome::Accepted => MutationOutcome::Accepted,
            MobileMutationOutcome::Rejected => MutationOutcome::Rejected,
            MobileMutationOutcome::Retry => MutationOutcome::Retry,
        };
        self.block_on(
            self.client
                .complete_mutation(&RequestId::new(request_id), outcome),
        )
        .map_err(client_err)
    }

    /// Releases a blocked [`Self::next_mutation`] and returns an uncompleted mutation to the
    /// queue.
    pub fn stop_sending(&self) {
        self.client.stop_sending();
    }

    /// Permanently rolls back a rejected optimistic mutation and refreshes reactive queries.
    pub fn reject_mutation(&self, request_id: String) -> Result<(), MobileSyncError> {
        self.block_on(self.client.reject_mutation(&RequestId::new(request_id)))
            .map_err(client_err)
    }

    /// Dynamically updates desired slices on the live WebSocket session without reconnecting.
    pub fn set_slices(&self, slices: Vec<String>) -> Result<(), MobileSyncError> {
        let slice_ids: Vec<SliceId> = slices.into_iter().map(SliceId::new).collect();
        self.block_on(self.client.set_slices(slice_ids))
            .map_err(client_err)
    }

    /// Applies an updated declarative SQLite schema and returns a JSON-encoded diff report.
    pub fn apply_schema_json(&self, schema_json: String) -> Result<String, MobileSyncError> {
        let schema_def: SchemaDef =
            serde_json::from_str(&schema_json).map_err(|err| MobileSyncError::InvalidInput {
                msg: format!("invalid schema_json: {err}"),
            })?;
        let report = self
            .block_on(self.client.apply_schema(schema_def))
            .map_err(client_err)?;
        serde_json::to_string(&SchemaDiffReportJson::from(report)).map_err(|err| {
            MobileSyncError::Client {
                msg: format!("failed to serialize schema diff report: {err}"),
            }
        })
    }

    /// Returns a JSON snapshot of the current connection and sync status.
    pub fn status_json(&self) -> Result<String, MobileSyncError> {
        let status = self.client.status();
        serde_json::to_string(&status).map_err(|err| MobileSyncError::Client {
            msg: format!("failed to serialize sync status: {err}"),
        })
    }

    /// Returns the number of currently pending optimistic mutations in SQLite.
    pub fn pending_count(&self) -> Result<u64, MobileSyncError> {
        let count = self
            .block_on(self.client.pending_count())
            .map_err(client_err)?;
        Ok(count as u64)
    }

    /// Returns the active slices currently recorded in local SQLite.
    pub fn active_slices(&self) -> Result<Vec<String>, MobileSyncError> {
        let slices = self
            .block_on(self.client.active_slices())
            .map_err(client_err)?;
        Ok(slices.into_iter().map(|s| s.0).collect())
    }

    /// Returns the stored cursor for `slice`, if any.
    pub fn cursor(&self, slice: String) -> Result<Option<u64>, MobileSyncError> {
        self.block_on(self.client.cursor(&SliceId::new(slice)))
            .map_err(client_err)
    }

    /// Aborts all active query, table, and status subscriptions and gracefully shuts down the client.
    pub fn shutdown(&self) -> Result<(), MobileSyncError> {
        let (handles, table_entries, status_entries, channel_entries): (
            Vec<JoinHandle<()>>,
            Vec<CancellableTaskEntry>,
            Vec<CancellableTaskEntry>,
            Vec<CancellableTaskEntry>,
        ) = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            let query_handles = guard.tasks.drain().map(|(_, h)| h).collect();
            let table_entries = guard.table_tasks.drain().map(|(_, e)| e).collect();
            let status_entries = guard.status_tasks.drain().map(|(_, e)| e).collect();
            let channel_entries = guard.channel_tasks.drain().map(|(_, e)| e).collect();
            (query_handles, table_entries, status_entries, channel_entries)
        };

        for handle in &handles {
            handle.abort();
        }
        for entry in &table_entries {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
        for entry in &status_entries {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
        for entry in &channel_entries {
            entry.cancelled.store(true, Ordering::Release);
            entry.handle.abort();
        }
        self.block_on(async {
            for handle in handles {
                let _ = handle.await;
            }
            for entry in table_entries {
                let _ = entry.handle.await;
            }
            for entry in status_entries {
                let _ = entry.handle.await;
            }
            for entry in channel_entries {
                let _ = entry.handle.await;
            }
        });

        self.block_on(self.client.shutdown()).map_err(client_err)
    }
}

fn client_err(err: ClientError) -> MobileSyncError {
    match err {
        ClientError::Closed => MobileSyncError::Closed,
        other => MobileSyncError::Client {
            msg: other.to_string(),
        },
    }
}

fn to_mobile_write_result(res: LocalWriteResult) -> MobileLocalWriteResult {
    MobileLocalWriteResult {
        rows_affected: res.rows_affected as u64,
        touched_tables: res.touched_tables.into_iter().collect(),
    }
}

fn parse_json_values(params_json: &str) -> Result<Vec<serde_json::Value>, MobileSyncError> {
    let trimmed = params_json.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(trimmed).map_err(|err| MobileSyncError::InvalidInput {
        msg: format!("invalid params_json: {err}"),
    })
}

fn parse_json_param_rows(
    param_rows_json: &str,
) -> Result<Vec<Vec<serde_json::Value>>, MobileSyncError> {
    let trimmed = param_rows_json.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(trimmed).map_err(|err| MobileSyncError::InvalidInput {
        msg: format!("invalid param_rows_json: {err}"),
    })
}

fn parse_params_json(params_json: Option<String>) -> Result<Vec<SqlValue>, MobileSyncError> {
    let Some(raw) = params_json else {
        return Ok(Vec::new());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let values: Vec<serde_json::Value> = serde_json::from_str(trimmed).map_err(|err| {
        MobileSyncError::InvalidInput {
            msg: format!("invalid params_json: {err}"),
        }
    })?;

    let mut out = Vec::with_capacity(values.len());
    for (idx, val) in values.into_iter().enumerate() {
        let sql_val = match val {
            serde_json::Value::Null => SqlValue::Null,
            serde_json::Value::Bool(b) => SqlValue::Boolean(b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    SqlValue::Integer(i)
                } else if let Some(f) = n.as_f64() {
                    SqlValue::Real(f)
                } else {
                    return Err(MobileSyncError::InvalidInput {
                        msg: format!("unsupported numeric SQL parameter at index {idx}: {n}"),
                    });
                }
            }
            serde_json::Value::String(s) => SqlValue::Text(s),
            other => {
                return Err(MobileSyncError::InvalidInput {
                    msg: format!("unsupported SQL parameter type at index {idx}: {other}"),
                });
            }
        };
        out.push(sql_val);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn sample_schema_json() -> String {
        serde_json::json!({
            "tables": [{
                "name": "tasks",
                "columns": [
                    { "name": "workspace_id", "col_type": "Text", "nullable": false },
                    { "name": "title", "col_type": "Text", "nullable": false },
                    { "name": "done", "col_type": "Boolean", "nullable": false, "default_sql": "0" }
                ],
                "indexes": []
            }]
        })
        .to_string()
    }

    struct ChannelObserver {
        tx: StdMutex<mpsc::Sender<String>>,
        reentrant_client: StdMutex<Option<Arc<WarpSyncMobileClient>>>,
    }

    impl QueryObserver for ChannelObserver {
        fn on_rows(&self, rows_json: String) {
            if let Some(client) = self.reentrant_client.lock().unwrap().as_ref() {
                // Calling back into WarpSyncMobileClient synchronously from a callback
                // must never panic with "Cannot start a runtime from within a runtime".
                let _ = client.pending_count();
            }
            let _ = self.tx.lock().unwrap().send(rows_json);
        }
    }

    #[test]
    fn mobile_client_local_api_validation_and_reentrancy() {
        // Invalid schema_json returns MobileSyncError::InvalidInput.
        let bad = WarpSyncMobileClient::connect(MobileConnectOptions {
            ws_url: "ws://127.0.0.1:1/sync/ws".to_string(),
            client_id: "unit-bad".to_string(),
            db_path: None,
            token: "dummy".to_string(),
            slices: vec![],
            schema_json: "{not valid json".to_string(),
            initial_backoff_ms: None,
            max_backoff_ms: None,
            refresh_before_expiry_ms: None,
            ping_interval_ms: None,
            pong_timeout_ms: None,
            connect_timeout_ms: None,
            slice_tables: None,
            channel_cache_max_bytes: None,
            max_synced_channel_bytes: None,
        });
        assert!(matches!(bad, Err(MobileSyncError::InvalidInput { .. })));

        let client = WarpSyncMobileClient::connect(MobileConnectOptions {
            ws_url: "ws://127.0.0.1:1/sync/ws".to_string(),
            client_id: "unit-mobile-1".to_string(),
            db_path: None,
            token: "dummy".to_string(),
            slices: vec!["workspace:ws1".to_string()],
            schema_json: sample_schema_json(),
            initial_backoff_ms: Some(500),
            max_backoff_ms: Some(1000),
            refresh_before_expiry_ms: None,
            ping_interval_ms: None,
            pong_timeout_ms: None,
            connect_timeout_ms: Some(250),
            slice_tables: None,
            channel_cache_max_bytes: None,
            max_synced_channel_bytes: None,
        })
        .expect("connect should succeed locally");

        let (tx, rx) = mpsc::channel();
        let sub_id = client
            .subscribe_query(
                "SELECT id, title, done FROM tasks ORDER BY id".to_string(),
                None,
                None,
                Box::new(ChannelObserver {
                    tx: StdMutex::new(tx),
                    reentrant_client: StdMutex::new(Some(Arc::clone(&client))),
                }),
            )
            .expect("subscribe_query");

        let first = rx.recv_timeout(Duration::from_secs(2)).expect("initial rows");
        assert_eq!(first, "[]");

        // Parameterized query and status_json work.
        let queried = client
            .query_json(
                "SELECT id FROM tasks WHERE done = ?1".to_string(),
                Some("[false]".to_string()),
            )
            .expect("query_json");
        assert_eq!(queried, "[]");
        let status: serde_json::Value =
            serde_json::from_str(&client.status_json().unwrap()).unwrap();
        assert_eq!(status["pending_mutations"], 0);
        assert!(status["active_slices"].is_array());
        assert!(status["synced_slices"].is_array());

        // Invalid params_json and ops_json return MobileSyncError::InvalidInput.
        assert!(matches!(
            client.query_json("SELECT 1".to_string(), Some("not-json".to_string())),
            Err(MobileSyncError::InvalidInput { .. })
        ));
        assert!(matches!(
            client.mutate_optimistic(
                "req-bad".to_string(),
                "workspace:ws1".to_string(),
                "not-json".to_string()
            ),
            Err(MobileSyncError::InvalidInput { .. })
        ));

        // Optimistic mutation queues in SQLite and reject_mutation rolls it back.
        let ops = serde_json::json!([{
            "op": "upsert",
            "table": "tasks",
            "id": "t1",
            "row": { "workspace_id": "ws1", "title": "Hello mobile", "done": false }
        }])
        .to_string();
        client
            .mutate_optimistic("req-1".to_string(), "workspace:ws1".to_string(), ops)
            .expect("mutate_optimistic");
        assert_eq!(client.pending_count().unwrap(), 1);

        client
            .reject_mutation("req-1".to_string())
            .expect("reject_mutation");
        assert_eq!(client.pending_count().unwrap(), 0);

        // `mutate` queues the payload with the edit, and the queue is readable as JSON.
        let ops = serde_json::json!([{
            "op": "patch",
            "table": "tasks",
            "id": "t1",
            "fields": { "title": "Queued" }
        }])
        .to_string();
        assert!(matches!(
            client.mutate(
                "req-bad-payload".to_string(),
                "workspace:ws1".to_string(),
                ops.clone(),
                Some("not-json".to_string())
            ),
            Err(MobileSyncError::InvalidInput { .. })
        ));
        client
            .mutate(
                "req-2".to_string(),
                "workspace:ws1".to_string(),
                ops,
                Some(r#"{"kind":"rename"}"#.to_string()),
            )
            .expect("mutate");
        let pending: serde_json::Value =
            serde_json::from_str(&client.pending_mutations().unwrap()).unwrap();
        assert_eq!(pending.as_array().unwrap().len(), 1);
        assert_eq!(pending[0]["request_id"], "req-2");
        assert_eq!(pending[0]["payload"]["kind"], "rename");
        assert_eq!(pending[0]["acked"], false);

        // Offline, nothing is handed out: `next_mutation` blocks until `stop_sending`.
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| client.next_mutation());
            std::thread::sleep(Duration::from_millis(100));
            assert!(!waiter.is_finished());
            client.stop_sending();
            assert_eq!(waiter.join().unwrap().unwrap(), None);
        });

        client
            .complete_mutation("req-2".to_string(), MobileMutationOutcome::Rejected)
            .expect("complete_mutation");
        assert_eq!(client.pending_count().unwrap(), 0);

        // Idempotent schema apply and slice helpers.
        let diff: serde_json::Value =
            serde_json::from_str(&client.apply_schema_json(sample_schema_json()).unwrap()).unwrap();
        assert_eq!(diff["resync_triggered"], false);
        assert_eq!(client.active_slices().unwrap(), Vec::<String>::new());
        assert_eq!(client.cursor("workspace:ws1".to_string()).unwrap(), None);
        client
            .set_slices(vec!["workspace:ws1".to_string()])
            .expect("set_slices");
        client.update_token("tok2".to_string(), vec!["workspace:ws1".to_string()]);

        assert!(client.unsubscribe_query(sub_id));
        assert!(!client.unsubscribe_query(sub_id));
        client.shutdown().expect("shutdown");
        assert!(matches!(
            client.pending_count(),
            Err(MobileSyncError::Closed)
        ));
    }

    struct ChannelTableObserver {
        tx: StdMutex<mpsc::Sender<Vec<String>>>,
        reentrant_client: StdMutex<Option<Arc<WarpSyncMobileClient>>>,
    }

    impl TableChangeObserver for ChannelTableObserver {
        fn on_tables_changed(&self, tables: Vec<String>) {
            if let Some(client) = self.reentrant_client.lock().unwrap().as_ref() {
                let _ = client.pending_count();
            }
            let _ = self.tx.lock().unwrap().send(tables);
        }
    }

    #[test]
    fn mobile_client_phase6_features() {
        let aliased_schema = serde_json::json!({
            "tables": [{
                "name": "local_tasks",
                "columns": [
                    { "name": "workspace_id", "col_type": "Text", "nullable": false },
                    { "name": "label", "source_name": "title", "col_type": "Text", "nullable": false },
                    { "name": "done", "col_type": "Boolean", "nullable": false, "default_sql": "0" }
                ],
                "indexes": []
            }]
        })
        .to_string();

        let mut slice_tables = HashMap::new();
        slice_tables.insert("workspace".to_string(), vec!["local_tasks".to_string()]);

        let client = WarpSyncMobileClient::connect(MobileConnectOptions {
            ws_url: "ws://127.0.0.1:1/sync/ws".to_string(),
            client_id: "unit-mobile-phase6".to_string(),
            db_path: None,
            token: "dummy".to_string(),
            slices: vec!["workspace:ws1".to_string()],
            schema_json: aliased_schema.clone(),
            initial_backoff_ms: Some(500),
            max_backoff_ms: Some(1000),
            refresh_before_expiry_ms: None,
            ping_interval_ms: None,
            pong_timeout_ms: None,
            connect_timeout_ms: Some(250),
            slice_tables: Some(slice_tables),
            channel_cache_max_bytes: None,
            max_synced_channel_bytes: Some(512 * 1024),
        })
        .expect("connect with source_name and slice_tables");

        // Re-applying same aliased schema is idempotent.
        let diff: serde_json::Value =
            serde_json::from_str(&client.apply_schema_json(aliased_schema).unwrap()).unwrap();
        assert_eq!(diff["resync_triggered"], false);

        // Subscribe to table changes (all tables and filtered to local_notes).
        let (all_tx, all_rx) = mpsc::channel();
        let all_sub = client
            .subscribe_tables(
                None,
                Box::new(ChannelTableObserver {
                    tx: StdMutex::new(all_tx),
                    reentrant_client: StdMutex::new(Some(Arc::clone(&client))),
                }),
            )
            .expect("subscribe_tables(None)");

        let (notes_tx, notes_rx) = mpsc::channel();
        let notes_sub = client
            .subscribe_tables(
                Some(vec!["local_notes".to_string()]),
                Box::new(ChannelTableObserver {
                    tx: StdMutex::new(notes_tx),
                    reentrant_client: StdMutex::new(None),
                }),
            )
            .expect("subscribe_tables(local_notes)");

        // Co-located local SQLite + FTS5 table creation via execute_local_batch.
        let batch_res = client
            .execute_local_batch(
                "CREATE TABLE local_notes (id TEXT PRIMARY KEY, body TEXT NOT NULL);
                 CREATE VIRTUAL TABLE local_notes_fts USING fts5(id, body);"
                    .to_string(),
            )
            .expect("execute_local_batch");
        assert!(batch_res.touched_tables.iter().any(|t| t == "local_notes"));

        // Parameterized local insert + FTS5 insert via execute_local.
        let insert_res = client
            .execute_local(
                "INSERT INTO local_notes (id, body) VALUES (?1, ?2)".to_string(),
                r#"["n1", "Offline mobile search note"]"#.to_string(),
            )
            .expect("execute_local insert");
        assert_eq!(insert_res.rows_affected, 1);
        assert_eq!(insert_res.touched_tables, vec!["local_notes".to_string()]);

        // Empty params_json also succeeds.
        let fts_res = client
            .execute_local(
                "INSERT INTO local_notes_fts (id, body) VALUES ('n1', 'Offline mobile search note')"
                    .to_string(),
                String::new(),
            )
            .expect("execute_local fts5");
        assert_eq!(fts_res.rows_affected, 1);

        // Query the FTS5 virtual table directly.
        let fts_rows: serde_json::Value = serde_json::from_str(
            &client
                .query_json(
                    "SELECT id FROM local_notes_fts WHERE local_notes_fts MATCH ?1".to_string(),
                    Some(r#"["search"]"#.to_string()),
                )
                .expect("query fts5"),
        )
        .unwrap();
        assert_eq!(fts_rows.as_array().unwrap().len(), 1);
        assert_eq!(fts_rows[0]["id"], "n1");

        // Verify TableChangeObserver received notifications for local_notes.
        let mut saw_local_notes = false;
        for _ in 0..4 {
            if let Ok(tables) = notes_rx.recv_timeout(Duration::from_secs(2)) {
                if tables.iter().any(|t| t == "local_notes") {
                    saw_local_notes = true;
                    break;
                }
            }
        }
        assert!(saw_local_notes, "expected filtered observer to receive local_notes");

        // Invalid params_json returns InvalidInput.
        assert!(matches!(
            client.execute_local(
                "INSERT INTO local_notes (id, body) VALUES (?1, ?2)".to_string(),
                "{not-an-array".to_string(),
            ),
            Err(MobileSyncError::InvalidInput { .. })
        ));

        // Direct writes to synced tables or _sync_* tables must be rejected.
        assert!(matches!(
            client.execute_local(
                "INSERT INTO local_tasks (id, workspace_id, label, done) VALUES (?1, ?2, ?3, ?4)"
                    .to_string(),
                r#"["bad1", "ws1", "illegal", 0]"#.to_string(),
            ),
            Err(MobileSyncError::Client { .. })
        ));
        assert!(matches!(
            client.execute_local_batch(
                "DELETE FROM _sync_cursors;".to_string(),
            ),
            Err(MobileSyncError::Client { .. })
        ));

        // Write to a second local table and verify the unfiltered observer receives it
        // while the filtered observer (local_notes only) does not.
        while all_rx.try_recv().is_ok() {}
        while notes_rx.try_recv().is_ok() {}
        client
            .execute_local_batch(
                "CREATE TABLE local_cache (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 INSERT INTO local_cache (k, v) VALUES ('theme', 'dark');"
                    .to_string(),
            )
            .expect("execute_local_batch local_cache");

        let mut saw_local_cache = false;
        for _ in 0..4 {
            if let Ok(tables) = all_rx.recv_timeout(Duration::from_secs(2)) {
                if tables.iter().any(|t| t == "local_cache") {
                    saw_local_cache = true;
                    break;
                }
            }
        }
        assert!(saw_local_cache, "expected unfiltered observer to receive local_cache");
        assert!(
            notes_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "filtered observer must not receive unrelated local_cache writes"
        );

        // Changing a column's `source_name` triggers a schema rebuild for that table.
        let changed_source_schema = serde_json::json!({
            "tables": [{
                "name": "local_tasks",
                "columns": [
                    { "name": "workspace_id", "col_type": "Text", "nullable": false },
                    { "name": "label", "source_name": "name", "col_type": "Text", "nullable": false },
                    { "name": "done", "col_type": "Boolean", "nullable": false, "default_sql": "0" }
                ],
                "indexes": []
            }]
        })
        .to_string();
        let rebuild_diff: serde_json::Value = serde_json::from_str(
            &client
                .apply_schema_json(changed_source_schema)
                .expect("apply_schema_json with updated source_name"),
        )
        .unwrap();
        assert_eq!(rebuild_diff["resync_triggered"], true);
        assert_eq!(
            rebuild_diff["rebuilt_tables"],
            serde_json::json!(["local_tasks"])
        );

        // Unsubscribe is idempotent and stops further notifications.
        notes_sub.unsubscribe();
        notes_sub.unsubscribe();
        while notes_rx.try_recv().is_ok() {}
        client
            .execute_local(
                "INSERT INTO local_notes (id, body) VALUES (?1, ?2)".to_string(),
                r#"["n2", "After unsubscribe"]"#.to_string(),
            )
            .expect("insert after unsubscribe");
        assert!(notes_rx.recv_timeout(Duration::from_millis(150)).is_err());

        // Ref-counted subscribe_slice: warm unsubscribe preserves local state/pending mutations;
        // evict_slice and unsubscribe_and_evict wipe only that slice immediately.
        assert_eq!(client.pending_count().unwrap(), 0);
        client
            .mutate_optimistic(
                "req-ws1-keep".to_string(),
                "workspace:ws1".to_string(),
                serde_json::json!([{
                    "op": "upsert",
                    "table": "tasks",
                    "id": "t-ws1-keep",
                    "row": { "workspace_id": "ws1", "name": "Keep ws1", "done": false }
                }])
                .to_string(),
            )
            .expect("mutate_optimistic ws1");
        assert_eq!(client.pending_count().unwrap(), 1);

        let ws2_handle = client
            .subscribe_slice(
                "workspace:ws2".to_string(),
                MobileSliceOptions {
                    priority: 2,
                    ttl_ms: None,
                },
            )
            .expect("subscribe_slice ws2");
        assert_eq!(ws2_handle.slice(), "workspace:ws2");

        client
            .mutate_optimistic(
                "req-ws2-warm".to_string(),
                "workspace:ws2".to_string(),
                serde_json::json!([{
                    "op": "upsert",
                    "table": "tasks",
                    "id": "t-ws2-warm",
                    "row": { "workspace_id": "ws2", "name": "Warm ws2", "done": false }
                }])
                .to_string(),
            )
            .expect("mutate_optimistic ws2");
        assert_eq!(client.pending_count().unwrap(), 2);

        // Warm unsubscribe (idempotent) keeps local state and pending mutations for workspace:ws2 intact.
        ws2_handle.unsubscribe();
        ws2_handle.unsubscribe();
        assert_eq!(client.pending_count().unwrap(), 2);

        // Explicit evict_slice wipes workspace:ws2 state/pending mutations while leaving workspace:ws1 untouched.
        client
            .evict_slice("workspace:ws2".to_string())
            .expect("evict_slice ws2");
        assert_eq!(client.pending_count().unwrap(), 1);

        // unsubscribe_and_evict immediately wipes local slice state even when ttl_ms is configured.
        let ws3_handle = client
            .subscribe_slice(
                "workspace:ws3".to_string(),
                MobileSliceOptions {
                    priority: 3,
                    ttl_ms: Some(60_000),
                },
            )
            .expect("subscribe_slice ws3");
        assert_eq!(ws3_handle.slice(), "workspace:ws3");
        client
            .mutate_optimistic(
                "req-ws3-evict".to_string(),
                "workspace:ws3".to_string(),
                serde_json::json!([{
                    "op": "upsert",
                    "table": "tasks",
                    "id": "t-ws3-evict",
                    "row": { "workspace_id": "ws3", "name": "Evict ws3", "done": false }
                }])
                .to_string(),
            )
            .expect("mutate_optimistic ws3");
        assert_eq!(client.pending_count().unwrap(), 2);

        ws3_handle.unsubscribe_and_evict();
        ws3_handle.unsubscribe_and_evict();
        assert_eq!(client.pending_count().unwrap(), 1);

        // Rolling back workspace:ws1 confirms it was untouched by ws2/ws3 evictions.
        client
            .reject_mutation("req-ws1-keep".to_string())
            .expect("reject_mutation ws1");
        assert_eq!(client.pending_count().unwrap(), 0);

        // wait_for_slice & wait_for_priority time out cleanly while disconnected.
        assert!(matches!(
            client.wait_for_slice("workspace:ws1".to_string(), 30),
            Err(MobileSyncError::Client { .. })
        ));
        assert!(matches!(
            client.wait_for_priority(1, 30),
            Err(MobileSyncError::Client { .. })
        ));

        // Dropping an active MobileTableSubscription cleans up without panicking.
        drop(all_sub);

        client.shutdown().expect("shutdown");
        assert!(matches!(
            client.wait_for_slice("workspace:ws1".to_string(), 30),
            Err(MobileSyncError::Closed)
        ));
        assert!(matches!(
            client.evict_slice("workspace:ws1".to_string()),
            Err(MobileSyncError::Closed)
        ));
        assert!(matches!(
            client.subscribe_slice(
                "workspace:ws3".to_string(),
                MobileSliceOptions {
                    priority: 0,
                    ttl_ms: None,
                },
            ),
            Err(MobileSyncError::Closed)
        ));
    }

    struct ChannelStatusObserver {
        tx: StdMutex<mpsc::Sender<String>>,
        reentrant_client: StdMutex<Option<Arc<WarpSyncMobileClient>>>,
    }

    impl StatusObserver for ChannelStatusObserver {
        fn on_status_changed(&self, status_json: String) {
            if let Some(client) = self.reentrant_client.lock().unwrap().as_ref() {
                let _ = client.status_json();
                let _ = client.pending_count();
            }
            let _ = self.tx.lock().unwrap().send(status_json);
        }
    }

    #[test]
    fn mobile_client_stage2b_offline_first_sql_and_transactions() {
        // Invalid schema_json on open_local returns InvalidInput.
        assert!(matches!(
            WarpSyncMobileClient::open_local(MobileLocalOptions {
                db_path: None,
                schema_json: "{invalid".to_string(),
                slice_tables: None,
                read_pool_size: None,
                channel_cache_max_bytes: None,
            }),
            Err(MobileSyncError::InvalidInput { .. })
        ));

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp_dir = std::env::temp_dir().join(format!("warpsync-uniffi-stage2b-{unique}"));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let db_path = tmp_dir.join("stage2b.sqlite");

        let client = WarpSyncMobileClient::open_local(MobileLocalOptions {
            db_path: Some(db_path.to_string_lossy().into_owned()),
            schema_json: sample_schema_json(),
            slice_tables: Some(HashMap::from([(
                "workspace".to_string(),
                vec!["tasks".to_string()],
            )])),
            read_pool_size: Some(2),
            channel_cache_max_bytes: None,
        })
        .expect("open_local file-backed DB");

        // Status starts Disconnected.
        let initial_status: serde_json::Value =
            serde_json::from_str(&client.status_json().unwrap()).unwrap();
        assert_eq!(initial_status["state"], "Disconnected");
        assert_eq!(initial_status["connected"], false);

        // Subscribe to status changes and verify initial emission + reentrancy.
        let (status_tx, status_rx) = mpsc::channel();
        let status_sub = client
            .subscribe_status(Box::new(ChannelStatusObserver {
                tx: StdMutex::new(status_tx),
                reentrant_client: StdMutex::new(Some(Arc::clone(&client))),
            }))
            .expect("subscribe_status");

        let first_status: serde_json::Value =
            serde_json::from_str(&status_rx.recv_timeout(Duration::from_secs(2)).unwrap()).unwrap();
        assert_eq!(first_status["state"], "Disconnected");

        // Create local table and insert batch via execute_local_many.
        client
            .execute_local_batch(
                "CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER NOT NULL);".to_string(),
            )
            .expect("create local kv table");

        let many_res = client
            .execute_local_many(
                "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                r#"[["a", 1], ["b", 2], ["c", 3]]"#.to_string(),
            )
            .expect("execute_local_many");
        assert_eq!(many_res.rows_affected, 3);
        assert_eq!(many_res.touched_tables, vec!["kv".to_string()]);

        // Empty param_rows_json is a clean no-op; invalid JSON returns InvalidInput.
        let empty_many = client
            .execute_local_many(
                "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                String::new(),
            )
            .expect("empty execute_local_many");
        assert_eq!(empty_many.rows_affected, 0);
        assert!(matches!(
            client.execute_local_many("INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(), "{bad".to_string()),
            Err(MobileSyncError::InvalidInput { .. })
        ));

        // query_sql_json and query_raw_json execute on the WAL ReadPool.
        let sql_rows: serde_json::Value = serde_json::from_str(
            &client
                .query_sql_json(
                    "SELECT k, v FROM kv WHERE v >= ?1 ORDER BY k ASC".to_string(),
                    "[2]".to_string(),
                )
                .expect("query_sql_json"),
        )
        .unwrap();
        assert_eq!(
            sql_rows,
            serde_json::json!([{"k": "b", "v": 2}, {"k": "c", "v": 3}])
        );

        let raw: serde_json::Value = serde_json::from_str(
            &client
                .query_raw_json(
                    "SELECT k, v FROM kv ORDER BY k ASC".to_string(),
                    "[]".to_string(),
                )
                .expect("query_raw_json"),
        )
        .unwrap();
        assert_eq!(raw["column_names"], serde_json::json!(["k", "v"]));
        assert_eq!(raw["rows"], serde_json::json!([["a", 1], ["b", 2], ["c", 3]]));

        // execute_unchecked and execute_unchecked_many can write to synced tables.
        let unchk = client
            .execute_unchecked(
                "INSERT INTO tasks (id, workspace_id, title, done) VALUES (?1, ?2, ?3, ?4)"
                    .to_string(),
                r#"["u1", "ws1", "Unchecked 1", 0]"#.to_string(),
            )
            .expect("execute_unchecked");
        assert_eq!(unchk.rows_affected, 1);

        let unchk_many = client
            .execute_unchecked_many(
                "INSERT INTO tasks (id, workspace_id, title, done) VALUES (?1, ?2, ?3, ?4)"
                    .to_string(),
                r#"[["u2", "ws1", "Unchecked 2", 1], ["u3", "ws1", "Unchecked 3", 0]]"#.to_string(),
            )
            .expect("execute_unchecked_many");
        assert_eq!(unchk_many.rows_affected, 2);

        let raw_tasks: serde_json::Value = serde_json::from_str(
            &client
                .query_raw_json(
                    "SELECT id, done FROM tasks ORDER BY id ASC".to_string(),
                    String::new(),
                )
                .expect("query_raw_json tasks"),
        )
        .unwrap();
        assert_eq!(raw_tasks["column_names"], serde_json::json!(["id", "done"]));
        assert_eq!(
            raw_tasks["rows"],
            serde_json::json!([["u1", 0], ["u2", 1], ["u3", 0]])
        );

        // Interactive WriteTx: commit atomically applies local/batch/many/unchecked writes.
        let (tbl_tx, tbl_rx) = mpsc::channel();
        let tbl_sub = client
            .subscribe_tables(
                Some(vec!["kv".to_string()]),
                Box::new(ChannelTableObserver {
                    tx: StdMutex::new(tbl_tx),
                    reentrant_client: StdMutex::new(None),
                }),
            )
            .expect("subscribe_tables kv");

        let wtx = client.begin_write_tx().expect("begin_write_tx commit");
        wtx.execute_local(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
            r#"["d", 4]"#.to_string(),
        )
        .expect("wtx execute_local");
        wtx.execute_local_batch("INSERT INTO kv (k, v) VALUES ('e', 5);".to_string())
            .expect("wtx execute_local_batch");
        wtx.execute_local_many(
            "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
            r#"[["f", 6], ["g", 7]]"#.to_string(),
        )
        .expect("wtx execute_local_many");
        wtx.execute_unchecked(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES (?1, ?2, ?3, ?4)".to_string(),
            r#"["u4", "ws1", "Unchecked in tx", 0]"#.to_string(),
        )
        .expect("wtx execute_unchecked");
        wtx.execute_unchecked_many(
            "INSERT INTO tasks (id, workspace_id, title, done) VALUES (?1, ?2, ?3, ?4)".to_string(),
            r#"[["u5", "ws1", "Unchecked many in tx", 1]]"#.to_string(),
        )
        .expect("wtx execute_unchecked_many");

        let inside_rows: serde_json::Value = serde_json::from_str(
            &wtx.query_json(
                "SELECT COUNT(*) AS cnt FROM kv".to_string(),
                "[]".to_string(),
            )
            .expect("wtx query_json"),
        )
        .unwrap();
        assert_eq!(inside_rows[0]["cnt"], 7);

        let inside_raw: serde_json::Value = serde_json::from_str(
            &wtx.query_raw_json(
                "SELECT k, v FROM kv WHERE k = ?1".to_string(),
                r#"["g"]"#.to_string(),
            )
            .expect("wtx query_raw_json"),
        )
        .unwrap();
        assert_eq!(inside_raw["rows"], serde_json::json!([["g", 7]]));

        wtx.commit().expect("wtx commit");

        // Double commit and post-commit query return Closed.
        assert!(matches!(wtx.commit(), Err(MobileSyncError::Closed)));
        assert!(matches!(
            wtx.query_json("SELECT 1".to_string(), String::new()),
            Err(MobileSyncError::Closed)
        ));

        let changed = tbl_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("kv notification after commit");
        assert!(changed.iter().any(|t| t == "kv"));

        // Interactive WriteTx: explicit rollback leaves DB untouched and emits no notification.
        while tbl_rx.try_recv().is_ok() {}
        let wtx_rb = client.begin_write_tx().expect("begin_write_tx rollback");
        wtx_rb
            .execute_local(
                "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                r#"["rolled_back", 99]"#.to_string(),
            )
            .expect("wtx_rb insert");
        wtx_rb.rollback().expect("wtx_rb rollback");
        assert!(matches!(wtx_rb.rollback(), Err(MobileSyncError::Closed)));
        assert!(tbl_rx.recv_timeout(Duration::from_millis(120)).is_err());

        // Interactive WriteTx: dropping without commit guarantees rollback.
        {
            let wtx_drop = client.begin_write_tx().expect("begin_write_tx drop");
            wtx_drop
                .execute_local(
                    "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                    r#"["dropped_tx", 100]"#.to_string(),
                )
                .expect("wtx_drop insert");
        }
        let after_drop: serde_json::Value = serde_json::from_str(
            &client
                .query_raw_json(
                    "SELECT COUNT(*) FROM kv".to_string(),
                    String::new(),
                )
                .expect("count after dropped write tx"),
        )
        .unwrap();
        assert_eq!(after_drop["rows"], serde_json::json!([[7]]));

        // Interactive ReadTx: snapshot isolation against concurrent commit + Drop returns conn to pool.
        let rtx = client.begin_read_tx().expect("begin_read_tx");
        let snap_before: serde_json::Value = serde_json::from_str(
            &rtx.query_json(
                "SELECT COUNT(*) AS cnt FROM kv".to_string(),
                "[]".to_string(),
            )
            .expect("rtx query_json"),
        )
        .unwrap();
        assert_eq!(snap_before[0]["cnt"], 7);

        // Commit a new row while rtx is open; rtx must still see 7 rows.
        client
            .execute_local(
                "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                r#"["h", 8]"#.to_string(),
            )
            .expect("insert while read tx open");
        let snap_during: serde_json::Value = serde_json::from_str(
            &rtx.query_raw_json(
                "SELECT COUNT(*) FROM kv".to_string(),
                String::new(),
            )
            .expect("rtx query_raw_json"),
        )
        .unwrap();
        assert_eq!(snap_during["rows"], serde_json::json!([[7]]));

        // Idempotent finish + post-finish Closed error.
        rtx.finish();
        rtx.finish();
        assert!(matches!(
            rtx.query_json("SELECT 1".to_string(), String::new()),
            Err(MobileSyncError::Closed)
        ));

        // Dropping more ReadTxs than read_pool_size (2) must return connections to pool cleanly.
        for _ in 0..5 {
            let scoped = client.begin_read_tx().expect("begin_read_tx pooled drop");
            let res: serde_json::Value = serde_json::from_str(
                &scoped
                    .query_raw_json("SELECT COUNT(*) FROM kv".to_string(), String::new())
                    .expect("scoped read tx query"),
            )
            .unwrap();
            assert_eq!(res["rows"], serde_json::json!([[8]]));
        }

        // connect_sync -> status transition -> disconnect_sync -> status returns to Disconnected
        // while local SQLite remains fully operational.
        while status_rx.try_recv().is_ok() {}
        client
            .connect_sync(MobileSyncSessionOptions {
                ws_url: "ws://127.0.0.1:1/sync/ws".to_string(),
                client_id: "unit-stage2b-offline".to_string(),
                token: "dummy-tok".to_string(),
                slices: vec!["workspace:ws1".to_string()],
                initial_backoff_ms: Some(500),
                max_backoff_ms: Some(1000),
                refresh_before_expiry_ms: None,
                ping_interval_ms: None,
                pong_timeout_ms: None,
                connect_timeout_ms: Some(250),
                max_synced_channel_bytes: Some(1024 * 1024),
            })
            .expect("connect_sync");

        let mut saw_connecting_or_reconnecting = false;
        for _ in 0..8 {
            if let Ok(raw_status) = status_rx.recv_timeout(Duration::from_secs(2)) {
                let st: serde_json::Value = serde_json::from_str(&raw_status).unwrap();
                if matches!(
                    st["state"].as_str(),
                    Some("Connecting" | "Reconnecting" | "Error")
                ) {
                    saw_connecting_or_reconnecting = true;
                    break;
                }
            }
        }
        assert!(
            saw_connecting_or_reconnecting,
            "expected StatusObserver to observe connect_sync transition"
        );

        client.update_token("dummy-tok-2".to_string(), vec!["workspace:ws1".to_string()]);
        client.disconnect_sync().expect("disconnect_sync");

        let mut saw_disconnected = false;
        for _ in 0..8 {
            if let Ok(raw_status) = status_rx.recv_timeout(Duration::from_secs(2)) {
                let st: serde_json::Value = serde_json::from_str(&raw_status).unwrap();
                if st["state"] == "Disconnected" {
                    saw_disconnected = true;
                    break;
                }
            }
        }
        assert!(
            saw_disconnected,
            "expected StatusObserver to observe Disconnected after disconnect_sync"
        );

        // Local queries & writes continue working after disconnect_sync.
        client
            .execute_local(
                "INSERT INTO kv (k, v) VALUES (?1, ?2)".to_string(),
                r#"["after_disconnect", 9]"#.to_string(),
            )
            .expect("local write after disconnect_sync");
        let count_after_disc: serde_json::Value = serde_json::from_str(
            &client
                .query_raw_json("SELECT COUNT(*) FROM kv".to_string(), String::new())
                .expect("query after disconnect_sync"),
        )
        .unwrap();
        assert_eq!(count_after_disc["rows"], serde_json::json!([[9]]));

        // Idempotent status unsubscribe stops further status events.
        status_sub.unsubscribe();
        status_sub.unsubscribe();
        drop(tbl_sub);

        client.shutdown().expect("shutdown");
        assert!(matches!(
            client.disconnect_sync(),
            Err(MobileSyncError::Closed)
        ));
        assert!(matches!(
            client.begin_write_tx(),
            Err(MobileSyncError::Closed)
        ));
        assert!(matches!(
            client.begin_read_tx(),
            Err(MobileSyncError::Closed)
        ));
        assert!(matches!(
            client.subscribe_status(Box::new(ChannelStatusObserver {
                tx: StdMutex::new(mpsc::channel().0),
                reentrant_client: StdMutex::new(None),
            })),
            Err(MobileSyncError::Closed)
        ));

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn mobile_client_channel_cache_crud_lru_and_zero_budget() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp_dir = std::env::temp_dir().join(format!("warpsync-uniffi-chcache-{unique}"));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let db_path = tmp_dir.join("channel_cache.sqlite");
        let db_path_str = db_path.to_string_lossy().into_owned();

        {
            let client = WarpSyncMobileClient::open_local(MobileLocalOptions {
                db_path: Some(db_path_str.clone()),
                schema_json: sample_schema_json(),
                slice_tables: None,
                read_pool_size: Some(2),
                channel_cache_max_bytes: Some(200),
            })
            .expect("open_local with channel_cache_max_bytes");

            assert_eq!(client.read_channel_cache("doc:a".to_string()).unwrap(), None);

            let state_a = vec![1u8; 80];
            let state_b = vec![2u8; 80];
            let state_c = vec![3u8; 80];

            client
                .write_channel_cache("doc:a".to_string(), "gen-1".to_string(), state_a.clone())
                .unwrap();
            client
                .write_channel_cache("doc:b".to_string(), "gen-1".to_string(), state_b)
                .unwrap();

            // Touch doc:a via read so doc:b is evicted when doc:c arrives.
            assert_eq!(
                client.read_channel_cache("doc:a".to_string()).unwrap(),
                Some(MobileChannelCacheEntry {
                    generation: "gen-1".to_string(),
                    state: state_a.clone(),
                })
            );

            client
                .write_channel_cache("doc:c".to_string(), "gen-2".to_string(), state_c.clone())
                .unwrap();
            assert_eq!(client.read_channel_cache("doc:b".to_string()).unwrap(), None);
            assert!(client
                .read_channel_cache("doc:a".to_string())
                .unwrap()
                .is_some());
            assert_eq!(
                client.read_channel_cache("doc:c".to_string()).unwrap(),
                Some(MobileChannelCacheEntry {
                    generation: "gen-2".to_string(),
                    state: state_c.clone(),
                })
            );

            // Remove single entry.
            client.remove_channel_cache("doc:a".to_string()).unwrap();
            assert_eq!(client.read_channel_cache("doc:a".to_string()).unwrap(), None);
            assert!(client
                .read_channel_cache("doc:c".to_string())
                .unwrap()
                .is_some());

            client.shutdown().unwrap();
        }

        // Reopen and verify persistence, then clear.
        {
            let client = WarpSyncMobileClient::open_local(MobileLocalOptions {
                db_path: Some(db_path_str.clone()),
                schema_json: sample_schema_json(),
                slice_tables: None,
                read_pool_size: Some(2),
                channel_cache_max_bytes: None,
            })
            .unwrap();

            assert_eq!(
                client.read_channel_cache("doc:c".to_string()).unwrap(),
                Some(MobileChannelCacheEntry {
                    generation: "gen-2".to_string(),
                    state: vec![3u8; 80],
                })
            );
            client.clear_channel_cache().unwrap();
            assert_eq!(client.read_channel_cache("doc:c".to_string()).unwrap(), None);
            client.shutdown().unwrap();
        }

        // Zero budget disables writes.
        {
            let client = WarpSyncMobileClient::open_local(MobileLocalOptions {
                db_path: Some(db_path_str),
                schema_json: sample_schema_json(),
                slice_tables: None,
                read_pool_size: Some(2),
                channel_cache_max_bytes: Some(0),
            })
            .unwrap();
            client
                .write_channel_cache("doc:disabled".to_string(), "g1".to_string(), b"abc".to_vec())
                .unwrap();
            assert_eq!(
                client
                    .read_channel_cache("doc:disabled".to_string())
                    .unwrap(),
                None
            );
            client.shutdown().unwrap();
        }

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}

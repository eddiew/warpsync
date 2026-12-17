//! UniFFI mobile bindings (Swift/iOS & Kotlin/Android) for WarpSync.

use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use warpsync_client::{
    ClientError, SliceHandle, SliceOptions, StaticTokenProvider, WarpSyncClient,
    WarpSyncClientConfig,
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

struct TableTaskEntry {
    cancelled: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct SubscriptionRegistry {
    closed: bool,
    tasks: HashMap<u64, JoinHandle<()>>,
    table_tasks: HashMap<u64, TableTaskEntry>,
}

fn block_on_runtime<F: Future>(runtime: &Runtime, fut: F) -> F::Output {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(|| runtime.block_on(fut))
    } else {
        runtime.block_on(fut)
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

/// UniFFI-exported WarpSync client owning its own multi-threaded Tokio runtime so
/// Swift and Kotlin applications never need to manage async runtimes.
#[derive(uniffi::Object)]
pub struct WarpSyncMobileClient {
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
    client: WarpSyncClient,
    token_provider: Arc<StaticTokenProvider>,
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
            token_provider,
            runtime,
        }))
    }

    /// Replaces the authentication token and default slices used on subsequent reconnects/refreshes.
    pub fn update_token(&self, token: String, slices: Vec<String>) {
        let slice_ids: Vec<SliceId> = slices.into_iter().map(SliceId::new).collect();
        self.token_provider.update(token, slice_ids);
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
        Ok(MobileLocalWriteResult {
            rows_affected: res.rows_affected as u64,
            touched_tables: res.touched_tables.into_iter().collect(),
        })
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
        Ok(MobileLocalWriteResult {
            rows_affected: res.rows_affected as u64,
            touched_tables: res.touched_tables.into_iter().collect(),
        })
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
            TableTaskEntry {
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
    /// the resulting rows as a JSON array string.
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

    /// Enqueues an optimistic mutation locally in SQLite and immediately notifies reactive queries.
    pub fn mutate_optimistic(
        &self,
        request_id: String,
        slice: String,
        ops_json: String,
    ) -> Result<(), MobileSyncError> {
        let row_ops: Vec<RowOp> = serde_json::from_str(&ops_json).map_err(|err| {
            MobileSyncError::InvalidInput {
                msg: format!("invalid ops_json: {err}"),
            }
        })?;
        self.block_on(self.client.mutate_optimistic(
            RequestId::new(request_id),
            SliceId::new(slice),
            row_ops,
        ))
        .map_err(client_err)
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

    /// Aborts all active query and table subscriptions and gracefully shuts down the client.
    pub fn shutdown(&self) -> Result<(), MobileSyncError> {
        let (handles, table_entries): (Vec<JoinHandle<()>>, Vec<TableTaskEntry>) = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            let query_handles = guard.tasks.drain().map(|(_, h)| h).collect();
            let table_entries = guard.table_tasks.drain().map(|(_, e)| e).collect();
            (query_handles, table_entries)
        };

        for handle in &handles {
            handle.abort();
        }
        for entry in &table_entries {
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

fn parse_json_values(params_json: &str) -> Result<Vec<serde_json::Value>, MobileSyncError> {
    let trimmed = params_json.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(trimmed).map_err(|err| MobileSyncError::InvalidInput {
        msg: format!("invalid params_json: {err}"),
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
}

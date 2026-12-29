//! Node.js / Electron N-API native bindings for WarpSync.

use napi::bindgen_prelude::Buffer;
use napi::threadsafe_function::{
    ErrorStrategy, ThreadSafeCallContext, ThreadsafeFunction, ThreadsafeFunctionCallMode,
};
use napi::{
    Env, JsBoolean, JsFunction, JsNull, JsObject, JsString, JsStringUtf8, JsUnknown, ValueType,
};
use napi_derive::napi;
use rusqlite::types::{ToSqlOutput, Value as RusqliteValue, ValueRef};
use rusqlite::{params_from_iter, Connection, OpenFlags, ToSql};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use warpsync_client::{
    ChannelEvent, ChannelHandle, LocalClientConfig, LocalWriteResult, MutationOutcome,
    ReadTxHandle, SliceHandle, SliceOptions, StaticTokenProvider, SyncSessionConfig,
    WarpSyncClient, WarpSyncClientConfig, WriteTxHandle, DEFAULT_READ_POOL_SIZE,
};
use warpsync_protocol::{RequestId, RowMap, RowOp, SliceId};
use warpsync_sqlite::codec::base64_encode;
use warpsync_sqlite::{
    ColumnDef, ColumnType, IndexDef, RawQueryResult, SchemaDef, SchemaDiffReport, SqlValue,
    TableDef,
};

const READ_CONN_STMT_CACHE_CAPACITY: usize = 256;

/// Connection options passed from JavaScript / TypeScript to [`NativeWarpSyncClient::connect`].
#[napi(object)]
pub struct ConnectOptions {
    pub ws_url: String,
    pub client_id: String,
    pub db_path: Option<String>,
    pub token: String,
    pub slices: Vec<String>,
    pub schema: serde_json::Value,
    pub slice_tables: Option<HashMap<String, Vec<String>>>,
    pub initial_backoff_ms: Option<u32>,
    pub max_backoff_ms: Option<u32>,
    pub refresh_before_expiry_ms: Option<u32>,
    pub ping_interval_ms: Option<u32>,
    pub pong_timeout_ms: Option<u32>,
    pub connect_timeout_ms: Option<u32>,
    pub channel_cache_max_bytes: Option<f64>,
    pub max_synced_channel_bytes: Option<f64>,
}

/// Offline-first local SQLite options passed to [`NativeWarpSyncClient::open_local`].
#[napi(object)]
pub struct LocalOpenOptions {
    pub db_path: Option<String>,
    pub schema: serde_json::Value,
    pub slice_tables: Option<HashMap<String, Vec<String>>>,
    pub read_pool_size: Option<u32>,
    pub channel_cache_max_bytes: Option<f64>,
}

/// WebSocket sync session options passed to [`NativeWarpSyncClient::connect_sync`].
#[napi(object)]
pub struct SyncSessionOptions {
    pub ws_url: String,
    pub client_id: String,
    pub token: String,
    pub slices: Vec<String>,
    pub initial_backoff_ms: Option<u32>,
    pub max_backoff_ms: Option<u32>,
    pub refresh_before_expiry_ms: Option<u32>,
    pub ping_interval_ms: Option<u32>,
    pub pong_timeout_ms: Option<u32>,
    pub connect_timeout_ms: Option<u32>,
    pub max_synced_channel_bytes: Option<f64>,
}

/// Options for [`NativeWarpSyncClient::subscribe_slice`].
#[napi(object)]
pub struct SliceSubscribeOptions {
    pub priority: Option<u32>,
    pub ttl_ms: Option<f64>,
}

/// Result returned from [`NativeWarpSyncClient::execute_local`] and
/// [`NativeWarpSyncClient::execute_local_batch`].
#[napi(object)]
pub struct LocalWriteResultJs {
    pub rows_affected: u32,
    pub touched_tables: Vec<String>,
}

/// Cached binary state and history generation for a multiplexed channel stored in local SQLite.
#[napi(object)]
pub struct ChannelCacheEntryJs {
    pub generation: String,
    pub state: Buffer,
}

const MAX_SAFE_JS_INTEGER: f64 = 9_007_199_254_740_991.0;

fn parse_optional_safe_u64(val: Option<f64>, field: &str) -> napi::Result<Option<u64>> {
    match val {
        None => Ok(None),
        Some(n) => {
            if !n.is_finite() || n < 0.0 || n.fract() != 0.0 || n > MAX_SAFE_JS_INTEGER {
                return Err(napi::Error::from_reason(format!(
                    "{field} must be a non-negative safe integer, got {n}"
                )));
            }
            Ok(Some(n as u64))
        }
    }
}

#[derive(Deserialize)]
struct JsColumnDef {
    name: String,
    #[serde(default, alias = "sourceName")]
    source_name: Option<String>,
    #[serde(alias = "colType")]
    col_type: ColumnType,
    nullable: bool,
    #[serde(default, alias = "defaultSql")]
    default_sql: Option<String>,
}

#[derive(Deserialize)]
struct JsTableDef {
    name: String,
    columns: Vec<JsColumnDef>,
    #[serde(default)]
    indexes: Vec<IndexDef>,
}

#[derive(Deserialize)]
struct JsSchemaDef {
    tables: Vec<JsTableDef>,
}

fn parse_schema_def(value: serde_json::Value) -> napi::Result<SchemaDef> {
    let raw: JsSchemaDef = serde_json::from_value(value)
        .map_err(|err| napi::Error::from_reason(format!("invalid schema: {err}")))?;
    let tables = raw
        .tables
        .into_iter()
        .map(|t| TableDef {
            name: t.name,
            columns: t
                .columns
                .into_iter()
                .map(|c| ColumnDef {
                    name: c.name,
                    source_name: c.source_name,
                    col_type: c.col_type,
                    nullable: c.nullable,
                    default_sql: c.default_sql,
                })
                .collect(),
            indexes: t.indexes,
        })
        .collect();
    Ok(SchemaDef { tables })
}

fn local_write_result_to_js(res: LocalWriteResult) -> napi::Result<LocalWriteResultJs> {
    let rows_affected = u32::try_from(res.rows_affected).map_err(|_| {
        napi::Error::from_reason(format!(
            "rowsAffected {} exceeds u32 range",
            res.rows_affected
        ))
    })?;
    Ok(LocalWriteResultJs {
        rows_affected,
        touched_tables: res.touched_tables.into_iter().collect(),
    })
}

/// Ref-counted subscription handle returned by [`NativeWarpSyncClient::subscribe_slice`].
#[napi]
pub struct SliceSubscriptionHandle {
    slice: String,
    handle: Arc<StdMutex<Option<SliceHandle>>>,
}

#[napi]
impl SliceSubscriptionHandle {
    /// Returns the slice ID managed by this handle.
    #[napi(getter)]
    pub fn slice(&self) -> String {
        self.slice.clone()
    }

    /// Decrements the slice's refcount. When it reaches zero, stops live updates while keeping
    /// local SQLite rows and cursor warm (or starts the configured TTL grace timer before
    /// unsubscribing and evicting). Safe to call multiple times (idempotent).
    #[napi]
    pub async fn unsubscribe(&self) -> napi::Result<()> {
        let maybe_handle = {
            let mut guard = self
                .handle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.take()
        };
        if let Some(handle) = maybe_handle {
            handle.unsubscribe().await;
        }
        Ok(())
    }

    /// Decrements the slice's refcount and, when it reaches zero, immediately unsubscribes and
    /// evicts local SQLite rows and cursor (bypassing any TTL grace timer).
    /// Safe to call multiple times (idempotent).
    #[napi]
    pub async fn unsubscribe_and_evict(&self) -> napi::Result<()> {
        let maybe_handle = {
            let mut guard = self
                .handle
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.take()
        };
        if let Some(handle) = maybe_handle {
            handle.unsubscribe_and_evict().await;
        }
        Ok(())
    }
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

/// Interactive `BEGIN IMMEDIATE` write transaction handle returned by
/// [`NativeWarpSyncClient::begin_write_tx`].
///
/// Accumulates touched tables across statements and notifies reactive queries/table observers
/// atomically on [`Self::commit`]. Dropping this object without committing automatically rolls
/// back the transaction with zero notifications.
#[napi]
pub struct NativeWriteTx {
    tx: Arc<AsyncMutex<Option<WriteTxHandle>>>,
}

#[napi]
impl NativeWriteTx {
    /// Executes a SQL query inside this write transaction and returns raw SQLite scalar row objects.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<Record<string, unknown>[]>"
    )]
    pub fn query(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                handle.query(&sql, &json_params).await.map_err(client_err)
            },
            |&mut env, rows| rows_to_js_array(&env, &rows),
        )
    }

    /// Executes a SQL query inside this write transaction and returns `{ columnNames, rows }`
    /// with raw SQLite scalars.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<RawQueryResult>"
    )]
    pub fn query_raw(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                handle
                    .query_raw(&sql, &json_params)
                    .await
                    .map_err(client_err)
            },
            |&mut env, res| raw_query_result_to_js(&env, &res),
        )
    }

    /// Executes a parameterized SQL statement against co-located local tables inside this transaction.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_local(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                let res = handle
                    .execute_local(&sql, &json_params)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a SQL batch against co-located local tables inside this transaction.
    #[napi]
    pub async fn execute_local_batch(&self, sql: String) -> napi::Result<LocalWriteResultJs> {
        let guard = self.tx.lock().await;
        let handle = guard
            .as_ref()
            .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
        let res = handle.execute_local_batch(&sql).await.map_err(client_err)?;
        local_write_result_to_js(res)
    }

    /// Executes a parameterized local SQL statement once per row in `paramRows` inside this transaction.
    #[napi(
        ts_args_type = "sql: string, paramRows: unknown[][]",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_local_many(
        &self,
        env: Env,
        sql: String,
        param_rows: Vec<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let rows = convert_js_param_rows_to_json_values(&env, param_rows)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                let res = handle
                    .execute_local_many(&sql, rows)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a SQL statement without synced-table write denial inside this transaction.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_unchecked(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                let res = handle
                    .execute_unchecked(&sql, &json_params)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a parameterized SQL statement once per row in `paramRows` without synced-table
    /// write denial inside this transaction.
    #[napi(
        ts_args_type = "sql: string, paramRows: unknown[][]",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_unchecked_many(
        &self,
        env: Env,
        sql: String,
        param_rows: Vec<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let rows = convert_js_param_rows_to_json_values(&env, param_rows)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?;
                let res = handle
                    .execute_unchecked_many(&sql, rows)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Commits the write transaction and triggers reactive query/table notifications.
    #[napi]
    pub async fn commit(&self) -> napi::Result<()> {
        let handle = {
            let mut guard = self.tx.lock().await;
            guard
                .take()
                .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?
        };
        handle.commit().await.map_err(client_err)
    }

    /// Rolls back the write transaction cleanly without firing notifications.
    #[napi]
    pub async fn rollback(&self) -> napi::Result<()> {
        let handle = {
            let mut guard = self.tx.lock().await;
            guard
                .take()
                .ok_or_else(|| napi::Error::from_reason("write transaction is closed"))?
        };
        handle.rollback().await.map_err(client_err)
    }
}

/// Interactive `BEGIN DEFERRED` read transaction handle returned by
/// [`NativeWarpSyncClient::begin_read_tx`].
///
/// Provides a consistent read snapshot across multiple queries (running on the WAL read pool for
/// file-backed databases). Calling [`Self::finish`] or dropping this object returns the connection
/// cleanly to the read pool.
#[napi]
pub struct NativeReadTx {
    tx: Arc<AsyncMutex<Option<ReadTxHandle>>>,
}

#[napi]
impl NativeReadTx {
    /// Executes a SQL query against this read snapshot and returns raw SQLite scalar row objects.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<Record<string, unknown>[]>"
    )]
    pub fn query(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("read transaction is closed"))?;
                handle.query(&sql, &json_params).await.map_err(client_err)
            },
            |&mut env, rows| rows_to_js_array(&env, &rows),
        )
    }

    /// Executes a SQL query against this read snapshot and returns `{ columnNames, rows }`
    /// with raw SQLite scalars.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<RawQueryResult>"
    )]
    pub fn query_raw(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let tx = Arc::clone(&self.tx);
        env.execute_tokio_future(
            async move {
                let guard = tx.lock().await;
                let handle = guard
                    .as_ref()
                    .ok_or_else(|| napi::Error::from_reason("read transaction is closed"))?;
                handle
                    .query_raw(&sql, &json_params)
                    .await
                    .map_err(client_err)
            },
            |&mut env, res| raw_query_result_to_js(&env, &res),
        )
    }

    /// Ends the read transaction and returns the underlying connection to the read pool. Idempotent.
    #[napi]
    pub async fn finish(&self) -> napi::Result<()> {
        let maybe_handle = {
            let mut guard = self.tx.lock().await;
            guard.take()
        };
        if let Some(handle) = maybe_handle {
            handle.finish().await.map_err(client_err)?;
        }
        Ok(())
    }
}

/// Zero-copy SQL parameter bound directly from a JS `JsUnknown` value without
/// allocating an intermediate `serde_json::Value` or cloning UTF-8 strings.
enum DirectSqlParam {
    Null,
    Integer(i64),
    Real(f64),
    Text(JsStringUtf8),
}

impl ToSql for DirectSqlParam {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self {
            DirectSqlParam::Null => Ok(ToSqlOutput::Owned(RusqliteValue::Null)),
            DirectSqlParam::Integer(i) => Ok(ToSqlOutput::Owned(RusqliteValue::Integer(*i))),
            DirectSqlParam::Real(f) => Ok(ToSqlOutput::Owned(RusqliteValue::Real(*f))),
            DirectSqlParam::Text(s) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(s.as_slice()))),
        }
    }
}

/// Ref-counted handle for a joined multiplexed binary channel returned by
/// [`NativeWarpSyncClient::join_channel`].
#[napi]
pub struct NativeChannelHandle {
    channel: String,
    sub_id: u32,
    handle: Arc<StdMutex<Option<ChannelHandle>>>,
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
}

#[napi]
impl NativeChannelHandle {
    /// Returns the channel name managed by this handle.
    #[napi(getter)]
    pub fn channel(&self) -> String {
        self.channel.clone()
    }

    /// Returns the server-assigned canonical `channel_id` when joined, or `null` while offline.
    #[napi]
    pub fn channel_id(&self) -> Option<u32> {
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.as_ref().and_then(|h| h.channel_id())
    }

    /// Sends a zero-copy binary payload (`kind` in `0..=255`, `payload: Buffer`) on this channel.
    #[napi]
    pub fn send_binary(&self, kind: u32, payload: Buffer) -> napi::Result<()> {
        let kind_u8 = u8::try_from(kind)
            .map_err(|_| napi::Error::from_reason(format!("channel kind {kind} exceeds u8")))?;
        let guard = self
            .handle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let handle = guard
            .as_ref()
            .ok_or_else(|| napi::Error::from_reason("channel handle already left"))?;
        handle
            .send_binary(kind_u8, payload.as_ref())
            .map_err(client_err)
    }

    /// Leaves this channel and stops event delivery. Idempotent.
    #[napi]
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
        let maybe_task = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.channel_tasks.remove(&self.sub_id)
        };
        if let Some(task) = maybe_task {
            task.abort();
        }
    }
}

impl Drop for NativeChannelHandle {
    fn drop(&mut self) {
        self.leave();
    }
}

#[derive(Default)]
struct SubscriptionRegistry {
    closed: bool,
    next_status_id: u32,
    next_channel_id: u32,
    tasks: HashMap<u32, JoinHandle<()>>,
    table_tasks: HashMap<u32, JoinHandle<()>>,
    status_tasks: HashMap<u32, JoinHandle<()>>,
    channel_tasks: HashMap<u32, JoinHandle<()>>,
}

/// Native N-API wrapper around [`warpsync_client::WarpSyncClient`].
#[napi]
pub struct NativeWarpSyncClient {
    read_conn: Arc<StdMutex<Option<Connection>>>,
    client: WarpSyncClient,
    token_provider: Arc<StdMutex<Option<Arc<StaticTokenProvider>>>>,
    subscriptions: Arc<StdMutex<SubscriptionRegistry>>,
}

impl Drop for NativeWarpSyncClient {
    fn drop(&mut self) {
        {
            let mut conn_guard = self
                .read_conn
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *conn_guard = None;
        }
        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.closed = true;
        for (_, handle) in guard.tasks.drain() {
            handle.abort();
        }
        for (_, handle) in guard.table_tasks.drain() {
            handle.abort();
        }
        for (_, handle) in guard.status_tasks.drain() {
            handle.abort();
        }
        for (_, handle) in guard.channel_tasks.drain() {
            handle.abort();
        }
    }
}

#[napi]
impl NativeWarpSyncClient {
    /// Connects a new WarpSync client backed by local typed SQLite and an automatic reconnecting WebSocket.
    #[napi(factory)]
    pub async fn connect(options: ConnectOptions) -> napi::Result<Self> {
        let schema = parse_schema_def(options.schema)?;

        let mut config = WarpSyncClientConfig::new(options.ws_url, options.client_id);
        let read_db_path = options
            .db_path
            .as_deref()
            .filter(|p| !p.is_empty() && *p != ":memory:")
            .map(PathBuf::from);
        config.db_path = options.db_path.map(PathBuf::from);
        config.channel_cache_max_bytes =
            parse_optional_safe_u64(options.channel_cache_max_bytes, "channelCacheMaxBytes")?;
        if let Some(max_bytes) =
            parse_optional_safe_u64(options.max_synced_channel_bytes, "maxSyncedChannelBytes")?
        {
            config.max_synced_channel_bytes = max_bytes;
        }

        if let Some(slice_tables) = options.slice_tables {
            let map: BTreeMap<String, Vec<String>> = slice_tables.into_iter().collect();
            config = config.with_slice_tables(map);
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

        let slice_ids: Vec<SliceId> = options.slices.into_iter().map(SliceId::new).collect();
        let token_provider = Arc::new(StaticTokenProvider::new(options.token, slice_ids));

        let client = WarpSyncClient::connect(config, schema, token_provider.clone())
            .await
            .map_err(client_err)?;

        let read_conn = match read_db_path {
            Some(path) => match tokio::task::spawn_blocking(move || open_read_only_conn(&path)).await
            {
                Ok(Ok(conn)) => Some(conn),
                Ok(Err(err)) => {
                    let _ = client.shutdown().await;
                    return Err(err);
                }
                Err(join_err) => {
                    let _ = client.shutdown().await;
                    return Err(napi::Error::from_reason(format!(
                        "failed to open read-only SQLite connection: {join_err}"
                    )));
                }
            },
            None => None,
        };

        Ok(Self {
            read_conn: Arc::new(StdMutex::new(read_conn)),
            client,
            token_provider: Arc::new(StdMutex::new(Some(token_provider))),
            subscriptions: Arc::new(StdMutex::new(SubscriptionRegistry::default())),
        })
    }

    /// Opens an offline-first local SQLite database without starting a WebSocket sync session.
    ///
    /// Local queries, writes, reactive subscriptions, and interactive transactions work
    /// immediately. Call [`Self::connect_sync`] later to attach live WebSocket sync.
    #[napi(factory)]
    pub async fn open_local(options: LocalOpenOptions) -> napi::Result<Self> {
        let schema = parse_schema_def(options.schema)?;

        let read_db_path = options
            .db_path
            .as_deref()
            .filter(|p| !p.is_empty() && *p != ":memory:")
            .map(PathBuf::from);

        let channel_cache_max_bytes =
            parse_optional_safe_u64(options.channel_cache_max_bytes, "channelCacheMaxBytes")?;
        let config = LocalClientConfig {
            db_path: options.db_path.map(PathBuf::from),
            schema,
            slice_tables: options.slice_tables.unwrap_or_default(),
            read_pool_size: options
                .read_pool_size
                .map(|n| n as usize)
                .unwrap_or(DEFAULT_READ_POOL_SIZE),
            channel_cache_max_bytes,
        };

        let client = WarpSyncClient::open_local(config)
            .await
            .map_err(client_err)?;

        let read_conn = match read_db_path {
            Some(path) => match tokio::task::spawn_blocking(move || open_read_only_conn(&path)).await
            {
                Ok(Ok(conn)) => Some(conn),
                Ok(Err(err)) => {
                    let _ = client.shutdown().await;
                    return Err(err);
                }
                Err(join_err) => {
                    let _ = client.shutdown().await;
                    return Err(napi::Error::from_reason(format!(
                        "failed to open read-only SQLite connection: {join_err}"
                    )));
                }
            },
            None => None,
        };

        Ok(Self {
            read_conn: Arc::new(StdMutex::new(read_conn)),
            client,
            token_provider: Arc::new(StdMutex::new(None)),
            subscriptions: Arc::new(StdMutex::new(SubscriptionRegistry::default())),
        })
    }

    /// Attaches (or replaces) the background WebSocket sync session against the open local SQLite
    /// database.
    #[napi]
    pub async fn connect_sync(&self, options: SyncSessionOptions) -> napi::Result<()> {
        let slice_ids: Vec<SliceId> = options.slices.into_iter().map(SliceId::new).collect();
        let token_provider = Arc::new(StaticTokenProvider::new(options.token, slice_ids.clone()));

        let mut sync_config =
            SyncSessionConfig::new(options.ws_url, options.client_id, token_provider.clone());
        sync_config.initial_slices = slice_ids;
        if let Some(max_bytes) =
            parse_optional_safe_u64(options.max_synced_channel_bytes, "maxSyncedChannelBytes")?
        {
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

        self.client
            .connect_sync(sync_config)
            .await
            .map_err(client_err)?;
        *self
            .token_provider
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(token_provider);
        Ok(())
    }

    /// Stops ONLY the WebSocket sync session and transitions status to `Disconnected`, keeping
    /// local SQLite reads, writes, transactions, and reactive subscriptions alive.
    #[napi]
    pub async fn disconnect_sync(&self) -> napi::Result<()> {
        self.client.disconnect_sync().await.map_err(client_err)
    }

    /// Returns `true` when a direct read-only WAL SQLite connection is available for `querySync`.
    #[napi]
    pub fn has_direct_reader(&self) -> bool {
        let guard = self
            .read_conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.is_some()
    }

    /// Replaces the authentication token and default slices used on subsequent reconnects/refreshes.
    #[napi]
    pub async fn update_token(&self, token: String, slices: Vec<String>) -> napi::Result<()> {
        let slice_ids: Vec<SliceId> = slices.into_iter().map(SliceId::new).collect();
        let provider = self
            .token_provider
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(provider) = provider {
            provider.update(token, slice_ids);
        }
        Ok(())
    }

    /// Waits until the client is connected and every subscribed slice has finished syncing.
    #[napi]
    pub async fn wait_synced(&self, timeout_ms: Option<u32>) -> napi::Result<()> {
        let timeout = Duration::from_millis(u64::from(timeout_ms.unwrap_or(10_000)));
        self.client.wait_synced(timeout).await.map_err(client_err)
    }

    /// Waits until `slice` has finished syncing on the current connection.
    #[napi]
    pub async fn wait_for_slice(
        &self,
        slice: String,
        timeout_ms: Option<u32>,
    ) -> napi::Result<()> {
        let timeout = Duration::from_millis(u64::from(timeout_ms.unwrap_or(15_000)));
        self.client
            .wait_for_slice(&SliceId::new(slice), timeout)
            .await
            .map_err(client_err)
    }

    /// Waits until every request ID in `request_ids` has been observed as committed into local
    /// SQLite (via incoming `Tx` deltas or `SnapshotEnd.settled_request_ids`).
    #[napi]
    pub async fn wait_for_requests(
        &self,
        request_ids: Vec<String>,
        timeout_ms: Option<u32>,
    ) -> napi::Result<()> {
        let timeout = Duration::from_millis(u64::from(timeout_ms.unwrap_or(15_000)));
        self.client
            .wait_for_requests(&request_ids, timeout)
            .await
            .map_err(client_err)
    }

    /// Returns `true` if `request_id` has recently been observed as committed into local SQLite.
    #[napi]
    pub fn is_request_settled(&self, request_id: String) -> bool {
        self.client.is_request_settled(&request_id)
    }

    /// Waits until every currently desired granted slice with `priority <= maxPriority` has synced.
    #[napi]
    pub async fn wait_for_priority(
        &self,
        max_priority: u32,
        timeout_ms: Option<u32>,
    ) -> napi::Result<()> {
        let max_prio = u8::try_from(max_priority).map_err(|_| {
            napi::Error::from_reason(format!(
                "maxPriority must be an integer between 0 and 255, got {max_priority}"
            ))
        })?;
        let timeout = Duration::from_millis(u64::from(timeout_ms.unwrap_or(15_000)));
        self.client
            .wait_for_priority(max_prio, timeout)
            .await
            .map_err(client_err)
    }

    /// Acquires a ref-counted, priority/TTL-aware subscription handle for `slice`.
    #[napi]
    pub async fn subscribe_slice(
        &self,
        slice: String,
        options: Option<SliceSubscribeOptions>,
    ) -> napi::Result<SliceSubscriptionHandle> {
        let mut slice_opts = SliceOptions::default();
        if let Some(opts) = options {
            if let Some(priority) = opts.priority {
                let p = u8::try_from(priority).map_err(|_| {
                    napi::Error::from_reason(format!(
                        "priority must be an integer between 0 and 255, got {priority}"
                    ))
                })?;
                slice_opts = slice_opts.with_priority(p);
            }
            if let Some(ttl_ms) = opts.ttl_ms {
                if !ttl_ms.is_finite() || ttl_ms < 0.0 || ttl_ms > (u64::MAX as f64) {
                    return Err(napi::Error::from_reason(format!(
                        "ttlMs must be a finite non-negative number, got {ttl_ms}"
                    )));
                }
                slice_opts = slice_opts.with_ttl(Duration::from_millis(ttl_ms as u64));
            }
        }

        let slice_id = SliceId::new(slice.clone());
        let handle = self
            .client
            .subscribe_slice(slice_id, slice_opts)
            .await
            .map_err(client_err)?;
        Ok(SliceSubscriptionHandle {
            slice,
            handle: Arc::new(StdMutex::new(Some(handle))),
        })
    }

    /// Explicitly unsubscribes and evicts `slice` from local SQLite state (rows, cursor, and pending mutations).
    #[napi]
    pub async fn evict_slice(&self, slice: String) -> napi::Result<()> {
        self.client
            .evict_slice(&SliceId::new(slice))
            .await
            .map_err(client_err)
    }

    /// Executes a synchronous, zero-thread-hop SQL query directly against the local WAL
    /// SQLite file and materializes each row straight from SQLite `ValueRef` into raw V8 scalars.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Record<string, unknown>[]"
    )]
    pub fn query_sync(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let bound_params = convert_js_params_direct(params)?;

        let guard = self
            .read_conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let conn = guard.as_ref().ok_or_else(|| {
            napi::Error::from_reason("querySync requires a file-backed dbPath and open client")
        })?;

        let mut stmt = conn.prepare_cached(&sql).map_err(sqlite_err)?;

        let col_keys: Vec<JsString> = {
            let raw_cols = stmt.columns();
            let mut out = Vec::with_capacity(raw_cols.len());
            for col in raw_cols {
                out.push(env.create_string(col.name())?);
            }
            out
        };

        let js_null = env.get_null()?;

        let mut arr = env.create_empty_array()?;
        let mut rows = stmt
            .query(params_from_iter(bound_params.iter()))
            .map_err(sqlite_err)?;

        let mut row_idx: u32 = 0;
        while let Some(row) = rows.next().map_err(sqlite_err)? {
            let mut obj = env.create_object()?;
            for (col_idx, &js_key) in col_keys.iter().enumerate() {
                let val_ref = row.get_ref(col_idx).map_err(sqlite_err)?;
                set_sqlite_value_property(&env, &mut obj, js_key, val_ref, js_null)?;
            }
            arr.set_element(row_idx, obj)?;
            row_idx = row_idx.checked_add(1).ok_or_else(|| {
                napi::Error::from_reason("query result exceeds maximum JS array length")
            })?;
        }

        Ok(arr)
    }

    /// Executes a parameterized SQL query asynchronously via the WAL read pool (or SQLite actor
    /// for `:memory:` databases), returning raw SQLite scalar row objects.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<Record<string, unknown>[]>"
    )]
    pub fn query(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let sql_params = convert_js_params_to_sql_values(params)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move { client.query(sql, sql_params).await.map_err(client_err) },
            |&mut env, rows| rows_to_js_array(&env, &rows),
        )
    }

    /// Executes a parameterized SQL query asynchronously on the WAL read pool (via `spawn_blocking`
    /// for file-backed DBs, or the SQLite actor for `:memory:`), returning raw SQLite scalar row
    /// objects.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<Record<string, unknown>[]>"
    )]
    pub fn query_async(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                client
                    .query_rows(&sql, &json_params)
                    .await
                    .map_err(client_err)
            },
            |&mut env, rows| rows_to_js_array(&env, &rows),
        )
    }

    /// Executes a parameterized SQL query asynchronously on the WAL read pool (via `spawn_blocking`
    /// for file-backed DBs, or the SQLite actor for `:memory:`), returning
    /// `{ columnNames: string[], rows: unknown[][] }` with raw SQLite scalars.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<RawQueryResult>"
    )]
    pub fn query_raw(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                client
                    .query_raw(&sql, &json_params)
                    .await
                    .map_err(client_err)
            },
            |&mut env, res| raw_query_result_to_js(&env, &res),
        )
    }

    /// Registers a reactive SQL query subscription and invokes `callback(rows)` immediately
    /// and whenever any watched table changes with a different result set.
    #[napi(
        ts_args_type = "sql: string, params: unknown[] | null | undefined, watchedTables: string[] | null | undefined, callback: (rows: Record<string, unknown>[]) => void",
        ts_return_type = "Promise<number>"
    )]
    pub fn subscribe_query(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
        watched_tables: Option<Vec<String>>,
        callback: JsFunction,
    ) -> napi::Result<JsObject> {
        let sql_params = convert_js_params_to_sql_values(params)?;

        let mut tsfn: ThreadsafeFunction<Vec<RowMap>, ErrorStrategy::Fatal> =
            callback.create_threadsafe_function(0, |ctx: ThreadSafeCallContext<Vec<RowMap>>| {
                let js_rows = rows_to_js_array(&ctx.env, &ctx.value)?;
                Ok(vec![js_rows.into_unknown()])
            })?;
        tsfn.unref(&env)?;

        let client = self.client.clone();
        let subscriptions = Arc::clone(&self.subscriptions);

        env.execute_tokio_future(
            async move {
                let mut sub = client
                    .subscribe_query(sql, sql_params, watched_tables)
                    .await
                    .map_err(client_err)?;

                let sub_id = u32::try_from(sub.id().0).map_err(|_| {
                    napi::Error::from_reason(format!(
                        "subscription id {} exceeds u32 range",
                        sub.id().0
                    ))
                })?;

                let mut guard = subscriptions
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if guard.closed {
                    drop(sub);
                    drop(tsfn);
                    return Err(napi::Error::from_reason("client is shut down"));
                }

                let task = tokio::spawn(async move {
                    while let Some(rows) = sub.recv().await {
                        let status = tsfn.call(rows, ThreadsafeFunctionCallMode::NonBlocking);
                        if status != napi::Status::Ok {
                            break;
                        }
                    }
                });

                guard.tasks.insert(sub_id, task);
                Ok(sub_id)
            },
            |&mut env, id| env.create_uint32(id),
        )
    }

    /// Unsubscribes an active reactive query subscription by ID and stops its forwarder task.
    #[napi]
    pub async fn unsubscribe_query(&self, subscription_id: u32) -> napi::Result<bool> {
        let maybe_handle = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.tasks.remove(&subscription_id)
        };

        if let Some(handle) = maybe_handle {
            handle.abort();
            let _ = handle.await;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Registers a table-level change listener and invokes `callback(tables)` whenever any
    /// matching local SQLite table changes (from server deltas, snapshots, optimistic mutations,
    /// revocations, or `executeLocal` / `executeLocalBatch`).
    #[napi(
        ts_args_type = "tables: string[] | null | undefined, callback: (tables: string[]) => void",
        ts_return_type = "Promise<number>"
    )]
    pub fn subscribe_tables(
        &self,
        env: Env,
        tables: Option<Vec<String>>,
        callback: JsFunction,
    ) -> napi::Result<JsObject> {
        let filter: Option<BTreeSet<String>> = tables.map(|t| t.into_iter().collect());

        let mut tsfn: ThreadsafeFunction<Vec<String>, ErrorStrategy::Fatal> =
            callback.create_threadsafe_function(0, |ctx: ThreadSafeCallContext<Vec<String>>| {
                let mut arr = ctx.env.create_array_with_length(ctx.value.len())?;
                for (idx, table) in ctx.value.iter().enumerate() {
                    let i = u32::try_from(idx).map_err(|_| {
                        napi::Error::from_reason(
                            "table change list exceeds maximum JS array length",
                        )
                    })?;
                    arr.set_element(i, ctx.env.create_string(table)?)?;
                }
                Ok(vec![arr.into_unknown()])
            })?;
        tsfn.unref(&env)?;

        let client = self.client.clone();
        let subscriptions = Arc::clone(&self.subscriptions);

        env.execute_tokio_future(
            async move {
                let mut sub = client.subscribe_tables(filter).await.map_err(client_err)?;

                let sub_id = u32::try_from(sub.id()).map_err(|_| {
                    napi::Error::from_reason(format!(
                        "table subscription id {} exceeds u32 range",
                        sub.id()
                    ))
                })?;

                let mut guard = subscriptions
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if guard.closed {
                    drop(sub);
                    drop(tsfn);
                    return Err(napi::Error::from_reason("client is shut down"));
                }

                let task = tokio::spawn(async move {
                    while let Some(event) = sub.next().await {
                        let changed: Vec<String> = event.tables.into_iter().collect();
                        let status = tsfn.call(changed, ThreadsafeFunctionCallMode::NonBlocking);
                        if status != napi::Status::Ok {
                            break;
                        }
                    }
                });

                guard.table_tasks.insert(sub_id, task);
                Ok(sub_id)
            },
            |&mut env, id| env.create_uint32(id),
        )
    }

    /// Cancels an active table-level change subscription by ID and drops its `TableChangeSubscription`.
    #[napi]
    pub fn unsubscribe_tables(&self, subscription_id: u32) -> bool {
        let maybe_handle = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.table_tasks.remove(&subscription_id)
        };

        if let Some(handle) = maybe_handle {
            handle.abort();
            true
        } else {
            false
        }
    }

    /// Subscribes to push-based `SyncStatus` updates without polling.
    ///
    /// Fires immediately with the current status and again whenever connection or sync status changes.
    /// Returns a numeric subscription ID that can be passed to `unsubscribeStatus`.
    #[napi(ts_args_type = "callback: (status: SyncStatus) => void")]
    pub fn subscribe_status(&self, env: Env, callback: JsFunction) -> napi::Result<u32> {
        let mut tsfn: ThreadsafeFunction<serde_json::Value, ErrorStrategy::Fatal> = callback
            .create_threadsafe_function(0, |ctx: ThreadSafeCallContext<serde_json::Value>| {
                let js_val = ctx.env.to_js_value(&ctx.value)?;
                Ok(vec![js_val])
            })?;
        let _ = tsfn.unref(&env);

        let mut rx = self.client.subscribe_status();
        let initial = serde_json::to_value(&*rx.borrow_and_update()).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize sync status: {err}"))
        })?;

        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            drop(tsfn);
            return Err(napi::Error::from_reason("client is shut down"));
        }
        guard.next_status_id = guard.next_status_id.wrapping_add(1).max(1);
        let sub_id = guard.next_status_id;

        let task = tokio::spawn(async move {
            if tsfn.call(initial, ThreadsafeFunctionCallMode::NonBlocking) != napi::Status::Ok {
                return;
            }
            while rx.changed().await.is_ok() {
                let val = {
                    let st = rx.borrow_and_update();
                    serde_json::to_value(&*st)
                };
                if let Ok(json) = val {
                    if tsfn.call(json, ThreadsafeFunctionCallMode::NonBlocking) != napi::Status::Ok {
                        break;
                    }
                }
            }
        });

        guard.status_tasks.insert(sub_id, task);
        Ok(sub_id)
    }

    /// Cancels an active push-based status subscription by ID.
    #[napi]
    pub fn unsubscribe_status(&self, subscription_id: u32) -> bool {
        let maybe_handle = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.status_tasks.remove(&subscription_id)
        };

        if let Some(handle) = maybe_handle {
            handle.abort();
            true
        } else {
            false
        }
    }

    /// Joins a multiplexed binary channel on the existing WarpSync WebSocket and delivers
    /// structured events (`joined`, `binary`, `revoked`, `error`, `disconnected`) to `callback`.
    #[napi(
        ts_args_type = "channel: string, meta: Record<string, unknown> | null | undefined, callback: (event: ChannelEvent) => void"
    )]
    pub fn join_channel(
        &self,
        env: Env,
        channel: String,
        meta: Option<serde_json::Value>,
        callback: JsFunction,
    ) -> napi::Result<NativeChannelHandle> {
        let mut tsfn: ThreadsafeFunction<ChannelEvent, ErrorStrategy::Fatal> = callback
            .create_threadsafe_function(0, |ctx: ThreadSafeCallContext<ChannelEvent>| {
                let mut obj = ctx.env.create_object()?;
                match ctx.value {
                    ChannelEvent::Joined {
                        channel,
                        channel_id,
                        meta,
                    } => {
                        obj.set_named_property("type", "joined")?;
                        obj.set_named_property("channel", channel)?;
                        obj.set_named_property("channelId", channel_id)?;
                        if let Some(meta_val) = meta {
                            obj.set_named_property("meta", ctx.env.to_js_value(&meta_val)?)?;
                        }
                    }
                    ChannelEvent::Binary {
                        channel,
                        channel_id,
                        kind,
                        payload,
                    } => {
                        obj.set_named_property("type", "binary")?;
                        obj.set_named_property("channel", channel)?;
                        obj.set_named_property("channelId", channel_id)?;
                        obj.set_named_property("kind", u32::from(kind))?;
                        let buf = ctx.env.create_buffer_with_data(Vec::from(payload))?;
                        obj.set_named_property("payload", buf.into_raw())?;
                    }
                    ChannelEvent::Revoked {
                        channel,
                        channel_id,
                        reason,
                    } => {
                        obj.set_named_property("type", "revoked")?;
                        obj.set_named_property("channel", channel)?;
                        obj.set_named_property("channelId", channel_id)?;
                        if let Some(reason_str) = reason {
                            obj.set_named_property("reason", reason_str)?;
                        }
                    }
                    ChannelEvent::Error {
                        channel,
                        code,
                        message,
                        meta,
                    } => {
                        obj.set_named_property("type", "error")?;
                        obj.set_named_property("channel", channel)?;
                        obj.set_named_property("code", code)?;
                        obj.set_named_property("message", message)?;
                        if let Some(meta_val) = meta {
                            obj.set_named_property("meta", ctx.env.to_js_value(&meta_val)?)?;
                        }
                    }
                    ChannelEvent::Disconnected { channel } => {
                        obj.set_named_property("type", "disconnected")?;
                        obj.set_named_property("channel", channel)?;
                    }
                }
                Ok(vec![obj.into_unknown()])
            })?;
        let _ = tsfn.unref(&env);

        let (handle, mut rx) = self
            .client
            .join_channel(channel.clone(), meta)
            .map_err(client_err)?;

        let mut guard = self
            .subscriptions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.closed {
            drop(tsfn);
            handle.leave();
            return Err(napi::Error::from_reason("client is shut down"));
        }
        guard.next_channel_id = guard.next_channel_id.wrapping_add(1).max(1);
        let sub_id = guard.next_channel_id;

        let task = tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                if tsfn.call(ev, ThreadsafeFunctionCallMode::NonBlocking) != napi::Status::Ok {
                    break;
                }
            }
        });
        guard.channel_tasks.insert(sub_id, task);

        Ok(NativeChannelHandle {
            channel,
            sub_id,
            handle: Arc::new(StdMutex::new(Some(handle))),
            subscriptions: Arc::clone(&self.subscriptions),
        })
    }

    /// Sends a zero-copy binary payload on a joined channel by name.
    #[napi]
    pub fn send_channel_binary(
        &self,
        channel: String,
        kind: u32,
        payload: Buffer,
    ) -> napi::Result<()> {
        let kind_u8 = u8::try_from(kind)
            .map_err(|_| napi::Error::from_reason(format!("channel kind {kind} exceeds u8")))?;
        self.client
            .send_channel_binary(&channel, kind_u8, payload.as_ref())
            .map_err(client_err)
    }

    /// Reads the cached binary state and generation for `channel` from local SQLite, touching
    /// `used_at` for LRU retention when found.
    #[napi]
    pub async fn read_channel_cache(
        &self,
        channel: String,
    ) -> napi::Result<Option<ChannelCacheEntryJs>> {
        let entry = self
            .client
            .read_channel_cache(&channel)
            .await
            .map_err(client_err)?;
        Ok(entry.map(|e| ChannelCacheEntryJs {
            generation: e.generation,
            state: Buffer::from(e.state),
        }))
    }

    /// Writes (upserts) a channel's cached generation and binary state into local SQLite,
    /// enforcing the configured byte budget via LRU eviction.
    ///
    /// Copies `state` synchronously on the JS thread before handing off to Tokio so caller
    /// mutations to the backing `ArrayBuffer` cannot race with the async write.
    #[napi(
        ts_args_type = "channel: string, generation: string, state: Buffer",
        ts_return_type = "Promise<void>"
    )]
    pub fn write_channel_cache(
        &self,
        env: Env,
        channel: String,
        generation: String,
        state: Buffer,
    ) -> napi::Result<JsObject> {
        let bytes = state.as_ref().to_vec();
        let client = self.client.clone();
        env.execute_tokio_future(
            async move {
                client
                    .write_channel_cache(&channel, &generation, bytes)
                    .await
                    .map_err(client_err)
            },
            |&mut env, ()| env.get_undefined(),
        )
    }

    /// Removes the cached entry for `channel` from local SQLite, if present.
    #[napi]
    pub async fn remove_channel_cache(&self, channel: String) -> napi::Result<()> {
        self.client
            .remove_channel_cache(&channel)
            .await
            .map_err(client_err)
    }

    /// Removes all entries from the SQLite channel disk cache.
    #[napi]
    pub async fn clear_channel_cache(&self) -> napi::Result<()> {
        self.client.clear_channel_cache().await.map_err(client_err)
    }

    /// Requests background Yjs channel sync for `channels`, optionally associating ownership with
    /// `slice` in `__warpsync_channel_slices`.
    #[napi]
    pub async fn sync_channels(
        &self,
        channels: Vec<String>,
        slice: Option<String>,
    ) -> napi::Result<()> {
        self.client
            .sync_channels(channels, slice.map(SliceId::new))
            .await
            .map_err(client_err)
    }

    /// Executes a parameterized SQL statement against co-located local (non-synced) tables
    /// with authorizer protection against writes to synced or `_sync_*` tables.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_local(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                let res = client
                    .execute_local(sql, json_params)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a SQL batch against co-located local (non-synced) tables with authorizer
    /// protection against writes to synced or `_sync_*` tables.
    #[napi]
    pub async fn execute_local_batch(&self, sql: String) -> napi::Result<LocalWriteResultJs> {
        let res = self
            .client
            .execute_local_batch(sql)
            .await
            .map_err(client_err)?;
        local_write_result_to_js(res)
    }

    /// Executes a parameterized local SQL statement once per row in `paramRows` atomically with
    /// authorizer protection against writes to synced or `_sync_*` tables.
    #[napi(
        ts_args_type = "sql: string, paramRows: unknown[][]",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_local_many(
        &self,
        env: Env,
        sql: String,
        param_rows: Vec<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let rows = convert_js_param_rows_to_json_values(&env, param_rows)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                let res = client
                    .execute_local_many(&sql, rows)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a SQL statement without synced-table write denial (explicit test/migration escape
    /// hatch), still notifying reactive queries and table listeners.
    #[napi(
        ts_args_type = "sql: string, params?: unknown[] | null",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_unchecked(
        &self,
        env: Env,
        sql: String,
        params: Option<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let json_params = convert_js_params_to_json_values(&env, params)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                let res = client
                    .execute_unchecked(&sql, &json_params)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Executes a parameterized SQL statement once per row in `paramRows` without synced-table
    /// write denial (explicit test/migration escape hatch), still notifying reactive queries and
    /// table listeners.
    #[napi(
        ts_args_type = "sql: string, paramRows: unknown[][]",
        ts_return_type = "Promise<LocalWriteResultJs>"
    )]
    pub fn execute_unchecked_many(
        &self,
        env: Env,
        sql: String,
        param_rows: Vec<Vec<JsUnknown>>,
    ) -> napi::Result<JsObject> {
        let rows = convert_js_param_rows_to_json_values(&env, param_rows)?;
        let client = self.client.clone();

        env.execute_tokio_future(
            async move {
                let res = client
                    .execute_unchecked_many(&sql, rows)
                    .await
                    .map_err(client_err)?;
                local_write_result_to_js(res)
            },
            |&mut _env, res| Ok(res),
        )
    }

    /// Begins an interactive `BEGIN IMMEDIATE` write transaction on the dedicated SQLite actor.
    ///
    /// Dropping the returned [`NativeWriteTx`] without calling `commit()` automatically rolls
    /// back the transaction cleanly.
    #[napi]
    pub async fn begin_write_tx(&self) -> napi::Result<NativeWriteTx> {
        let handle = self.client.begin_write_tx().await.map_err(client_err)?;
        Ok(NativeWriteTx {
            tx: Arc::new(AsyncMutex::new(Some(handle))),
        })
    }

    /// Begins an interactive `BEGIN DEFERRED` read transaction providing a consistent snapshot
    /// across multiple queries (running on the WAL read pool for file-backed databases).
    #[napi]
    pub async fn begin_read_tx(&self) -> napi::Result<NativeReadTx> {
        let handle = self.client.begin_read_tx().await.map_err(client_err)?;
        Ok(NativeReadTx {
            tx: Arc::new(AsyncMutex::new(Some(handle))),
        })
    }

    /// Applies `ops` to local SQLite at once and queues the mutation, with no payload.
    #[napi]
    pub async fn mutate_optimistic(
        &self,
        request_id: String,
        slice: String,
        ops: serde_json::Value,
    ) -> napi::Result<()> {
        self.mutate(request_id, slice, ops, None).await
    }

    /// Applies `ops` to local SQLite at once and queues the mutation, with `payload`, for sending.
    #[napi]
    pub async fn mutate(
        &self,
        request_id: String,
        slice: String,
        ops: serde_json::Value,
        payload: Option<serde_json::Value>,
    ) -> napi::Result<()> {
        let row_ops: Vec<RowOp> = serde_json::from_value(ops)
            .map_err(|err| napi::Error::from_reason(format!("invalid row ops: {err}")))?;
        let payload = payload.filter(|value| !value.is_null());
        self.client
            .mutate(RequestId::new(request_id), SliceId::new(slice), row_ops, payload)
            .await
            .map_err(client_err)
    }

    /// Every mutation that has not settled yet, oldest first.
    #[napi]
    pub async fn pending_mutations(&self) -> napi::Result<serde_json::Value> {
        let pending = self.client.pending_mutations().await.map_err(client_err)?;
        serde_json::to_value(&pending).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize pending mutations: {err}"))
        })
    }

    /// Waits for the next mutation to send: the oldest one whose slice is caught up. Resolves
    /// to `null` when `stopSending` is called while waiting.
    #[napi]
    pub async fn next_mutation(&self) -> napi::Result<Option<serde_json::Value>> {
        let Some(next) = self.client.next_mutation().await.map_err(client_err)? else {
            return Ok(None);
        };
        serde_json::to_value(&next).map(Some).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize mutation: {err}"))
        })
    }

    /// Reports what happened to a mutation from `nextMutation`: `"accepted"`, `"rejected"`
    /// or `"retry"`.
    #[napi]
    pub async fn complete_mutation(&self, request_id: String, outcome: String) -> napi::Result<()> {
        let outcome = match outcome.as_str() {
            "accepted" => MutationOutcome::Accepted,
            "rejected" => MutationOutcome::Rejected,
            "retry" => MutationOutcome::Retry,
            other => {
                return Err(napi::Error::from_reason(format!(
                    "invalid mutation outcome {other:?}: expected \"accepted\", \"rejected\" or \"retry\""
                )))
            }
        };
        self.client
            .complete_mutation(&RequestId::new(request_id), outcome)
            .await
            .map_err(client_err)
    }

    /// Releases a waiting `nextMutation` and returns an uncompleted mutation to the queue.
    #[napi]
    pub fn stop_sending(&self) {
        self.client.stop_sending();
    }

    /// Permanently rolls back a rejected optimistic mutation and refreshes reactive queries.
    #[napi]
    pub async fn reject_mutation(&self, request_id: String) -> napi::Result<()> {
        self.client
            .reject_mutation(&RequestId::new(request_id))
            .await
            .map_err(client_err)
    }

    /// Dynamically updates desired slices on the live WebSocket session without reconnecting.
    #[napi]
    pub async fn set_slices(&self, slices: Vec<String>) -> napi::Result<()> {
        let slice_ids: Vec<SliceId> = slices.into_iter().map(SliceId::new).collect();
        self.client.set_slices(slice_ids).await.map_err(client_err)
    }

    /// Applies an updated declarative SQLite schema and returns a diff report.
    #[napi]
    pub async fn apply_schema(&self, schema: serde_json::Value) -> napi::Result<serde_json::Value> {
        let schema_def = parse_schema_def(schema)?;
        let report = self
            .client
            .apply_schema(schema_def)
            .await
            .map_err(client_err)?;

        {
            let guard = self
                .read_conn
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(conn) = guard.as_ref() {
                conn.flush_prepared_statement_cache();
            }
        }

        serde_json::to_value(SchemaDiffReportJson::from(report)).map_err(|err| {
            napi::Error::from_reason(format!("failed to serialize schema diff report: {err}"))
        })
    }

    /// Returns a snapshot of the current connection and sync status.
    #[napi]
    pub fn status(&self) -> napi::Result<serde_json::Value> {
        let status = self.client.status();
        serde_json::to_value(&status)
            .map_err(|err| napi::Error::from_reason(format!("failed to serialize sync status: {err}")))
    }

    /// Returns the number of currently pending optimistic mutations in SQLite.
    #[napi]
    pub async fn pending_count(&self) -> napi::Result<u32> {
        let count = self.client.pending_count().await.map_err(client_err)?;
        u32::try_from(count).map_err(|_| {
            napi::Error::from_reason(format!("pending count {count} exceeds u32 range"))
        })
    }

    /// Returns the active slices currently recorded in local SQLite.
    #[napi]
    pub async fn active_slices(&self) -> napi::Result<Vec<String>> {
        let slices = self.client.active_slices().await.map_err(client_err)?;
        Ok(slices.into_iter().map(|s| s.0).collect())
    }

    /// Returns the stored cursor for `slice`, if any.
    #[napi]
    pub async fn cursor(&self, slice: String) -> napi::Result<Option<i64>> {
        let cursor = self
            .client
            .cursor(&SliceId::new(slice))
            .await
            .map_err(client_err)?;
        cursor
            .map(|c| {
                i64::try_from(c).map_err(|_| {
                    napi::Error::from_reason(format!("cursor {c} exceeds i64 range"))
                })
            })
            .transpose()
    }

    /// Aborts all active query and table subscriptions, closes the direct WAL reader, and gracefully shuts down the client.
    #[napi]
    pub async fn shutdown(&self) -> napi::Result<()> {
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self
                .subscriptions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.closed = true;
            let mut all: Vec<JoinHandle<()>> = guard.tasks.drain().map(|(_, h)| h).collect();
            all.extend(guard.table_tasks.drain().map(|(_, h)| h));
            all.extend(guard.status_tasks.drain().map(|(_, h)| h));
            all.extend(guard.channel_tasks.drain().map(|(_, h)| h));
            all
        };

        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }

        // Drop the direct read-only WAL connection before closing the writer store so
        // SQLite can checkpoint and clean up WAL files cleanly with zero lingering readers.
        {
            let mut conn_guard = self
                .read_conn
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *conn_guard = None;
        }

        self.client.shutdown().await.map_err(client_err)
    }
}

fn open_read_only_conn(path: &Path) -> napi::Result<Connection> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sqlite_err)?;
    conn.set_prepared_statement_cache_capacity(READ_CONN_STMT_CACHE_CAPACITY);
    conn.execute_batch(
        "PRAGMA busy_timeout = 10000;
         PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -65536;
         PRAGMA mmap_size = 268435456;
         PRAGMA query_only = ON;",
    )
    .map_err(sqlite_err)?;
    Ok(conn)
}

fn client_err(err: warpsync_client::ClientError) -> napi::Error {
    napi::Error::from_reason(err.to_string())
}

fn sqlite_err(err: rusqlite::Error) -> napi::Error {
    napi::Error::from_reason(err.to_string())
}

#[inline]
fn js_number_to_int_or_real(f: f64, idx: usize) -> napi::Result<Result<i64, f64>> {
    if !f.is_finite() {
        return Err(napi::Error::from_reason(format!(
            "unsupported non-finite numeric SQL parameter at index {idx}: {f}"
        )));
    }
    if f.fract() == 0.0 && f >= (i64::MIN as f64) && f < 9_223_372_036_854_775_808.0 {
        Ok(Ok(f as i64))
    } else {
        Ok(Err(f))
    }
}

fn convert_js_params_direct(params: Option<Vec<JsUnknown>>) -> napi::Result<Vec<DirectSqlParam>> {
    let Some(values) = params else {
        return Ok(Vec::new());
    };
    if values.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(values.len());
    for (idx, val) in values.into_iter().enumerate() {
        let param = match val.get_type()? {
            ValueType::Null | ValueType::Undefined => DirectSqlParam::Null,
            ValueType::Boolean => {
                let b = val.coerce_to_bool()?.get_value()?;
                DirectSqlParam::Integer(if b { 1 } else { 0 })
            }
            ValueType::Number => {
                let f = val.coerce_to_number()?.get_double()?;
                match js_number_to_int_or_real(f, idx)? {
                    Ok(i) => DirectSqlParam::Integer(i),
                    Err(real) => DirectSqlParam::Real(real),
                }
            }
            ValueType::String => {
                let s = val.coerce_to_string()?.into_utf8()?;
                DirectSqlParam::Text(s)
            }
            other => {
                return Err(napi::Error::from_reason(format!(
                    "unsupported SQL parameter type at index {idx}: {other:?}"
                )));
            }
        };
        out.push(param);
    }
    Ok(out)
}

fn convert_js_params_to_sql_values(params: Option<Vec<JsUnknown>>) -> napi::Result<Vec<SqlValue>> {
    let Some(values) = params else {
        return Ok(Vec::new());
    };
    if values.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(values.len());
    for (idx, val) in values.into_iter().enumerate() {
        let param = match val.get_type()? {
            ValueType::Null | ValueType::Undefined => SqlValue::Null,
            ValueType::Boolean => {
                let b = val.coerce_to_bool()?.get_value()?;
                SqlValue::Boolean(b)
            }
            ValueType::Number => {
                let f = val.coerce_to_number()?.get_double()?;
                match js_number_to_int_or_real(f, idx)? {
                    Ok(i) => SqlValue::Integer(i),
                    Err(real) => SqlValue::Real(real),
                }
            }
            ValueType::String => {
                let s = val.coerce_to_string()?.into_utf8()?.into_owned()?;
                SqlValue::Text(s)
            }
            other => {
                return Err(napi::Error::from_reason(format!(
                    "unsupported SQL parameter type at index {idx}: {other:?}"
                )));
            }
        };
        out.push(param);
    }
    Ok(out)
}

fn convert_js_params_to_json_values(
    env: &Env,
    params: Option<Vec<JsUnknown>>,
) -> napi::Result<Vec<serde_json::Value>> {
    let Some(values) = params else {
        return Ok(Vec::new());
    };
    if values.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(values.len());
    for (idx, val) in values.into_iter().enumerate() {
        let param = match val.get_type()? {
            ValueType::Null | ValueType::Undefined => serde_json::Value::Null,
            ValueType::Boolean => {
                let b = val.coerce_to_bool()?.get_value()?;
                serde_json::Value::Bool(b)
            }
            ValueType::Number => {
                let f = val.coerce_to_number()?.get_double()?;
                match js_number_to_int_or_real(f, idx)? {
                    Ok(i) => serde_json::Value::Number(i.into()),
                    Err(real) => serde_json::Number::from_f64(real)
                        .map(serde_json::Value::Number)
                        .ok_or_else(|| {
                            napi::Error::from_reason(format!(
                                "unsupported non-finite numeric SQL parameter at index {idx}: {real}"
                            ))
                        })?,
                }
            }
            ValueType::String => {
                let s = val.coerce_to_string()?.into_utf8()?.into_owned()?;
                serde_json::Value::String(s)
            }
            ValueType::Object => env.from_js_value(val)?,
            other => {
                return Err(napi::Error::from_reason(format!(
                    "unsupported SQL parameter type at index {idx}: {other:?}"
                )));
            }
        };
        out.push(param);
    }
    Ok(out)
}

fn convert_js_param_rows_to_json_values(
    env: &Env,
    param_rows: Vec<Vec<JsUnknown>>,
) -> napi::Result<Vec<Vec<serde_json::Value>>> {
    let mut out = Vec::with_capacity(param_rows.len());
    for row in param_rows {
        out.push(convert_js_params_to_json_values(env, Some(row))?);
    }
    Ok(out)
}

#[inline]
fn set_sqlite_value_property(
    env: &Env,
    obj: &mut JsObject,
    js_key: JsString,
    val_ref: ValueRef<'_>,
    js_null: JsNull,
) -> napi::Result<()> {
    match val_ref {
        ValueRef::Null => obj.set_property(js_key, js_null),
        ValueRef::Integer(i) => {
            let num = if let Ok(i32_val) = i32::try_from(i) {
                env.create_int32(i32_val)?
            } else {
                env.create_int64(i)?
            };
            obj.set_property(js_key, num)
        }
        ValueRef::Real(f) => {
            if f.is_finite() {
                obj.set_property(js_key, env.create_double(f)?)
            } else {
                obj.set_property(js_key, js_null)
            }
        }
        ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
            Ok(s) => obj.set_property(js_key, env.create_string(s)?),
            Err(_) => {
                let lossy = String::from_utf8_lossy(bytes);
                obj.set_property(js_key, env.create_string(&lossy)?)
            }
        },
        ValueRef::Blob(bytes) => {
            let b64 = base64_encode(bytes);
            obj.set_property(js_key, env.create_string_from_std(b64)?)
        }
    }
}

/// Materializes a [`RawQueryResult`] directly into `{ columnNames: string[], rows: unknown[][] }`.
fn raw_query_result_to_js(env: &Env, res: &RawQueryResult) -> napi::Result<JsObject> {
    let mut obj = env.create_object()?;
    let mut col_arr = env.create_array_with_length(res.column_names.len())?;
    for (idx, name) in res.column_names.iter().enumerate() {
        let i = u32::try_from(idx).map_err(|_| {
            napi::Error::from_reason("column list exceeds maximum JS array length")
        })?;
        col_arr.set_element(i, env.create_string(name)?)?;
    }
    obj.set_named_property("columnNames", col_arr)?;

    let js_null = env.get_null()?;
    let js_true = env.get_boolean(true)?;
    let js_false = env.get_boolean(false)?;

    let mut rows_arr = env.create_array_with_length(res.rows.len())?;
    for (row_idx, row) in res.rows.iter().enumerate() {
        let r_idx = u32::try_from(row_idx).map_err(|_| {
            napi::Error::from_reason("query result exceeds maximum JS array length")
        })?;
        let mut js_row = env.create_array_with_length(row.len())?;
        for (col_idx, val) in row.iter().enumerate() {
            let c_idx = u32::try_from(col_idx).map_err(|_| {
                napi::Error::from_reason("row width exceeds maximum JS array length")
            })?;
            set_json_value_element(env, &mut js_row, c_idx, val, js_null, js_true, js_false)?;
        }
        rows_arr.set_element(r_idx, js_row)?;
    }
    obj.set_named_property("rows", rows_arr)?;

    Ok(obj)
}

#[inline]
fn set_json_value_element(
    env: &Env,
    arr: &mut JsObject,
    idx: u32,
    value: &serde_json::Value,
    js_null: JsNull,
    js_true: JsBoolean,
    js_false: JsBoolean,
) -> napi::Result<()> {
    match value {
        serde_json::Value::Null => arr.set_element(idx, js_null),
        serde_json::Value::Bool(b) => arr.set_element(idx, if *b { js_true } else { js_false }),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                let num = if let Ok(i32_val) = i32::try_from(i) {
                    env.create_int32(i32_val)?
                } else {
                    env.create_int64(i)?
                };
                arr.set_element(idx, num)
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    arr.set_element(idx, env.create_double(f)?)
                } else {
                    arr.set_element(idx, js_null)
                }
            } else {
                arr.set_element(idx, js_null)
            }
        }
        serde_json::Value::String(s) => arr.set_element(idx, env.create_string(s)?),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            let js_val = env.to_js_value(value)?;
            arr.set_element(idx, js_val)
        }
    }
}

/// Materializes `Vec<RowMap>` directly into a V8 `Array` of plain objects without
/// intermediate `serde_json::to_value(rows)` cloning and with reused V8 `JsString` keys.
fn rows_to_js_array(env: &Env, rows: &[RowMap]) -> napi::Result<JsObject> {
    let mut arr = env.create_empty_array()?;
    if rows.is_empty() {
        return Ok(arr);
    }

    let js_null = env.get_null()?;
    let js_true = env.get_boolean(true)?;
    let js_false = env.get_boolean(false)?;

    let template_keys: Vec<(&str, JsString)> = rows[0]
        .keys()
        .map(|k| Ok((k.as_str(), env.create_string(k)?)))
        .collect::<napi::Result<Vec<_>>>()?;

    for (row_idx, row) in rows.iter().enumerate() {
        let idx = u32::try_from(row_idx).map_err(|_| {
            napi::Error::from_reason("query result exceeds maximum JS array length")
        })?;
        let mut obj = env.create_object()?;
        if row.len() == template_keys.len() {
            for ((k, v), &(tmpl_name, tmpl_js_key)) in row.iter().zip(template_keys.iter()) {
                let js_key = if k.as_str() == tmpl_name {
                    tmpl_js_key
                } else {
                    env.create_string(k)?
                };
                set_json_value_property(env, &mut obj, js_key, v, js_null, js_true, js_false)?;
            }
        } else {
            for (k, v) in row {
                let js_key = env.create_string(k)?;
                set_json_value_property(env, &mut obj, js_key, v, js_null, js_true, js_false)?;
            }
        }
        arr.set_element(idx, obj)?;
    }

    Ok(arr)
}

#[inline]
fn set_json_value_property(
    env: &Env,
    obj: &mut JsObject,
    js_key: JsString,
    value: &serde_json::Value,
    js_null: JsNull,
    js_true: JsBoolean,
    js_false: JsBoolean,
) -> napi::Result<()> {
    match value {
        serde_json::Value::Null => obj.set_property(js_key, js_null),
        serde_json::Value::Bool(b) => obj.set_property(js_key, if *b { js_true } else { js_false }),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                let num = if let Ok(i32_val) = i32::try_from(i) {
                    env.create_int32(i32_val)?
                } else {
                    env.create_int64(i)?
                };
                obj.set_property(js_key, num)
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    obj.set_property(js_key, env.create_double(f)?)
                } else {
                    obj.set_property(js_key, js_null)
                }
            } else {
                obj.set_property(js_key, js_null)
            }
        }
        serde_json::Value::String(s) => obj.set_property(js_key, env.create_string(s)?),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            let js_val = env.to_js_value(value)?;
            obj.set_property(js_key, js_val)
        }
    }
}

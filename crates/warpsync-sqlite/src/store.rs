use crate::codec::{
    json_to_sql_output, sqlite_to_json_typed, sqlite_to_raw_json, write_sqlite_val_as_json,
    SqlValue,
};
use crate::error::SqliteError;
use crate::schema::{
    apply_schema_sliced, create_index_sql, ColumnDef, ColumnType, SchemaDef, SchemaDiffReport,
    TableDef,
};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::types::{Null, ToSqlOutput, Value as RusqliteValue, ValueRef};
use rusqlite::{
    params, params_from_iter, Connection, OpenFlags, OptionalExtension, Statement, Transaction,
    TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use warpsync_protocol::{
    CommittedTx, Cursor, RequestId, RowKey, RowMap, RowOp, ServerFrame, SliceId, SliceSubscription,
    SnapshotPosition,
};

const PREPARED_STMT_CACHE_CAPACITY: usize = 256;
const VALIDATED_LOCAL_DML_CACHE_CAPACITY: usize = 256;
const COLD_INDEX_DROP_THRESHOLD: usize = 1_000;

const SQL_SELECT_ACTIVE_SLICES: &str = "SELECT slice FROM _sync_active_slices";
const SQL_SELECT_ALL_CURSORS: &str = "SELECT slice, cursor FROM _sync_cursors";
const SQL_UPSERT_CURSOR: &str = "INSERT INTO _sync_cursors (slice, cursor, updated_at) VALUES (?1, ?2, ?3)
     ON CONFLICT(slice) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at";
const SQL_INSERT_SLICE_ROW: &str = "INSERT OR IGNORE INTO _sync_slice_rows (slice, table_name, row_id)
     VALUES (?1, ?2, ?3)";
const SQL_DELETE_SLICE_ROW: &str = "DELETE FROM _sync_slice_rows
     WHERE slice = ?1 AND table_name = ?2 AND row_id = ?3";
const SQL_STILL_OWNED: &str =
    "SELECT 1 FROM _sync_slice_rows WHERE table_name = ?1 AND row_id = ?2 LIMIT 1";
const SQL_SELECT_OWNERS: &str =
    "SELECT slice FROM _sync_slice_rows WHERE table_name = ?1 AND row_id = ?2";
const SQL_SELECT_SLICE_ROWS: &str =
    "SELECT table_name, row_id FROM _sync_slice_rows WHERE slice = ?1";
const SQL_DELETE_SLICE_ROWS_ALL: &str = "DELETE FROM _sync_slice_rows WHERE slice = ?1";
const SQL_PENDING_INSERT: &str = "INSERT INTO _sync_pending
     (request_id, slice, ops_json, created_at, payload_json, before_json)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
const SQL_PENDING_MARK_ACKED: &str = "UPDATE _sync_pending SET acked = 1 WHERE request_id = ?1";
const SQL_PENDING_DELETE_BY_REQ: &str = "DELETE FROM _sync_pending WHERE request_id = ?1";
const SQL_PENDING_DELETE_BY_SLICE_REQ: &str =
    "DELETE FROM _sync_pending WHERE slice = ?1 AND request_id = ?2";
const SQL_PENDING_SELECT_ALL_ORDERED: &str = "SELECT seq, request_id, slice, ops_json, created_at,
     payload_json, before_json, acked FROM _sync_pending ORDER BY seq ASC";
const SQL_PENDING_DELETE_BY_SLICE: &str = "DELETE FROM _sync_pending WHERE slice = ?1";
const SQL_BACKUP_INSERT: &str =
    "INSERT INTO _sync_base_backup (table_name, row_id, row_json) VALUES (?1, ?2, ?3)";
const SQL_BACKUP_SELECT_ALL: &str = "SELECT table_name, row_id, row_json FROM _sync_base_backup";
const SQL_BACKUP_DELETE_ALL: &str = "DELETE FROM _sync_base_backup";

const SQL_CHANNEL_CACHE_SELECT: &str =
    "SELECT generation, state FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_CACHE_SELECT_RECORD: &str =
    "SELECT generation, seq, used_at, state FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_CACHE_SELECT_USED_AT: &str =
    "SELECT used_at FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_CACHE_SELECT_VERSION: &str =
    "SELECT generation, seq, bytes FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_CACHE_SELECT_VERSION_WITH_SLICE: &str =
    "SELECT c.generation, c.seq, c.bytes, s.slice IS NOT NULL
     FROM __warpsync_channel_cache c
     LEFT JOIN __warpsync_channel_slices s
         ON s.channel = c.channel AND s.slice = ?2
     WHERE c.channel = ?1";
const SQL_CHANNEL_CACHE_TOUCH: &str =
    "UPDATE __warpsync_channel_cache SET used_at = ?1 WHERE channel = ?2";
const SQL_CHANNEL_CACHE_UPSERT_PRESERVE_SEQ: &str =
    "INSERT INTO __warpsync_channel_cache (channel, generation, seq, bytes, used_at, state)
     VALUES (?1, ?2, 0, ?3, ?4, ?5)
     ON CONFLICT(channel) DO UPDATE SET
         seq = CASE WHEN __warpsync_channel_cache.generation = excluded.generation
                    THEN __warpsync_channel_cache.seq
                    ELSE 0
               END,
         generation = excluded.generation,
         bytes = excluded.bytes,
         used_at = excluded.used_at,
         state = excluded.state";
const SQL_CHANNEL_CACHE_UPSERT_SYNCED: &str =
    "INSERT INTO __warpsync_channel_cache (channel, generation, seq, bytes, used_at, state)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
     ON CONFLICT(channel) DO UPDATE SET
         generation = excluded.generation,
         seq = excluded.seq,
         bytes = excluded.bytes,
         used_at = excluded.used_at,
         state = excluded.state";
const SQL_CHANNEL_CACHE_DELETE: &str =
    "DELETE FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_CACHE_CLEAR: &str = "DELETE FROM __warpsync_channel_cache";
const SQL_CHANNEL_SLICES_INSERT_EXISTING: &str =
    "INSERT OR IGNORE INTO __warpsync_channel_slices (channel, slice)
     SELECT ?1, ?2 FROM __warpsync_channel_cache WHERE channel = ?1";
const SQL_CHANNEL_SLICES_INSERT: &str =
    "INSERT OR IGNORE INTO __warpsync_channel_slices (channel, slice) VALUES (?1, ?2)";
const SQL_CHANNEL_SLICES_DELETE_CHANNEL: &str =
    "DELETE FROM __warpsync_channel_slices WHERE channel = ?1";
const SQL_CHANNEL_SLICES_CLEAR: &str = "DELETE FROM __warpsync_channel_slices";
const SQL_CHANNEL_SLICES_SELECT_BY_SLICE: &str =
    "SELECT channel FROM __warpsync_channel_slices WHERE slice = ?1 ORDER BY channel ASC";
const SQL_CHANNEL_SLICES_DELETE_BY_SLICE: &str =
    "DELETE FROM __warpsync_channel_slices WHERE slice = ?1";
const SQL_CHANNEL_SLICES_HAS_ANY: &str =
    "SELECT 1 FROM __warpsync_channel_slices WHERE channel = ?1 LIMIT 1";
const SQL_CHANNEL_CACHE_TOTAL_BYTES: &str =
    "SELECT COALESCE(SUM(bytes), 0) FROM __warpsync_channel_cache";
const SQL_CHANNEL_CACHE_EVICT_CANDIDATES: &str =
    "SELECT channel, bytes FROM __warpsync_channel_cache
     WHERE channel != ?1
     ORDER BY used_at ASC, channel ASC";
const SQL_CHANNEL_CACHE_MAX_USED_AT: &str =
    "SELECT COALESCE(MAX(used_at), 0) FROM __warpsync_channel_cache";

/// Default byte budget for the SQLite-backed channel disk cache (128 MiB).
pub const DEFAULT_CHANNEL_CACHE_MAX_BYTES: u64 = 128 * 1024 * 1024;

/// A cached channel payload and its server history generation stored in `__warpsync_channel_cache`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelCacheEntry {
    pub generation: String,
    pub state: Vec<u8>,
}

/// Full cached channel record including the synced sequence watermark and monotonic `used_at`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelCacheRecord {
    pub generation: String,
    pub seq: i64,
    pub used_at: i64,
    pub state: Vec<u8>,
}

/// Outcome of a conditional synced channel cache write (`write_synced_channel_cache_checked`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncedChannelCacheWrite {
    /// Entry was written and tagged cleanly.
    Written,
    /// Skipped because caching is disabled (`channel_cache_max_bytes == 0`) or entry exceeds budget.
    Skipped,
    /// Row's `used_at` changed since the caller read it (e.g. concurrent local `write_channel_cache`);
    /// caller should re-read and re-merge rather than clobbering newer local edits.
    Conflict,
}

/// Compact version metadata for a cached channel without loading its binary payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelCacheVersion {
    pub generation: String,
    pub seq: i64,
    pub bytes: u64,
}

/// Compact raw SQLite cell value used for zero-allocation reactive query diffing.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RawCell {
    Null,
    Integer(i64),
    Real(u64),
    Text(Box<[u8]>),
    Blob(Box<[u8]>),
}

impl RawCell {
    #[inline]
    fn matches_ref(&self, val: ValueRef<'_>) -> bool {
        match (self, val) {
            (RawCell::Null, ValueRef::Null) => true,
            (RawCell::Integer(a), ValueRef::Integer(b)) => *a == b,
            (RawCell::Real(a), ValueRef::Real(b)) => *a == b.to_bits(),
            (RawCell::Text(a), ValueRef::Text(b)) => a.as_ref() == b,
            (RawCell::Blob(a), ValueRef::Blob(b)) => a.as_ref() == b,
            _ => false,
        }
    }

    #[inline]
    fn from_ref(val: ValueRef<'_>) -> Self {
        match val {
            ValueRef::Null => RawCell::Null,
            ValueRef::Integer(i) => RawCell::Integer(i),
            ValueRef::Real(f) => RawCell::Real(f.to_bits()),
            ValueRef::Text(b) => RawCell::Text(b.into()),
            ValueRef::Blob(b) => RawCell::Blob(b.into()),
        }
    }

    #[inline]
    fn as_value_ref(&self) -> ValueRef<'_> {
        match self {
            RawCell::Null => ValueRef::Null,
            RawCell::Integer(i) => ValueRef::Integer(*i),
            RawCell::Real(bits) => ValueRef::Real(f64::from_bits(*bits)),
            RawCell::Text(b) => ValueRef::Text(b.as_ref()),
            RawCell::Blob(b) => ValueRef::Blob(b.as_ref()),
        }
    }
}

/// Result of applying a frame or optimistic mutation to `SqliteClientStore`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ApplyOutcome {
    /// Synced table names whose visible rows may have changed.
    pub dirty_tables: BTreeSet<String>,
    /// Whether any durable store state changed.
    pub changed: bool,
    /// Client request IDs confirmed as committed into local SQLite by this frame or batch
    /// (from incoming `Tx.request_id` or `SnapshotEnd.settled_request_ids`).
    pub settled_request_ids: Vec<RequestId>,
}

/// Result of executing a local SQL statement or batch against co-located non-synced tables.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LocalWriteResult {
    /// Number of rows affected by DML statements.
    pub rows_affected: usize,
    /// Local table names written to or altered by the statement(s).
    pub touched_tables: BTreeSet<String>,
}

/// Positional column-oriented result of a raw SQL query (`query_raw`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawQueryResult {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<JsonValue>>,
}

/// Opens a read-only SQLite connection configured for concurrent WAL reads (used by read pools).
pub fn open_readonly_connection(path: impl AsRef<Path>) -> Result<Connection, SqliteError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.set_prepared_statement_cache_capacity(PREPARED_STMT_CACHE_CAPACITY);
    conn.busy_timeout(Duration::from_millis(10_000))?;
    conn.execute_batch(
        "PRAGMA temp_store = MEMORY;
         PRAGMA cache_size = -16384;",
    )?;
    Ok(conn)
}

/// Executes a SQL query on an arbitrary `rusqlite::Connection` using JSON bind parameters
/// and returns each row as a `RowMap` (column name -> raw SQLite JSON scalar).
pub fn query_rows_on_conn(
    conn: &Connection,
    sql: &str,
    params: &[JsonValue],
) -> Result<Vec<RowMap>, SqliteError> {
    let converted: Vec<ToSqlOutput<'_>> = params
        .iter()
        .map(json_param_to_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let mut stmt = conn.prepare_cached(sql)?;
    let col_names: Vec<String> = stmt
        .columns()
        .into_iter()
        .map(|c| c.name().to_string())
        .collect();

    let mut rows_out = Vec::with_capacity(16);
    let mut rows = stmt.query(params_from_iter(converted.iter()))?;
    while let Some(row) = rows.next()? {
        let mut map = RowMap::new();
        for (idx, name) in col_names.iter().enumerate() {
            let val_ref = row.get_ref(idx)?;
            map.insert(name.clone(), sqlite_to_raw_json(val_ref));
        }
        rows_out.push(map);
    }
    Ok(rows_out)
}

/// Executes a SQL query on an arbitrary `rusqlite::Connection` using `SqlValue` parameters
/// and returns each row as a `RowMap` (column name -> raw SQLite JSON scalar).
pub fn query_rows_sql_on_conn(
    conn: &Connection,
    sql: &str,
    params: &[SqlValue],
) -> Result<Vec<RowMap>, SqliteError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let col_names: Vec<String> = stmt
        .columns()
        .into_iter()
        .map(|c| c.name().to_string())
        .collect();

    let mut rows_out = Vec::with_capacity(16);
    let mut rows = stmt.query(params_from_iter(params.iter()))?;
    while let Some(row) = rows.next()? {
        let mut map = RowMap::new();
        for (idx, name) in col_names.iter().enumerate() {
            let val_ref = row.get_ref(idx)?;
            map.insert(name.clone(), sqlite_to_raw_json(val_ref));
        }
        rows_out.push(map);
    }
    Ok(rows_out)
}

/// Executes a SQL query on an arbitrary `rusqlite::Connection` using JSON bind parameters
/// and returns column names + positional raw SQLite JSON scalar row arrays.
pub fn query_raw_on_conn(
    conn: &Connection,
    sql: &str,
    params: &[JsonValue],
) -> Result<RawQueryResult, SqliteError> {
    let converted: Vec<ToSqlOutput<'_>> = params
        .iter()
        .map(json_param_to_sql)
        .collect::<Result<Vec<_>, _>>()?;
    let mut stmt = conn.prepare_cached(sql)?;
    let col_count = stmt.column_count();
    let mut column_names = Vec::with_capacity(col_count);
    for col in stmt.columns() {
        column_names.push(col.name().to_string());
    }

    let mut rows_out = Vec::with_capacity(16);
    let mut rows = stmt.query(params_from_iter(converted.iter()))?;
    while let Some(row) = rows.next()? {
        let mut vals = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            let val_ref = row.get_ref(idx)?;
            vals.push(sqlite_to_raw_json(val_ref));
        }
        rows_out.push(vals);
    }
    Ok(RawQueryResult {
        column_names,
        rows: rows_out,
    })
}

/// Reads a cached channel entry on an arbitrary `rusqlite::Connection` (including read-only WAL
/// read-pool connections) without touching `used_at`.
pub fn read_channel_cache_on_conn(
    conn: &Connection,
    channel: &str,
) -> Result<Option<ChannelCacheEntry>, SqliteError> {
    let mut stmt = conn.prepare_cached(SQL_CHANNEL_CACHE_SELECT)?;
    let entry = stmt
        .query_row(params![channel], |row| {
            Ok(ChannelCacheEntry {
                generation: row.get(0)?,
                state: row.get(1)?,
            })
        })
        .optional()?;
    Ok(entry)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyMode {
    /// `RowMap` keys are canonical local SQLite column names (`col.name`).
    Local,
    /// `RowMap` keys are wire / source column names (`col.source_name()`).
    Source,
}

#[derive(Debug, Default)]
struct StagingSnapshot {
    cursor: Cursor,
    tables: HashMap<String, Vec<(String, RowMap)>>,
}

struct PendingEntry {
    seq: i64,
    slice: String,
    ops: Vec<RowOp>,
    created_at_ms: i64,
    payload: Option<JsonValue>,
    before: Option<Vec<Option<RowMap>>>,
    acked: bool,
}

impl PendingEntry {
    fn to_public(&self, request_id: &str) -> PendingMutation {
        PendingMutation {
            request_id: RequestId::new(request_id),
            slice: SliceId::new(self.slice.clone()),
            ops: self.ops.clone(),
            payload: self.payload.clone(),
            created_at_ms: self.created_at_ms,
            acked: self.acked,
            before: self.before.clone(),
        }
    }
}

/// A locally applied mutation the server has not confirmed yet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingMutation {
    pub request_id: RequestId,
    pub slice: SliceId,
    /// The predicted row changes, as applied locally.
    pub ops: Vec<RowOp>,
    /// Whatever the app attached when it made the mutation, returned untouched. Usually what
    /// the app needs to send the real write: an endpoint and a body.
    pub payload: Option<JsonValue>,
    /// When the mutation was made, by this device's clock.
    pub created_at_ms: i64,
    /// The app's sender reported the write as accepted. The mutation stays pending until the
    /// commit carrying its request ID syncs back.
    pub acked: bool,
    /// One entry per op: the values the user saw, just before the mutation, for the fields
    /// that op changes (`None` when the row did not exist). For a delete it is the whole row.
    ///
    /// `None` as a whole when the slice was not active locally, so nothing was visible.
    pub before: Option<Vec<Option<RowMap>>>,
}

/// A pending mutation that is ready to be sent to the app's server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutgoingMutation {
    #[serde(flatten)]
    pub mutation: PendingMutation,
    /// Same shape as [`PendingMutation::before`], read now from the server's copy of each row.
    /// It differs from `before` when someone else changed those fields in the meantime.
    ///
    /// `None` when an earlier pending mutation touches one of the same rows: the server's
    /// copy does not yet include that earlier edit, so comparing would mislead.
    pub current: Option<Vec<Option<RowMap>>>,
}

enum BackupEntry {
    Missing,
    /// Raw column values in `TableStmtCache::upsert_sql` parameter order (`[id, data_cols...]`).
    RawRow(Vec<RusqliteValue>),
    /// Deserialized JSON row loaded from disk on crash recovery or after additive schema changes.
    JsonRow(RowMap),
}

type BackupMap = HashMap<String, HashMap<String, BackupEntry>>;

struct TableStmtCache {
    name: String,
    includes_id: bool,
    has_col_aliases: bool,
    /// Sorted lexicographically by `col.name` to match canonical local `RowMap` (`BTreeMap`) iteration order.
    data_cols: Vec<ColumnDef>,
    /// Indices into `data_cols` sorted lexicographically by `col.source_name()` for zero-allocation wire merges.
    source_order: Vec<usize>,
    /// Maps wire `source_name` -> local `col.name` for aliased columns.
    source_to_local_col: HashMap<String, String>,
    json_col_slot: Vec<usize>,
    json_col_count: usize,
    upsert_sql: String,
    select_row_sql: String,
    select_all_sql: String,
    delete_row_sql: String,
    exists_row_sql: String,
    has_any_rows_sql: String,
    insert_id_only_sql: String,
    bulk_own_sql: String,
    drop_index_sqls: Vec<String>,
    create_index_sqls: Vec<String>,
}

impl TableStmtCache {
    fn from_table(table: &TableDef) -> Self {
        let mut data_cols: Vec<ColumnDef> = table.data_columns().cloned().collect();
        data_cols.sort_by(|a, b| a.name.cmp(&b.name));
        let includes_id = table.includes_id_column();

        let has_col_aliases = data_cols.iter().any(|c| c.source_name() != c.name);
        let mut source_order: Vec<usize> = (0..data_cols.len()).collect();
        if has_col_aliases {
            source_order.sort_by(|&a, &b| {
                data_cols[a]
                    .source_name()
                    .cmp(data_cols[b].source_name())
            });
        }
        let mut source_to_local_col = HashMap::new();
        if has_col_aliases {
            for col in &data_cols {
                if col.source_name() != col.name {
                    source_to_local_col.insert(col.source_name().to_string(), col.name.clone());
                }
            }
        }

        let mut json_col_slot = Vec::with_capacity(data_cols.len());
        let mut json_col_count = 0usize;
        for col in &data_cols {
            if col.col_type == ColumnType::Json {
                json_col_slot.push(json_col_count);
                json_col_count += 1;
            } else {
                json_col_slot.push(0);
            }
        }

        let mut col_list = String::with_capacity(16 + data_cols.len() * 16);
        col_list.push_str("\"id\"");
        for col in &data_cols {
            let _ = write!(col_list, ", \"{}\"", col.name);
        }

        let mut placeholders = String::with_capacity(8 + data_cols.len() * 5);
        placeholders.push_str("?1");
        for idx in 2..=(data_cols.len() + 1) {
            let _ = write!(placeholders, ", ?{idx}");
        }

        let upsert_sql = format!(
            "INSERT OR REPLACE INTO \"{}\" ({col_list}) VALUES ({placeholders})",
            table.name
        );
        let select_all_sql = format!("SELECT {col_list} FROM \"{}\"", table.name);
        let select_row_sql = format!("SELECT {col_list} FROM \"{}\" WHERE \"id\" = ?1", table.name);
        let delete_row_sql = format!("DELETE FROM \"{}\" WHERE \"id\" = ?1", table.name);
        let exists_row_sql = format!("SELECT 1 FROM \"{}\" WHERE \"id\" = ?1", table.name);
        let has_any_rows_sql = format!("SELECT EXISTS(SELECT 1 FROM \"{}\")", table.name);
        let insert_id_only_sql = format!("INSERT INTO \"{}\" (\"id\") VALUES (?1)", table.name);
        let bulk_own_sql = format!(
            "INSERT OR IGNORE INTO _sync_slice_rows (slice, table_name, row_id) \
             SELECT ?1, ?2, \"id\" FROM \"{}\"",
            table.name
        );
        let drop_index_sqls = table
            .indexes
            .iter()
            .map(|idx| format!("DROP INDEX IF EXISTS \"{}\"", idx.name))
            .collect();
        let create_index_sqls = table
            .indexes
            .iter()
            .map(|idx| create_index_sql(&table.name, idx))
            .collect();

        Self {
            name: table.name.clone(),
            includes_id,
            has_col_aliases,
            data_cols,
            source_order,
            source_to_local_col,
            json_col_slot,
            json_col_count,
            upsert_sql,
            select_row_sql,
            select_all_sql,
            delete_row_sql,
            exists_row_sql,
            has_any_rows_sql,
            insert_id_only_sql,
            bulk_own_sql,
            drop_index_sqls,
            create_index_sqls,
        }
    }

    #[inline]
    fn has_local_data_col(&self, name: &str) -> bool {
        self.data_cols
            .binary_search_by(|c| c.name.as_str().cmp(name))
            .is_ok()
    }
}

fn build_table_stmt_cache(schema: &SchemaDef) -> (HashMap<String, TableStmtCache>, bool) {
    let mut map = HashMap::with_capacity(schema.tables.len());
    let mut has_any_aliases = false;
    for table in &schema.tables {
        let cache = TableStmtCache::from_table(table);
        if cache.has_col_aliases {
            has_any_aliases = true;
        }
        map.insert(table.name.clone(), cache);
    }
    (map, has_any_aliases)
}

fn normalize_optimistic_row(cache: &TableStmtCache, row: RowMap) -> RowMap {
    if !cache.has_col_aliases {
        return row;
    }
    let mut out = RowMap::new();
    let mut deferred_source: Vec<(String, JsonValue)> = Vec::new();
    for (k, v) in row {
        if k == "id" || cache.has_local_data_col(&k) {
            out.insert(k, v);
        } else if let Some(local_col) = cache.source_to_local_col.get(&k) {
            deferred_source.push((local_col.clone(), v));
        } else {
            out.insert(k, v);
        }
    }
    for (local_col, v) in deferred_source {
        out.entry(local_col).or_insert(v);
    }
    out
}

fn normalize_optimistic_op(table_stmts: &HashMap<String, TableStmtCache>, op: RowOp) -> RowOp {
    let Some(cache) = table_stmts.get(op.table()) else {
        return op;
    };
    if !cache.has_col_aliases {
        return op;
    }
    match op {
        RowOp::Upsert { table, id, row } => RowOp::Upsert {
            table,
            id,
            row: normalize_optimistic_row(cache, row),
        },
        RowOp::Patch { table, id, fields } => RowOp::Patch {
            table,
            id,
            fields: normalize_optimistic_row(cache, fields),
        },
        RowOp::Delete { .. } => op,
    }
}

/// Explicit state machine for local optimistic overlays on top of typed SQLite tables.
///
/// Enforces that `base_backup` exists only while pending mutations are active and `exact`
/// is only tracked for an active overlay.
enum OverlayState {
    /// No pending optimistic mutations; typed tables hold exact authoritative base rows.
    Clean,
    /// One or more pending optimistic mutations are persisted in `_sync_pending`.
    Active {
        pending: HashMap<String, PendingEntry>,
        base_backup: BackupMap,
        /// `true` iff live typed tables equal applying `pending` sequentially onto base with no
        /// un-rebased mutations (enables the zero-rewrite `identical_confirm` fast path).
        exact: bool,
    },
}

impl OverlayState {
    fn from_loaded(pending: HashMap<String, PendingEntry>, base_backup: BackupMap) -> Self {
        if pending.is_empty() {
            Self::Clean
        } else {
            Self::Active {
                pending,
                base_backup,
                exact: false,
            }
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Clean => 0,
            Self::Active { pending, .. } => pending.len(),
        }
    }

    #[inline]
    fn contains_request(&self, rid: &str) -> bool {
        match self {
            Self::Clean => false,
            Self::Active { pending, .. } => pending.contains_key(rid),
        }
    }

    #[inline]
    fn pending_map(&self) -> Option<&HashMap<String, PendingEntry>> {
        match self {
            Self::Clean => None,
            Self::Active { pending, .. } => Some(pending),
        }
    }

    #[inline]
    fn base_backup(&self) -> Option<&BackupMap> {
        match self {
            Self::Clean => None,
            Self::Active { base_backup, .. } if !base_backup.is_empty() => Some(base_backup),
            Self::Active { .. } => None,
        }
    }

    fn insert_pending(
        &mut self,
        rid: String,
        entry: PendingEntry,
        new_backups: Vec<(String, String, BackupEntry)>,
    ) {
        match self {
            Self::Clean => {
                let mut pending = HashMap::with_capacity(1);
                pending.insert(rid, entry);
                let mut base_backup = BackupMap::new();
                for (table_name, row_id, b) in new_backups {
                    base_backup
                        .entry(table_name)
                        .or_default()
                        .insert(row_id, b);
                }
                *self = Self::Active {
                    pending,
                    base_backup,
                    exact: true,
                };
            }
            Self::Active {
                pending,
                base_backup,
                ..
            } => {
                pending.insert(rid, entry);
                for (table_name, row_id, b) in new_backups {
                    base_backup
                        .entry(table_name)
                        .or_default()
                        .insert(row_id, b);
                }
            }
        }
    }

    fn finish_rebase<I, S>(&mut self, removed_rids: I, next_base_backup: BackupMap)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let became_empty = match self {
            Self::Clean => return,
            Self::Active {
                pending,
                base_backup,
                exact,
            } => {
                for rid in removed_rids {
                    pending.remove(rid.as_ref());
                }
                if pending.is_empty() {
                    true
                } else {
                    *base_backup = next_base_backup;
                    *exact = true;
                    false
                }
            }
        };
        if became_empty {
            *self = Self::Clean;
        }
    }

    fn mark_acked(&mut self, rid: &str) {
        if let Self::Active { pending, .. } = self {
            if let Some(entry) = pending.get_mut(rid) {
                entry.acked = true;
            }
        }
    }

    fn remove_without_rebase(&mut self, rid: &str) {
        let became_empty = match self {
            Self::Clean => return,
            Self::Active { pending, .. } => {
                pending.remove(rid);
                pending.is_empty()
            }
        };
        if became_empty {
            *self = Self::Clean;
        }
    }
}

/// Typed SQLite client replica store with copy-on-write atomic optimistic overlays.
///
/// In steady state (`OverlayState::Clean`), `_sync_base_backup` is empty and
/// typed tables hold exact authoritative base rows with zero read overhead.
///
/// While optimistic mutations are pending (`OverlayState::Active`), typed tables directly
/// reflect the merged optimistic view so all SQL queries (`WHERE`, `ORDER BY`, `JOIN`,
/// secondary indexes) immediately see optimistic writes, while `_sync_base_backup` preserves
/// the exact pre-overlay base rows for atomic rollback or rebase on server reconciliation.
pub struct SqliteClientStore {
    conn: Connection,
    schema: SchemaDef,
    protected_catalog: Arc<ProtectedCatalog>,
    authorizer_state: Arc<Mutex<AuthorizerState>>,
    validated_local_dml: HashMap<String, BTreeSet<String>>,
    table_stmts: HashMap<String, TableStmtCache>,
    has_any_aliases: bool,
    slice_tables: Option<BTreeMap<String, Vec<String>>>,
    staging: BTreeMap<SliceId, StagingSnapshot>,
    active_slices: HashSet<String>,
    cursors: HashMap<String, Cursor>,
    overlay: OverlayState,
    channel_cache_max_bytes: u64,
    last_cache_used_at: Cell<i64>,
    scratch_json_bufs: Vec<Vec<u8>>,
    scratch_backup_buf: Vec<u8>,
    scratch_sql_buf: String,
}

impl SqliteClientStore {
    /// Opens (or creates) a file-backed SQLite store in WAL mode and applies `schema`.
    pub fn open(path: impl AsRef<Path>, schema: SchemaDef) -> Result<Self, SqliteError> {
        Self::open_internal(path, schema, None)
    }

    /// Opens (or creates) a file-backed SQLite store in WAL mode and applies `schema` using
    /// `slice_tables` for sliced resync on breaking table rebuilds.
    pub fn open_with_slice_tables(
        path: impl AsRef<Path>,
        schema: SchemaDef,
        slice_tables: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, SqliteError> {
        Self::open_internal(path, schema, Some(slice_tables))
    }

    fn open_internal(
        path: impl AsRef<Path>,
        schema: SchemaDef,
        slice_tables: Option<BTreeMap<String, Vec<String>>>,
    ) -> Result<Self, SqliteError> {
        let conn = Connection::open(path)?;
        conn.set_prepared_statement_cache_capacity(PREPARED_STMT_CACHE_CAPACITY);
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 10000;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -65536;
             PRAGMA mmap_size = 268435456;
             PRAGMA secure_delete = FAST;",
        )?;
        apply_schema_sliced(&conn, &schema, slice_tables.as_ref())?;
        Self::from_initialized_conn(conn, schema, slice_tables)
    }

    /// Opens an in-memory SQLite store and applies `schema`.
    pub fn open_in_memory(schema: SchemaDef) -> Result<Self, SqliteError> {
        Self::open_in_memory_internal(schema, None)
    }

    /// Opens an in-memory SQLite store and applies `schema` using `slice_tables` for sliced
    /// resync on breaking table rebuilds.
    pub fn open_in_memory_with_slice_tables(
        schema: SchemaDef,
        slice_tables: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, SqliteError> {
        Self::open_in_memory_internal(schema, Some(slice_tables))
    }

    fn open_in_memory_internal(
        schema: SchemaDef,
        slice_tables: Option<BTreeMap<String, Vec<String>>>,
    ) -> Result<Self, SqliteError> {
        let conn = Connection::open_in_memory()?;
        conn.set_prepared_statement_cache_capacity(PREPARED_STMT_CACHE_CAPACITY);
        conn.execute_batch(
            "PRAGMA busy_timeout = 10000;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -65536;
             PRAGMA secure_delete = FAST;",
        )?;
        apply_schema_sliced(&conn, &schema, slice_tables.as_ref())?;
        Self::from_initialized_conn(conn, schema, slice_tables)
    }

    fn from_initialized_conn(
        conn: Connection,
        schema: SchemaDef,
        slice_tables: Option<BTreeMap<String, Vec<String>>>,
    ) -> Result<Self, SqliteError> {
        let protected_catalog = Arc::new(ProtectedCatalog::from_schema(&schema));
        let authorizer_state = Arc::new(Mutex::new(AuthorizerState::default()));
        let (table_stmts, has_any_aliases) = build_table_stmt_cache(&schema);
        let max_json_cols = table_stmts
            .values()
            .map(|c| c.json_col_count)
            .max()
            .unwrap_or(0);
        let (active_slices, cursors, pending_requests, base_backup) = load_state_from_db(&conn)?;
        let max_cache_used_at: i64 = conn.query_row(SQL_CHANNEL_CACHE_MAX_USED_AT, [], |row| {
            row.get(0)
        })?;
        let overlay = OverlayState::from_loaded(pending_requests, base_backup);
        Ok(Self {
            conn,
            schema,
            protected_catalog,
            authorizer_state,
            validated_local_dml: HashMap::new(),
            table_stmts,
            has_any_aliases,
            slice_tables,
            staging: BTreeMap::new(),
            active_slices,
            cursors,
            overlay,
            channel_cache_max_bytes: DEFAULT_CHANNEL_CACHE_MAX_BYTES,
            last_cache_used_at: Cell::new(max_cache_used_at),
            scratch_json_bufs: (0..max_json_cols)
                .map(|_| Vec::with_capacity(256))
                .collect(),
            scratch_backup_buf: Vec::with_capacity(256),
            scratch_sql_buf: String::with_capacity(128),
        })
    }

    /// Configures (or clears) the slice-to-table ownership map used by [`Self::apply_schema`].
    pub fn set_slice_tables(&mut self, slice_tables: Option<BTreeMap<String, Vec<String>>>) {
        self.slice_tables = slice_tables;
    }

    /// Applies an updated declarative schema to this store (using any configured `slice_tables`).
    pub fn apply_schema(&mut self, schema: SchemaDef) -> Result<SchemaDiffReport, SqliteError> {
        let slice_tables = self.slice_tables.clone();
        self.apply_schema_sliced(schema, slice_tables.as_ref())
    }

    /// Applies an updated declarative schema to this store with an explicit optional `slice_tables`
    /// ownership map for sliced resync on breaking table rebuilds.
    pub fn apply_schema_sliced(
        &mut self,
        schema: SchemaDef,
        slice_tables: Option<&BTreeMap<String, Vec<String>>>,
    ) -> Result<SchemaDiffReport, SqliteError> {
        let report = apply_schema_sliced(&self.conn, &schema, slice_tables)?;
        self.validated_local_dml.clear();
        if !report.is_empty() {
            self.conn.flush_prepared_statement_cache();
        }
        let protected_catalog = Arc::new(ProtectedCatalog::from_schema(&schema));
        let (table_stmts, has_any_aliases) = build_table_stmt_cache(&schema);
        self.protected_catalog = protected_catalog;
        self.table_stmts = table_stmts;
        self.has_any_aliases = has_any_aliases;
        let max_json_cols = self
            .table_stmts
            .values()
            .map(|c| c.json_col_count)
            .max()
            .unwrap_or(0);
        if self.scratch_json_bufs.len() < max_json_cols {
            self.scratch_json_bufs
                .resize_with(max_json_cols, || Vec::with_capacity(256));
        }
        self.schema = schema;
        if report.resync_triggered {
            if slice_tables.is_some() {
                let mut stmt = self.conn.prepare_cached("SELECT slice FROM _sync_needs_resync")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                for r in rows {
                    self.staging.remove(&SliceId::new(r?));
                }
            } else {
                self.staging.clear();
            }
        }
        let was_exact = matches!(self.overlay, OverlayState::Active { exact: true, .. });
        let (active_slices, cursors, pending_requests, base_backup) =
            load_state_from_db(&self.conn)?;
        self.active_slices = active_slices;
        self.cursors = cursors;
        self.overlay = if pending_requests.is_empty() {
            OverlayState::Clean
        } else {
            OverlayState::Active {
                pending: pending_requests,
                base_backup,
                exact: report.is_empty() && was_exact,
            }
        };
        Ok(report)
    }

    /// Returns the currently active declarative schema.
    pub fn schema(&self) -> &SchemaDef {
        &self.schema
    }

    /// Escape hatch for custom read-only SQL against the underlying SQLite connection.
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Enqueues a Zero-style optimistic mutation atomically, with no payload.
    ///
    /// See [`Self::mutate`].
    pub fn mutate_optimistic(
        &mut self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
    ) -> Result<ApplyOutcome, SqliteError> {
        self.mutate(request_id, slice, ops, None)
    }

    /// Enqueues an optimistic mutation atomically.
    ///
    /// Persists the mutation in `_sync_pending` with its `payload` and, if `slice` is currently
    /// active, immediately overlays `ops` onto the typed tables while backing up pre-overlay
    /// base rows into `_sync_base_backup`. The values the ops replace are saved with it, so a
    /// sender can later tell the server what the user was looking at.
    pub fn mutate(
        &mut self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
        payload: Option<JsonValue>,
    ) -> Result<ApplyOutcome, SqliteError> {
        if self.overlay.contains_request(&request_id.0) {
            return Err(SqliteError::DuplicateRequestId(request_id.0));
        }

        let ops: Vec<RowOp> = if self.has_any_aliases {
            ops.into_iter()
                .map(|op| normalize_optimistic_op(&self.table_stmts, op))
                .collect()
        } else {
            ops
        };

        let ops_json = serde_json::to_string(&ops)?;
        let payload_json = payload.as_ref().map(serde_json::to_string).transpose()?;
        let now = now_ms();
        let slice_active = self.active_slices.contains(&slice.0);

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // What the user is looking at right now, before any of `ops` is applied.
        let before: Option<Vec<Option<RowMap>>> = if slice_active {
            let mut seen = Vec::with_capacity(ops.len());
            for op in &ops {
                let row = match self.table_stmts.get(op.table()) {
                    Some(cache) => read_row_local(&tx, cache, op.id())?,
                    None => None,
                };
                seen.push(row.map(|row| project_onto_op(row, op)));
            }
            Some(seen)
        } else {
            None
        };
        let before_json = before.as_ref().map(serde_json::to_string).transpose()?;

        {
            let mut insert_stmt = tx.prepare_cached(SQL_PENDING_INSERT)?;
            insert_stmt.execute(params![
                &request_id.0,
                &slice.0,
                &ops_json,
                now,
                &payload_json,
                &before_json
            ])?;
        }
        let seq = tx.last_insert_rowid();

        let mut new_backups: Vec<(String, String, BackupEntry)> = Vec::new();
        let mut dirty_tables = BTreeSet::new();
        if slice_active {
            for op in &ops {
                if let Some(cache) = self.table_stmts.get(op.table()) {
                    let already_backed_up = self
                        .overlay
                        .base_backup()
                        .and_then(|b| b.get(&cache.name))
                        .is_some_and(|m| m.contains_key(op.id()))
                        || new_backups
                            .iter()
                            .any(|(t, i, _)| t == &cache.name && i == op.id());
                    if !already_backed_up {
                        let entry =
                            backup_row_to_db(&tx, cache, op.id(), &mut self.scratch_backup_buf)?;
                        new_backups.push((cache.name.clone(), op.id().to_string(), entry));
                    }
                    apply_row_op(
                        &tx,
                        cache,
                        op,
                        KeyMode::Local,
                        &mut self.scratch_json_bufs,
                        &mut self.scratch_sql_buf,
                    )?;
                    dirty_tables.insert(cache.name.clone());
                }
            }
        }

        tx.commit()?;
        self.overlay.insert_pending(
            request_id.0,
            PendingEntry {
                seq,
                slice: slice.0,
                ops,
                created_at_ms: now,
                payload,
                before,
                acked: false,
            },
            new_backups,
        );
        Ok(ApplyOutcome {
            dirty_tables,
            changed: true,
            settled_request_ids: Vec::new(),
        })
    }

    /// Every pending mutation, oldest first.
    pub fn pending_mutations(&self) -> Vec<PendingMutation> {
        let Some(pending) = self.overlay.pending_map() else {
            return Vec::new();
        };
        let mut entries: Vec<(&String, &PendingEntry)> = pending.iter().collect();
        entries.sort_unstable_by_key(|(_, e)| e.seq);
        entries
            .into_iter()
            .map(|(rid, entry)| entry.to_public(rid))
            .collect()
    }

    /// The oldest mutation that has not been acknowledged and whose slice is in `synced`,
    /// or `None` when there is nothing to send.
    ///
    /// Mutations go out in the order they were made. One whose slice is not caught up is
    /// skipped, so a slice that is offline or revoked never holds back the others.
    pub fn next_sendable(
        &self,
        synced: &[SliceId],
    ) -> Result<Option<OutgoingMutation>, SqliteError> {
        let Some(pending) = self.overlay.pending_map() else {
            return Ok(None);
        };
        let next = pending
            .iter()
            .filter(|(_, e)| {
                !e.acked
                    && self.active_slices.contains(&e.slice)
                    && synced.iter().any(|s| s.0 == e.slice)
            })
            .min_by_key(|(_, e)| e.seq);
        let Some((rid, entry)) = next else {
            return Ok(None);
        };
        let current = self.server_rows_for(entry, pending)?;
        Ok(Some(OutgoingMutation {
            mutation: entry.to_public(rid),
            current,
        }))
    }

    /// Records that the app's sender got the write accepted. Returns `false` when the mutation
    /// is no longer pending (already settled, rejected, or dropped with its slice).
    pub fn ack_mutation(&mut self, request_id: &RequestId) -> Result<bool, SqliteError> {
        if !self.overlay.contains_request(&request_id.0) {
            return Ok(false);
        }
        self.conn
            .prepare_cached(SQL_PENDING_MARK_ACKED)?
            .execute(params![&request_id.0])?;
        self.overlay.mark_acked(&request_id.0);
        Ok(true)
    }

    /// The server's copy of the fields each op of `entry` changes: the rows as they would be
    /// with no pending mutation applied. `None` when an earlier pending mutation touches one of
    /// the same rows, because the server's copy cannot include that edit yet.
    fn server_rows_for(
        &self,
        entry: &PendingEntry,
        pending: &HashMap<String, PendingEntry>,
    ) -> Result<Option<Vec<Option<RowMap>>>, SqliteError> {
        let touched_earlier = pending.values().any(|other| {
            other.seq < entry.seq
                && self.active_slices.contains(&other.slice)
                && other.ops.iter().any(|theirs| {
                    entry
                        .ops
                        .iter()
                        .any(|ours| ours.table() == theirs.table() && ours.id() == theirs.id())
                })
        });
        if touched_earlier {
            return Ok(None);
        }

        let mut rows = Vec::with_capacity(entry.ops.len());
        for op in &entry.ops {
            let Some(cache) = self.table_stmts.get(op.table()) else {
                rows.push(None);
                continue;
            };
            let backed_up = self
                .overlay
                .base_backup()
                .and_then(|b| b.get(&cache.name))
                .and_then(|m| m.get(op.id()));
            let base = match backed_up {
                Some(BackupEntry::Missing) => None,
                Some(BackupEntry::RawRow(vals)) => Some(raw_backup_to_row(cache, op.id(), vals)?),
                Some(BackupEntry::JsonRow(map)) => Some(map.clone()),
                // Not overlaid, so the typed table still holds the server's row.
                None => read_row_local(&self.conn, cache, op.id())?,
            };
            rows.push(base.map(|row| project_onto_op(row, op)));
        }
        Ok(Some(rows))
    }

    /// Permanently rolls back a rejected optimistic mutation (e.g. 4xx server error).
    pub fn reject_mutation(&mut self, request_id: &RequestId) -> Result<ApplyOutcome, SqliteError> {
        let Some(pending) = self.overlay.pending_map() else {
            return Ok(ApplyOutcome::default());
        };
        let Some(entry) = pending.get(&request_id.0) else {
            return Ok(ApplyOutcome::default());
        };

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        {
            let mut del_stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_REQ)?;
            del_stmt.execute(params![&request_id.0])?;
        }

        let next_pending_count = pending.len() - 1;
        let mut dirty_tables = BTreeSet::new();
        let mut next_base_backup = BackupMap::new();
        let mut backup_replaced = false;

        if self.active_slices.contains(&entry.slice) {
            collect_row_ops_tables(&self.table_stmts, &entry.ops, &mut dirty_tables);
            if let Some(base_backup) = self.overlay.base_backup() {
                restore_base_from_backup(
                    &tx,
                    &self.table_stmts,
                    base_backup,
                    None,
                    &mut self.scratch_json_bufs,
                    &mut self.scratch_sql_buf,
                )?;
            }
            if next_pending_count > 0 {
                next_base_backup = apply_pending_overlay_from_mem(
                    &tx,
                    &self.table_stmts,
                    &self.active_slices,
                    pending,
                    &mut self.scratch_json_bufs,
                    &mut self.scratch_backup_buf,
                    &mut self.scratch_sql_buf,
                    |rid, _| rid != request_id.0.as_str(),
                )?;
            }
            backup_replaced = true;
        }

        tx.commit()?;
        if backup_replaced {
            self.overlay
                .finish_rebase(std::iter::once(&request_id.0), next_base_backup);
        } else {
            self.overlay.remove_without_rebase(&request_id.0);
        }
        Ok(ApplyOutcome {
            dirty_tables,
            changed: true,
            settled_request_ids: Vec::new(),
        })
    }

    /// Processes a batch of incoming `ServerFrame`s in order and returns the combined outcome.
    pub fn apply_frames_batch(
        &mut self,
        frames: Vec<ServerFrame>,
    ) -> Result<ApplyOutcome, SqliteError> {
        let mut combined = ApplyOutcome::default();
        for frame in frames {
            let outcome = self.apply_frame(frame)?;
            combined.changed |= outcome.changed;
            combined.dirty_tables.extend(outcome.dirty_tables);
            combined
                .settled_request_ids
                .extend(outcome.settled_request_ids);
        }
        Ok(combined)
    }

    /// Processes a single incoming `ServerFrame` atomically.
    pub fn apply_frame(&mut self, frame: ServerFrame) -> Result<ApplyOutcome, SqliteError> {
        match frame {
            ServerFrame::Ready { slices_granted, .. } => self.apply_ready(slices_granted),
            ServerFrame::SnapshotBegin {
                slice,
                cursor,
                resumed,
            } => self.apply_snapshot_begin(slice, cursor, resumed),
            ServerFrame::SnapshotChunk { slice, table, rows } => {
                if let Some(stage) = self.staging.get_mut(&slice) {
                    stage.tables.entry(table).or_default().extend(rows);
                }
                Ok(ApplyOutcome::default())
            }
            ServerFrame::SnapshotPart { slice, position } => {
                self.save_snapshot_part(&slice, &position)
            }
            ServerFrame::SnapshotEnd {
                slice,
                cursor,
                settled_request_ids,
            } => self.apply_snapshot_end(slice, cursor, settled_request_ids),
            ServerFrame::Tx(tx) => self.apply_tx(tx),
            ServerFrame::SliceRevoked { slice } => self.evict_slice(&slice),
            ServerFrame::ResyncRequired { slice } => self.apply_resync_required(slice),
            ServerFrame::CaughtUp { slice, cursor } => self.apply_caught_up(slice, cursor),
            ServerFrame::ChannelJoined { .. }
            | ServerFrame::ChannelRevoked { .. }
            | ServerFrame::ChannelError { .. }
            | ServerFrame::ChannelSyncDigests { .. }
            | ServerFrame::Error { .. } => Ok(ApplyOutcome::default()),
        }
    }

    fn apply_ready(&mut self, slices_granted: Vec<SliceId>) -> Result<ApplyOutcome, SqliteError> {
        let granted: HashSet<String> = slices_granted.into_iter().map(|s| s.0).collect();
        let revoked: Vec<String> = self
            .active_slices
            .difference(&granted)
            .cloned()
            .collect();

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut dirty_tables = BTreeSet::new();

        if let Some(base_backup) = self.overlay.base_backup() {
            restore_base_from_backup(
                &tx,
                &self.table_stmts,
                base_backup,
                None,
                &mut self.scratch_json_bufs,
                &mut self.scratch_sql_buf,
            )?;
        }

        for slice in &revoked {
            drop_slice_in_tx(
                &tx,
                &self.table_stmts,
                slice,
                self.overlay.pending_map(),
                &mut dirty_tables,
            )?;
        }

        // Retain pending mutations only for `granted` slices (matching `ClientEngine::apply_frame`).
        let mut removed_rids: Vec<String> = Vec::new();
        if let Some(pending) = self.overlay.pending_map() {
            for (rid, entry) in pending {
                if !granted.contains(&entry.slice) {
                    removed_rids.push(rid.clone());
                    if !self.active_slices.contains(&entry.slice) {
                        // Slices in `revoked` already had their pending rows deleted in `drop_slice_in_tx`.
                        let mut del_stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_REQ)?;
                        del_stmt.execute(params![rid])?;
                    }
                } else if !self.active_slices.contains(&entry.slice) {
                    // Pending mutation queued before Ready is now becoming visible.
                    collect_row_ops_tables(&self.table_stmts, &entry.ops, &mut dirty_tables);
                }
            }
        }

        let slices_changed = self.active_slices != granted;
        if slices_changed {
            {
                let mut clear_stmt = tx.prepare_cached("DELETE FROM _sync_active_slices")?;
                clear_stmt.execute([])?;
            }
            {
                let mut insert_stmt =
                    tx.prepare_cached("INSERT INTO _sync_active_slices (slice) VALUES (?1)")?;
                for slice in &granted {
                    insert_stmt.execute(params![slice])?;
                }
            }
        }

        let next_base_backup = match self.overlay.pending_map() {
            Some(pending) if pending.len() > removed_rids.len() => apply_pending_overlay_from_mem(
                &tx,
                &self.table_stmts,
                &granted,
                pending,
                &mut self.scratch_json_bufs,
                &mut self.scratch_backup_buf,
                &mut self.scratch_sql_buf,
                |_, entry| granted.contains(&entry.slice),
            )?,
            _ => BackupMap::new(),
        };

        tx.commit()?;
        self.active_slices = granted;
        for slice in &revoked {
            self.cursors.remove(slice);
            self.staging.remove(&SliceId::new(slice.clone()));
        }
        self.overlay.finish_rebase(removed_rids, next_base_backup);

        let changed = slices_changed || !dirty_tables.is_empty();
        Ok(ApplyOutcome {
            dirty_tables,
            changed,
            settled_request_ids: Vec::new(),
        })
    }

    /// Activates `slices_granted` additively without dropping any already-active slices, rows, or
    /// cursors. Used in identity-JWT mode where the server grants slices incrementally as
    /// `Subscribe` requests are authorized and revokes them explicitly via `SliceRevoked`.
    pub fn apply_grants(
        &mut self,
        slices_granted: Vec<SliceId>,
    ) -> Result<ApplyOutcome, SqliteError> {
        let mut newly_active_set: HashSet<String> = HashSet::new();
        for slice in slices_granted {
            if !self.active_slices.contains(&slice.0) {
                newly_active_set.insert(slice.0);
            }
        }
        if newly_active_set.is_empty() {
            return Ok(ApplyOutcome::default());
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut dirty_tables = BTreeSet::new();
        let mut has_newly_visible_pending = false;
        if let Some(pending) = self.overlay.pending_map() {
            for entry in pending.values() {
                if newly_active_set.contains(&entry.slice) {
                    has_newly_visible_pending = true;
                    collect_row_ops_tables(&self.table_stmts, &entry.ops, &mut dirty_tables);
                }
            }
        }

        if has_newly_visible_pending {
            if let Some(base_backup) = self.overlay.base_backup() {
                restore_base_from_backup(
                    &tx,
                    &self.table_stmts,
                    base_backup,
                    None,
                    &mut self.scratch_json_bufs,
                    &mut self.scratch_sql_buf,
                )?;
            }
        }

        {
            let mut insert_stmt = tx.prepare_cached(
                "INSERT OR IGNORE INTO _sync_active_slices (slice) VALUES (?1)",
            )?;
            for slice in &newly_active_set {
                insert_stmt.execute(params![slice])?;
            }
        }

        let next_active: HashSet<String> = self
            .active_slices
            .iter()
            .cloned()
            .chain(newly_active_set)
            .collect();

        let next_base_backup = if has_newly_visible_pending {
            match self.overlay.pending_map() {
                Some(pending) if !pending.is_empty() => Some(apply_pending_overlay_from_mem(
                    &tx,
                    &self.table_stmts,
                    &next_active,
                    pending,
                    &mut self.scratch_json_bufs,
                    &mut self.scratch_backup_buf,
                    &mut self.scratch_sql_buf,
                    |_, entry| next_active.contains(&entry.slice),
                )?),
                _ => Some(BackupMap::new()),
            }
        } else {
            None
        };

        tx.commit()?;
        self.active_slices = next_active;
        if let Some(backup) = next_base_backup {
            self.overlay.finish_rebase(std::iter::empty::<&str>(), backup);
        }

        Ok(ApplyOutcome {
            dirty_tables,
            changed: true,
            settled_request_ids: Vec::new(),
        })
    }

    /// Moves the slice's cursor up to the server's position. Everything the slice changed before
    /// `cursor` has been applied, so resuming from there misses nothing.
    fn apply_caught_up(
        &mut self,
        slice: SliceId,
        cursor: Cursor,
    ) -> Result<ApplyOutcome, SqliteError> {
        let is_newer = self
            .cursors
            .get(&slice.0)
            .is_some_and(|stored| cursor > *stored);
        if is_newer && self.active_slices.contains(&slice.0) {
            self.conn
                .prepare_cached(SQL_UPSERT_CURSOR)?
                .execute(params![&slice.0, cursor as i64, now_ms()])?;
            self.cursors.insert(slice.0, cursor);
        }
        Ok(ApplyOutcome::default())
    }

    fn apply_snapshot_begin(
        &mut self,
        slice: SliceId,
        cursor: Cursor,
        resumed: bool,
    ) -> Result<ApplyOutcome, SqliteError> {
        if !self.active_slices.contains(&slice.0) {
            return Ok(ApplyOutcome::default());
        }
        let saved = saved_snapshot(&self.conn, &slice.0)?;
        let continues = resumed && saved.as_ref().is_some_and(|saved| saved.cursor == cursor);
        if saved.is_some() && !continues {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            delete_saved_snapshot(&tx, &slice.0)?;
            tx.commit()?;
        }
        if resumed && !continues {
            // The next subscribe has no position, so it gets a whole snapshot.
            return Err(SqliteError::SnapshotNotSaved(slice.0));
        }
        self.staging.insert(
            slice,
            StagingSnapshot {
                cursor,
                tables: HashMap::new(),
            },
        );
        Ok(ApplyOutcome::default())
    }

    /// Stores the rows staged since the last part, so the snapshot can continue from `position`
    /// after a disconnect or restart. They stay out of the synced tables until the snapshot ends.
    fn save_snapshot_part(
        &mut self,
        slice: &SliceId,
        position: &str,
    ) -> Result<ApplyOutcome, SqliteError> {
        let Some(stage) = self.staging.get_mut(slice) else {
            return Ok(ApplyOutcome::default());
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (table, rows) in &stage.tables {
            tx.prepare_cached(
                "INSERT INTO _sync_partial_snapshot_rows (slice, table_name, row_count, rows_json)
                 VALUES (?1, ?2, ?3, ?4)",
            )?
            .execute(params![
                &slice.0,
                table,
                rows.len() as i64,
                serde_json::to_string(rows)?
            ])?;
        }
        tx.prepare_cached(
            "INSERT INTO _sync_partial_snapshots (slice, cursor, position) VALUES (?1, ?2, ?3)
             ON CONFLICT(slice) DO UPDATE SET cursor = excluded.cursor, position = excluded.position",
        )?
        .execute(params![&slice.0, stage.cursor as i64, position])?;
        tx.commit()?;
        stage.tables.clear();
        Ok(ApplyOutcome::default())
    }

    fn apply_snapshot_end(
        &mut self,
        slice: SliceId,
        cursor: Cursor,
        settled_request_ids: Vec<RequestId>,
    ) -> Result<ApplyOutcome, SqliteError> {
        if !self.active_slices.contains(&slice.0) {
            self.staging.remove(&slice);
            return Ok(ApplyOutcome::default());
        }

        let Some(mut stage) = self.staging.remove(&slice) else {
            return Ok(ApplyOutcome::default());
        };
        if stage.cursor != cursor {
            return Ok(ApplyOutcome::default());
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut dirty_tables = BTreeSet::new();

        if let Some(base_backup) = self.overlay.base_backup() {
            restore_base_from_backup(
                &tx,
                &self.table_stmts,
                base_backup,
                None,
                &mut self.scratch_json_bufs,
                &mut self.scratch_sql_buf,
            )?;
        }

        // Collect all rows previously owned by `slice`, grouped by local table name for zero-clone diffing.
        let mut old_keys: HashMap<String, HashSet<String>> = {
            let mut stmt = tx.prepare_cached(SQL_SELECT_SLICE_ROWS)?;
            let iter = stmt.query_map(params![&slice.0], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut map: HashMap<String, HashSet<String>> = HashMap::new();
            for item in iter {
                let (t, id) = item?;
                map.entry(t).or_default().insert(id);
            }
            map
        };

        // Upsert all snapshot rows and record slice ownership, reusing scratch buffers
        // and holding prepared statements hot across all rows in each table.
        {
            let ahead = SlicesAhead::of(&self.cursors, &slice.0, cursor);
            // A table's rows may be saved, still in memory, or both.
            let saved_counts = saved_row_counts(&tx, &slice.0)?;
            for table_name in saved_counts.keys() {
                stage.tables.entry(table_name.clone()).or_default();
            }

            for (table_name, staged_rows) in &stage.tables {
                let Some(cache) = self.table_stmts.get(table_name) else {
                    continue;
                };
                let saved_count = saved_counts.get(table_name).copied().unwrap_or(0);
                if saved_count + staged_rows.len() == 0 {
                    continue;
                }
                let local_table = cache.name.as_str();
                dirty_tables.insert(cache.name.clone());

                let mut old_table_ids = old_keys.get_mut(local_table);
                let is_cold_empty = old_table_ids.is_none()
                    && !table_has_rows(&tx, &cache.has_any_rows_sql)?;
                let drop_indexes = is_cold_empty
                    && saved_count + staged_rows.len() >= COLD_INDEX_DROP_THRESHOLD
                    && !cache.drop_index_sqls.is_empty();

                if drop_indexes {
                    for sql in &cache.drop_index_sqls {
                        tx.execute(sql, [])?;
                    }
                }

                if self.scratch_json_bufs.len() < cache.json_col_count {
                    self.scratch_json_bufs
                        .resize_with(cache.json_col_count, || Vec::with_capacity(256));
                }

                {
                    let mut full_upsert_stmt = tx.prepare_cached(&cache.upsert_sql)?;
                    let mut own_stmt = tx.prepare_cached(SQL_INSERT_SLICE_ROW)?;
                    let mut write_rows = |rows: &[(String, RowMap)]| -> Result<(), SqliteError> {
                        for (id, row) in rows {
                            if !is_cold_empty && ahead.own(&tx, local_table, id)? {
                                // The local copy is newer.
                            } else if bind_full_upsert_params(
                                &mut full_upsert_stmt,
                                cache,
                                id,
                                row,
                                KeyMode::Source,
                                &mut self.scratch_json_bufs,
                            )? {
                                full_upsert_stmt.raw_execute()?;
                            } else {
                                upsert_row_subset(
                                    &tx,
                                    cache,
                                    id,
                                    row,
                                    KeyMode::Source,
                                    &mut self.scratch_sql_buf,
                                )?;
                            }
                            // An empty table's rows are all this slice's, so they are recorded
                            // together below.
                            if !is_cold_empty {
                                own_stmt.execute(params![&slice.0, local_table, id])?;
                                if let Some(ids) = &mut old_table_ids {
                                    ids.remove(id);
                                }
                            }
                        }
                        Ok(())
                    };
                    if saved_count > 0 {
                        for_each_saved_part(&tx, &slice.0, table_name, &mut write_rows)?;
                    }
                    write_rows(staged_rows)?;
                }

                if drop_indexes {
                    for sql in &cache.create_index_sqls {
                        tx.execute(sql, [])?;
                    }
                }

                if is_cold_empty {
                    let mut bulk_own_stmt = tx.prepare_cached(&cache.bulk_own_sql)?;
                    bulk_own_stmt.execute(params![&slice.0, local_table])?;
                }
            }
            delete_saved_snapshot(&tx, &slice.0)?;
        }

        // Remove rows no longer present in `slice`, deleting from typed tables only if unowned.
        if !old_keys.is_empty() {
            let mut del_own_stmt = tx.prepare_cached(SQL_DELETE_SLICE_ROW)?;
            let mut still_owned_stmt = tx.prepare_cached(SQL_STILL_OWNED)?;
            for (table_name, row_ids) in old_keys {
                if row_ids.is_empty() {
                    continue;
                }
                let cache = self.table_stmts.get(&table_name);
                let mut table_dirty = false;
                for row_id in row_ids {
                    del_own_stmt.execute(params![&slice.0, &table_name, &row_id])?;
                    let still_owned: Option<i64> = still_owned_stmt
                        .query_row(params![&table_name, &row_id], |row| row.get(0))
                        .optional()?;
                    if still_owned.is_none() {
                        if let Some(c) = cache {
                            delete_row(&tx, c, &row_id)?;
                            table_dirty = true;
                        }
                    }
                }
                if table_dirty {
                    dirty_tables.insert(table_name);
                }
            }
        }

        // Advance cursor and clear resync flag.
        let now = now_ms();
        {
            let mut cursor_stmt = tx.prepare_cached(SQL_UPSERT_CURSOR)?;
            cursor_stmt.execute(params![&slice.0, cursor as i64, now])?;
        }
        {
            let mut resync_stmt =
                tx.prepare_cached("DELETE FROM _sync_needs_resync WHERE slice = ?1")?;
            resync_stmt.execute(params![&slice.0])?;
        }

        // Clear settled optimistic requests for this slice.
        let mut settled_rids: HashSet<String> = HashSet::new();
        if let Some(pending) = self.overlay.pending_map() {
            if !settled_request_ids.is_empty() {
                let mut del_stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_SLICE_REQ)?;
                for rid in &settled_request_ids {
                    if let Some(entry) = pending.get(&rid.0) {
                        if entry.slice == slice.0 && settled_rids.insert(rid.0.clone()) {
                            collect_row_ops_tables(
                                &self.table_stmts,
                                &entry.ops,
                                &mut dirty_tables,
                            );
                            del_stmt.execute(params![&slice.0, &rid.0])?;
                        }
                    }
                }
            }
        }

        let next_base_backup = match self.overlay.pending_map() {
            Some(pending) if pending.len() > settled_rids.len() => apply_pending_overlay_from_mem(
                &tx,
                &self.table_stmts,
                &self.active_slices,
                pending,
                &mut self.scratch_json_bufs,
                &mut self.scratch_backup_buf,
                &mut self.scratch_sql_buf,
                |rid, _| !settled_rids.contains(rid),
            )?,
            _ => BackupMap::new(),
        };

        tx.commit()?;
        self.cursors.insert(slice.0, cursor);
        self.overlay.finish_rebase(settled_rids, next_base_backup);
        Ok(ApplyOutcome {
            dirty_tables,
            changed: true,
            settled_request_ids,
        })
    }

    fn apply_tx(&mut self, committed_tx: CommittedTx) -> Result<ApplyOutcome, SqliteError> {
        // Fast in-memory guards before even opening a SQLite transaction.
        if !self.active_slices.contains(&committed_tx.slice.0) {
            return Ok(ApplyOutcome::default());
        }
        let Some(&current_cursor) = self.cursors.get(&committed_tx.slice.0) else {
            return Ok(ApplyOutcome::default());
        };
        if committed_tx.cursor <= current_cursor {
            return Ok(ApplyOutcome::default());
        }

        let single_active_slice = self.active_slices.len() == 1;
        let settled_rid: Option<&str> = committed_tx.request_id.as_ref().and_then(|rid| {
            self.overlay
                .contains_request(&rid.0)
                .then_some(rid.0.as_str())
        });
        let next_pending_count = self.overlay.len() - usize::from(settled_rid.is_some());

        // Fast path: confirming the sole pending optimistic mutation whose ops match identically
        // on a single active slice. The typed tables already contain the exact post-Tx state!
        let identical_confirm = !self.has_any_aliases
            && single_active_slice
            && next_pending_count == 0
            && match (&self.overlay, settled_rid) {
                (
                    OverlayState::Active {
                        pending,
                        exact: true,
                        ..
                    },
                    Some(rid),
                ) => pending
                    .get(rid)
                    .is_some_and(|e| e.slice == committed_tx.slice.0 && e.ops == committed_tx.ops),
                _ => false,
            };

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut dirty_tables = BTreeSet::new();

        if identical_confirm {
            let single_op = committed_tx.ops.len() == 1;
            let base_backup = self.overlay.base_backup();
            for op in &committed_tx.ops {
                let Some(cache) = self.table_stmts.get(op.table()) else {
                    continue;
                };
                let local_table = cache.name.as_str();
                dirty_tables.insert(cache.name.clone());
                match op {
                    RowOp::Upsert { id, .. } | RowOp::Patch { id, .. } => {
                        let already_existed_in_base = single_op
                            && matches!(
                                base_backup
                                    .and_then(|b| b.get(local_table))
                                    .and_then(|m| m.get(id)),
                                Some(BackupEntry::RawRow(_))
                            );
                        if !already_existed_in_base {
                            let mut own_stmt = tx.prepare_cached(SQL_INSERT_SLICE_ROW)?;
                            own_stmt.execute(params![&committed_tx.slice.0, local_table, id])?;
                        }
                    }
                    RowOp::Delete { id, .. } => {
                        let mut del_own = tx.prepare_cached(SQL_DELETE_SLICE_ROW)?;
                        del_own.execute(params![&committed_tx.slice.0, local_table, id])?;
                    }
                }
            }

            if base_backup.is_some() {
                let mut del_backup = tx.prepare_cached(SQL_BACKUP_DELETE_ALL)?;
                del_backup.execute([])?;
            }

            let now = now_ms();
            {
                let mut cursor_stmt = tx.prepare_cached(SQL_UPSERT_CURSOR)?;
                cursor_stmt.execute(params![
                    &committed_tx.slice.0,
                    committed_tx.cursor as i64,
                    now
                ])?;
            }

            if let Some(rid) = settled_rid {
                let mut del_stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_REQ)?;
                del_stmt.execute(params![rid])?;
            }

            tx.commit()?;
            self.cursors
                .insert(committed_tx.slice.0, committed_tx.cursor);
            self.overlay = OverlayState::Clean;
            return Ok(ApplyOutcome {
                dirty_tables,
                changed: true,
                settled_request_ids: committed_tx.request_id.into_iter().collect(),
            });
        }

        let ahead = SlicesAhead::of(&self.cursors, &committed_tx.slice.0, committed_tx.cursor);

        // General path: restore backed-up rows (skipping rows immediately overwritten by Upsert
        // or single-slice Delete), apply committed ops, clear settled pending, replay remaining.
        if let Some(base_backup) = self.overlay.base_backup() {
            restore_base_from_backup(
                &tx,
                &self.table_stmts,
                base_backup,
                // A skipped upsert leaves its row to be restored.
                (!ahead.any).then_some((&committed_tx.ops, single_active_slice)),
                &mut self.scratch_json_bufs,
                &mut self.scratch_sql_buf,
            )?;
        }

        for op in &committed_tx.ops {
            let Some(cache) = self.table_stmts.get(op.table()) else {
                continue;
            };
            let local_table = cache.name.as_str();
            match op {
                RowOp::Upsert { id, .. } | RowOp::Patch { id, .. }
                    if ahead.own(&tx, local_table, id)? =>
                {
                    // The local copy is newer.
                    let mut own_stmt = tx.prepare_cached(SQL_INSERT_SLICE_ROW)?;
                    own_stmt.execute(params![&committed_tx.slice.0, local_table, id])?;
                }
                RowOp::Upsert { id, row, .. } => {
                    upsert_row(
                        &tx,
                        cache,
                        id,
                        row,
                        KeyMode::Source,
                        &mut self.scratch_json_bufs,
                        &mut self.scratch_sql_buf,
                    )?;
                    let mut own_stmt = tx.prepare_cached(SQL_INSERT_SLICE_ROW)?;
                    own_stmt.execute(params![&committed_tx.slice.0, local_table, id])?;
                    dirty_tables.insert(cache.name.clone());
                }
                RowOp::Patch { id, fields, .. } => {
                    let existed = patch_row(
                        &tx,
                        cache,
                        id,
                        fields,
                        KeyMode::Source,
                        &mut self.scratch_sql_buf,
                    )?;
                    if !(existed && single_active_slice) {
                        let mut own_stmt = tx.prepare_cached(SQL_INSERT_SLICE_ROW)?;
                        own_stmt.execute(params![&committed_tx.slice.0, local_table, id])?;
                    }
                    dirty_tables.insert(cache.name.clone());
                }
                RowOp::Delete { id, .. } => {
                    {
                        let mut del_own = tx.prepare_cached(SQL_DELETE_SLICE_ROW)?;
                        del_own.execute(params![&committed_tx.slice.0, local_table, id])?;
                    }
                    if single_active_slice {
                        delete_row(&tx, cache, id)?;
                        dirty_tables.insert(cache.name.clone());
                    } else if delete_if_unowned(&tx, &self.table_stmts, local_table, id)? {
                        dirty_tables.insert(cache.name.clone());
                    }
                }
            }
        }

        let now = now_ms();
        {
            let mut cursor_stmt = tx.prepare_cached(SQL_UPSERT_CURSOR)?;
            cursor_stmt.execute(params![
                &committed_tx.slice.0,
                committed_tx.cursor as i64,
                now
            ])?;
        }

        if let Some(rid) = settled_rid {
            if let Some(entry) = self.overlay.pending_map().and_then(|p| p.get(rid)) {
                collect_row_ops_tables(&self.table_stmts, &entry.ops, &mut dirty_tables);
            }
            let mut del_stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_REQ)?;
            del_stmt.execute(params![rid])?;
        }

        let next_base_backup = match self.overlay.pending_map() {
            Some(pending) if next_pending_count > 0 => apply_pending_overlay_from_mem(
                &tx,
                &self.table_stmts,
                &self.active_slices,
                pending,
                &mut self.scratch_json_bufs,
                &mut self.scratch_backup_buf,
                &mut self.scratch_sql_buf,
                |rid, _| settled_rid != Some(rid),
            )?,
            _ => BackupMap::new(),
        };

        tx.commit()?;
        self.cursors
            .insert(committed_tx.slice.0, committed_tx.cursor);
        self.overlay.finish_rebase(settled_rid, next_base_backup);
        Ok(ApplyOutcome {
            dirty_tables,
            changed: true,
            settled_request_ids: committed_tx.request_id.into_iter().collect(),
        })
    }

    /// Cleanly evicts `slice` from local SQLite state:
    /// - Removes `slice` from `_sync_active_slices`, `_sync_cursors`, and `_sync_needs_resync`.
    /// - Drops any rows in `_sync_slice_rows` exclusively owned by `slice`, preserving rows
    ///   shared with another active slice.
    /// - Removes pending optimistic mutations for `slice` (restoring base backups and replaying
    ///   any remaining pending mutations for other active slices).
    /// - Returns `ApplyOutcome` with exact `dirty_tables`.
    pub fn evict_slice(&mut self, slice: &SliceId) -> Result<ApplyOutcome, SqliteError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut dirty_tables = BTreeSet::new();

        if let Some(base_backup) = self.overlay.base_backup() {
            restore_base_from_backup(
                &tx,
                &self.table_stmts,
                base_backup,
                None,
                &mut self.scratch_json_bufs,
                &mut self.scratch_sql_buf,
            )?;
        }

        let was_active = self.active_slices.contains(&slice.0);
        if was_active {
            let mut stmt = tx.prepare_cached("DELETE FROM _sync_active_slices WHERE slice = ?1")?;
            stmt.execute(params![&slice.0])?;
        }
        let had_cursor = self.cursors.contains_key(&slice.0);
        let had_resync = {
            let mut stmt =
                tx.prepare_cached("SELECT 1 FROM _sync_needs_resync WHERE slice = ?1")?;
            stmt.query_row(params![&slice.0], |row| row.get::<_, i64>(0))
                .optional()?
                .is_some()
        };

        drop_slice_in_tx(
            &tx,
            &self.table_stmts,
            &slice.0,
            self.overlay.pending_map(),
            &mut dirty_tables,
        )?;

        let removed_rids: Vec<String> = self
            .overlay
            .pending_map()
            .map(|p| {
                p.iter()
                    .filter(|(_, entry)| entry.slice == slice.0)
                    .map(|(rid, _)| rid.clone())
                    .collect()
            })
            .unwrap_or_default();
        let had_pending = !removed_rids.is_empty();

        let next_base_backup = match self.overlay.pending_map() {
            Some(pending) if pending.len() > removed_rids.len() => apply_pending_overlay_from_mem(
                &tx,
                &self.table_stmts,
                &self.active_slices,
                pending,
                &mut self.scratch_json_bufs,
                &mut self.scratch_backup_buf,
                &mut self.scratch_sql_buf,
                |_, entry| entry.slice != slice.0,
            )?,
            _ => BackupMap::new(),
        };

        tx.commit()?;
        self.active_slices.remove(&slice.0);
        self.cursors.remove(&slice.0);
        self.overlay.finish_rebase(removed_rids, next_base_backup);
        self.staging.remove(slice);

        Ok(ApplyOutcome {
            changed: was_active
                || had_cursor
                || had_resync
                || had_pending
                || !dirty_tables.is_empty(),
            dirty_tables,
            settled_request_ids: Vec::new(),
        })
    }

    fn apply_resync_required(&mut self, slice: SliceId) -> Result<ApplyOutcome, SqliteError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        {
            let mut stmt =
                tx.prepare_cached("INSERT OR IGNORE INTO _sync_needs_resync (slice) VALUES (?1)")?;
            stmt.execute(params![&slice.0])?;
        }
        {
            let mut stmt = tx.prepare_cached("DELETE FROM _sync_cursors WHERE slice = ?1")?;
            stmt.execute(params![&slice.0])?;
        }
        delete_saved_snapshot(&tx, &slice.0)?;

        tx.commit()?;
        self.cursors.remove(&slice.0);
        self.staging.remove(&slice);

        Ok(ApplyOutcome {
            dirty_tables: BTreeSet::new(),
            changed: true,
            settled_request_ids: Vec::new(),
        })
    }

    /// Builds subscription requests for all desired slices, resuming from stored cursors
    /// unless a slice is cold or marked in `_sync_needs_resync`. Those continue an interrupted
    /// snapshot from its last stored part.
    pub fn build_subscriptions(
        &self,
        desired_slices: &[SliceId],
    ) -> Result<Vec<SliceSubscription>, SqliteError> {
        let mut resync_stmt = self
            .conn
            .prepare_cached("SELECT 1 FROM _sync_needs_resync WHERE slice = ?1")?;

        let mut subs = Vec::with_capacity(desired_slices.len());
        for slice in desired_slices {
            let needs_resync: Option<i64> = resync_stmt
                .query_row(params![&slice.0], |row| row.get(0))
                .optional()?;
            let cursor = if needs_resync.is_some() {
                None
            } else {
                self.cursors.get(&slice.0).copied()
            };
            let position = match cursor {
                Some(_) => None,
                None => saved_snapshot(&self.conn, &slice.0)?.map(|saved| saved.position),
            };
            subs.push(
                SliceSubscription::new(slice.clone(), cursor).with_snapshot_position(position),
            );
        }
        Ok(subs)
    }

    /// Returns the stored cursor for `slice`, if any.
    pub fn cursor(&self, slice: &SliceId) -> Result<Option<Cursor>, SqliteError> {
        Ok(self.cursors.get(&slice.0).copied())
    }

    /// Returns all currently active slices in sorted order.
    pub fn active_slices(&self) -> Result<Vec<SliceId>, SqliteError> {
        let mut slices: Vec<SliceId> = self
            .active_slices
            .iter()
            .cloned()
            .map(SliceId::new)
            .collect();
        slices.sort();
        Ok(slices)
    }

    /// Returns the number of currently unconfirmed local optimistic mutations.
    pub fn pending_count(&self) -> Result<usize, SqliteError> {
        Ok(self.overlay.len())
    }

    /// Executes a typed SQL query against the local SQLite database and returns each row
    /// as a `RowMap` (column name -> typed JSON value).
    pub fn query_rows(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<RowMap>, SqliteError> {
        query_rows_sql_on_conn(&self.conn, sql, params)
    }

    /// Executes a typed SQL query using JSON bind parameters and returns each row as a `RowMap`.
    pub fn query_rows_json(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<Vec<RowMap>, SqliteError> {
        query_rows_on_conn(&self.conn, sql, params)
    }

    /// Executes a typed SQL query using JSON bind parameters and returns positional columns + rows.
    pub fn query_raw(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<RawQueryResult, SqliteError> {
        query_raw_on_conn(&self.conn, sql, params)
    }

    /// Begins an `IMMEDIATE` transaction on the underlying SQLite connection.
    pub fn begin_immediate(&mut self) -> Result<(), SqliteError> {
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        Ok(())
    }

    /// Begins a `DEFERRED` read transaction on the underlying SQLite connection.
    pub fn begin_deferred(&mut self) -> Result<(), SqliteError> {
        self.conn.execute_batch("BEGIN DEFERRED")?;
        Ok(())
    }

    /// Commits the active explicit SQLite transaction.
    pub fn commit_tx(&mut self) -> Result<(), SqliteError> {
        self.conn.execute_batch("COMMIT")?;
        Ok(())
    }

    /// Rolls back the active explicit SQLite transaction (no-op if not in a transaction).
    pub fn rollback_tx(&mut self) -> Result<(), SqliteError> {
        if !self.conn.is_autocommit() {
            self.conn.execute_batch("ROLLBACK")?;
        }
        Ok(())
    }

    /// Returns `true` if the underlying SQLite connection is currently inside an explicit transaction.
    pub fn in_transaction(&self) -> bool {
        !self.conn.is_autocommit()
    }

    /// Evaluates a reactive SQL query against cached raw SQLite cells in a single pass.
    ///
    /// - Fast path (result set identical): performs ZERO heap allocations and returns `Ok(None)`.
    /// - Changed path: updates `prev_cells` in place from the first differing cell onward,
    ///   materializes `Vec<RowMap>` once from `prev_cells`, and returns `Ok(Some(rows))`.
    pub(crate) fn query_rows_if_changed(
        &self,
        sql: &str,
        params: &[SqlValue],
        prev_cells: &mut Vec<RawCell>,
        prev_row_count: &mut usize,
        prev_col_count: &mut usize,
    ) -> Result<Option<Vec<RowMap>>, SqliteError> {
        let mut stmt = self.conn.prepare_cached(sql)?;
        let col_count = stmt.column_count();
        let mut matched = *prev_col_count == col_count;
        if !matched {
            prev_cells.clear();
        }

        let mut row_count = 0usize;
        let mut cell_idx = 0usize;
        let scan_result: Result<(), SqliteError> = (|| {
            let mut rows = stmt.query(params_from_iter(params.iter()))?;
            while let Some(row) = rows.next()? {
                row_count += 1;
                if matched {
                    if cell_idx + col_count > prev_cells.len() {
                        matched = false;
                        for c in 0..col_count {
                            prev_cells.push(RawCell::from_ref(row.get_ref(c)?));
                        }
                    } else {
                        for c in 0..col_count {
                            let val_ref = row.get_ref(c)?;
                            if !prev_cells[cell_idx + c].matches_ref(val_ref) {
                                matched = false;
                                prev_cells.truncate(cell_idx + c);
                                prev_cells.push(RawCell::from_ref(val_ref));
                                for rem_c in (c + 1)..col_count {
                                    prev_cells.push(RawCell::from_ref(row.get_ref(rem_c)?));
                                }
                                break;
                            }
                        }
                    }
                    cell_idx += col_count;
                } else {
                    for c in 0..col_count {
                        prev_cells.push(RawCell::from_ref(row.get_ref(c)?));
                    }
                }
            }
            Ok(())
        })();

        if let Err(err) = scan_result {
            *prev_col_count = usize::MAX;
            return Err(err);
        }

        if matched && row_count == *prev_row_count {
            return Ok(None);
        }

        if matched {
            prev_cells.truncate(row_count * col_count);
        }

        *prev_row_count = row_count;
        *prev_col_count = col_count;

        if row_count == 0 {
            return Ok(Some(Vec::new()));
        }
        if col_count == 0 {
            return Ok(Some(vec![RowMap::new(); row_count]));
        }

        let col_names: Vec<String> = stmt
            .columns()
            .into_iter()
            .map(|c| c.name().to_string())
            .collect();

        let mut rows_out = Vec::with_capacity(row_count);
        for row_cells in prev_cells.chunks_exact(col_count) {
            let mut map = RowMap::new();
            for (idx, name) in col_names.iter().enumerate() {
                map.insert(name.clone(), sqlite_to_raw_json(row_cells[idx].as_value_ref()));
            }
            rows_out.push(map);
        }
        Ok(Some(rows_out))
    }

    /// Executes a single SQL statement against co-located local (non-synced) tables with a
    /// SQLite authorizer guard active.
    ///
    /// Any attempt to write or alter a managed synced table or internal `_sync_*` table is
    /// rejected with [`SqliteError::ProtectedTableWrite`]. Read queries against synced tables
    /// (including `JOIN`s between synced and local tables) are allowed.
    pub fn execute_local(
        &mut self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, SqliteError> {
        let converted: Vec<ToSqlOutput<'_>> = params
            .iter()
            .map(json_param_to_sql)
            .collect::<Result<Vec<_>, _>>()?;

        let single_stmt = !sql.contains(';');
        if single_stmt {
            if let Some(cached_touched) = self.validated_local_dml.get(sql) {
                let before = self.conn.total_changes();
                let mut stmt = self.conn.prepare_cached(sql)?;
                let rows_affected = if stmt.column_count() > 0 {
                    let mut rows = stmt.query(params_from_iter(converted.iter()))?;
                    while rows.next()?.is_some() {}
                    self.conn.total_changes().saturating_sub(before) as usize
                } else {
                    stmt.execute(params_from_iter(converted.iter()))?
                };
                return Ok(LocalWriteResult {
                    rows_affected,
                    touched_tables: cached_touched.clone(),
                });
            }
        }

        // Cache miss: ALWAYS use uncached `prepare(sql)` while the authorizer is installed so
        // SQLite is guaranteed to validate the SQL against `protected_catalog`.
        let guard = install_local_authorizer(
            &mut self.conn,
            Arc::clone(&self.protected_catalog),
            Arc::clone(&self.authorizer_state),
        );
        let exec_res: Result<usize, SqliteError> = (|| {
            let before = guard.conn.total_changes();
            let mut stmt = guard.conn.prepare(sql)?;
            if stmt.column_count() > 0 {
                let mut rows = stmt.query(params_from_iter(converted.iter()))?;
                while rows.next()?.is_some() {}
                Ok(guard.conn.total_changes().saturating_sub(before) as usize)
            } else {
                let n = stmt.execute(params_from_iter(converted.iter()))?;
                Ok(n)
            }
        })();
        drop(guard);

        let (violation, touched_tables, saw_ddl, created_synced_triggers) = {
            let mut st = self
                .authorizer_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                st.violation.take(),
                std::mem::take(&mut st.touched_tables),
                st.saw_ddl,
                std::mem::take(&mut st.created_synced_triggers),
            )
        };
        if saw_ddl {
            self.validated_local_dml.clear();
        }
        if let Some((table, action)) = violation {
            return Err(SqliteError::ProtectedTableWrite { table, action });
        }
        let rows_affected = exec_res?;
        if !created_synced_triggers.is_empty() {
            validate_synced_triggers_on_conn(
                &self.conn,
                &self.schema,
                &self.protected_catalog,
                &created_synced_triggers,
                true,
            )?;
        }
        if single_stmt && !saw_ddl {
            if self.validated_local_dml.len() >= VALIDATED_LOCAL_DML_CACHE_CAPACITY {
                self.validated_local_dml.clear();
            }
            self.validated_local_dml
                .insert(sql.to_string(), touched_tables.clone());
        }
        Ok(LocalWriteResult {
            rows_affected,
            touched_tables,
        })
    }

    /// Executes a parameterized local SQL statement once per row in `param_rows` with authorizer
    /// protection.
    ///
    /// If not already inside an interactive transaction (`!in_transaction()`), wraps execution in
    /// `BEGIN IMMEDIATE ... COMMIT` (rolling back on error); if already inside a transaction, runs
    /// directly inside the active transaction.
    pub fn execute_local_many(
        &mut self,
        sql: &str,
        param_rows: &[Vec<JsonValue>],
    ) -> Result<LocalWriteResult, SqliteError> {
        if param_rows.is_empty() {
            return Ok(LocalWriteResult::default());
        }

        let guard = install_local_authorizer(
            &mut self.conn,
            Arc::clone(&self.protected_catalog),
            Arc::clone(&self.authorizer_state),
        );
        let started_tx = guard.conn.is_autocommit();
        let exec_res: Result<usize, SqliteError> = (|| {
            if started_tx {
                guard.conn.execute_batch("BEGIN IMMEDIATE")?;
            }
            let mut stmt = guard.conn.prepare(sql)?;
            let mut total_affected = 0usize;
            for row_params in param_rows {
                let converted: Vec<ToSqlOutput<'_>> = row_params
                    .iter()
                    .map(json_param_to_sql)
                    .collect::<Result<Vec<_>, _>>()?;
                if stmt.column_count() > 0 {
                    let before = guard.conn.total_changes();
                    let mut rows = stmt.query(params_from_iter(converted.iter()))?;
                    while rows.next()?.is_some() {}
                    total_affected += guard.conn.total_changes().saturating_sub(before) as usize;
                } else {
                    total_affected += stmt.execute(params_from_iter(converted.iter()))?;
                }
            }
            Ok(total_affected)
        })();
        if exec_res.is_err() && started_tx && !guard.conn.is_autocommit() {
            let _ = guard.conn.execute_batch("ROLLBACK");
        }
        drop(guard);

        let (violation, touched_tables, saw_ddl, created_synced_triggers) = {
            let mut st = self
                .authorizer_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                st.violation.take(),
                std::mem::take(&mut st.touched_tables),
                st.saw_ddl,
                std::mem::take(&mut st.created_synced_triggers),
            )
        };
        if saw_ddl {
            self.validated_local_dml.clear();
        }
        if let Some((table, action)) = violation {
            if started_tx && !self.conn.is_autocommit() {
                let _ = self.conn.execute_batch("ROLLBACK");
            }
            return Err(SqliteError::ProtectedTableWrite { table, action });
        }
        let rows_affected = exec_res?;
        if !created_synced_triggers.is_empty() {
            if let Err(err) = validate_synced_triggers_on_conn(
                &self.conn,
                &self.schema,
                &self.protected_catalog,
                &created_synced_triggers,
                !started_tx,
            ) {
                if started_tx && !self.conn.is_autocommit() {
                    let _ = self.conn.execute_batch("ROLLBACK");
                }
                return Err(err);
            }
        }
        if started_tx {
            self.conn.execute_batch("COMMIT")?;
        }
        Ok(LocalWriteResult {
            rows_affected,
            touched_tables,
        })
    }

    /// Executes a SQL statement without synced-table write denial (explicit test/migration escape
    /// hatch), using an observer authorizer to track `touched_tables` and invalidate cached DML on
    /// DDL so reactive queries and table listeners remain accurate.
    pub fn execute_unchecked(
        &mut self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, SqliteError> {
        let converted: Vec<ToSqlOutput<'_>> = params
            .iter()
            .map(json_param_to_sql)
            .collect::<Result<Vec<_>, _>>()?;

        let guard = install_observer_authorizer(
            &mut self.conn,
            Arc::clone(&self.authorizer_state),
        );
        let exec_res: Result<usize, SqliteError> = (|| {
            let before = guard.conn.total_changes();
            let mut stmt = guard.conn.prepare(sql)?;
            if stmt.column_count() > 0 {
                let mut rows = stmt.query(params_from_iter(converted.iter()))?;
                while rows.next()?.is_some() {}
                Ok(guard.conn.total_changes().saturating_sub(before) as usize)
            } else {
                let n = stmt.execute(params_from_iter(converted.iter()))?;
                Ok(n)
            }
        })();
        drop(guard);

        let (touched_tables, saw_ddl) = {
            let mut st = self
                .authorizer_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (std::mem::take(&mut st.touched_tables), st.saw_ddl)
        };
        if saw_ddl {
            self.validated_local_dml.clear();
        }
        let rows_affected = exec_res?;
        Ok(LocalWriteResult {
            rows_affected,
            touched_tables,
        })
    }

    /// Executes a parameterized SQL statement once per row in `param_rows` without synced-table
    /// write denial (explicit test/migration escape hatch), tracking `touched_tables` via an
    /// observer authorizer.
    ///
    /// Wraps execution in `BEGIN IMMEDIATE ... COMMIT` when not already inside a transaction.
    pub fn execute_unchecked_many(
        &mut self,
        sql: &str,
        param_rows: &[Vec<JsonValue>],
    ) -> Result<LocalWriteResult, SqliteError> {
        if param_rows.is_empty() {
            return Ok(LocalWriteResult::default());
        }

        let guard = install_observer_authorizer(
            &mut self.conn,
            Arc::clone(&self.authorizer_state),
        );
        let started_tx = guard.conn.is_autocommit();
        let exec_res: Result<usize, SqliteError> = (|| {
            if started_tx {
                guard.conn.execute_batch("BEGIN IMMEDIATE")?;
            }
            let mut stmt = guard.conn.prepare(sql)?;
            let mut total_affected = 0usize;
            for row_params in param_rows {
                let converted: Vec<ToSqlOutput<'_>> = row_params
                    .iter()
                    .map(json_param_to_sql)
                    .collect::<Result<Vec<_>, _>>()?;
                if stmt.column_count() > 0 {
                    let before = guard.conn.total_changes();
                    let mut rows = stmt.query(params_from_iter(converted.iter()))?;
                    while rows.next()?.is_some() {}
                    total_affected += guard.conn.total_changes().saturating_sub(before) as usize;
                } else {
                    total_affected += stmt.execute(params_from_iter(converted.iter()))?;
                }
            }
            if started_tx {
                guard.conn.execute_batch("COMMIT")?;
            }
            Ok(total_affected)
        })();
        if exec_res.is_err() && started_tx && !guard.conn.is_autocommit() {
            let _ = guard.conn.execute_batch("ROLLBACK");
        }
        drop(guard);

        let (touched_tables, saw_ddl) = {
            let mut st = self
                .authorizer_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (std::mem::take(&mut st.touched_tables), st.saw_ddl)
        };
        if saw_ddl {
            self.validated_local_dml.clear();
        }
        let rows_affected = exec_res?;
        Ok(LocalWriteResult {
            rows_affected,
            touched_tables,
        })
    }

    /// Executes a SQL batch against co-located local (non-synced) tables with a SQLite
    /// authorizer guard active.
    pub fn execute_local_batch(&mut self, sql: &str) -> Result<LocalWriteResult, SqliteError> {
        let guard = install_local_authorizer(
            &mut self.conn,
            Arc::clone(&self.protected_catalog),
            Arc::clone(&self.authorizer_state),
        );
        let before = guard.conn.total_changes();
        let exec_res = guard.conn.execute_batch(sql).map_err(SqliteError::from);
        let rows_affected = guard.conn.total_changes().saturating_sub(before) as usize;
        drop(guard);

        // Unconditionally invalidate cached DML plans so DDL inside batches can never leave stale
        // cached validations behind.
        self.validated_local_dml.clear();

        let (violation, touched_tables, created_synced_triggers) = {
            let mut st = self
                .authorizer_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                st.violation.take(),
                std::mem::take(&mut st.touched_tables),
                std::mem::take(&mut st.created_synced_triggers),
            )
        };
        if let Some((table, action)) = violation {
            return Err(SqliteError::ProtectedTableWrite { table, action });
        }
        exec_res?;
        if !created_synced_triggers.is_empty() {
            validate_synced_triggers_on_conn(
                &self.conn,
                &self.schema,
                &self.protected_catalog,
                &created_synced_triggers,
                true,
            )?;
        }
        Ok(LocalWriteResult {
            rows_affected,
            touched_tables,
        })
    }

    /// Runs `f` inside an `IMMEDIATE` SQLite transaction with the local-table authorizer guard
    /// active, returning `(result, touched_tables)` on commit.
    pub fn with_local_tx<F, T>(&mut self, f: F) -> Result<(T, BTreeSet<String>), SqliteError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T, SqliteError>,
    {
        let state = Arc::clone(&self.authorizer_state);
        let protected = Arc::clone(&self.protected_catalog);
        let schema = self.schema.clone();
        let guard = install_local_authorizer(
            &mut self.conn,
            Arc::clone(&protected),
            Arc::clone(&state),
        );
        let tx_res: Result<T, SqliteError> = (|| {
            let tx = guard
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let val = f(&tx)?;
            let created_synced_triggers = {
                let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((table, action)) = st.violation.take() {
                    return Err(SqliteError::ProtectedTableWrite { table, action });
                }
                std::mem::take(&mut st.created_synced_triggers)
            };
            if !created_synced_triggers.is_empty() {
                validate_synced_triggers_on_conn(
                    &tx,
                    &schema,
                    &protected,
                    &created_synced_triggers,
                    false,
                )?;
            }
            tx.commit()?;
            Ok(val)
        })();
        drop(guard);

        // Unconditionally invalidate cached DML plans so DDL inside local transactions can never
        // leave stale cached validations behind.
        self.validated_local_dml.clear();

        let (violation, touched_tables) = {
            let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
            (st.violation.take(), std::mem::take(&mut st.touched_tables))
        };
        if let Some((table, action)) = violation {
            return Err(SqliteError::ProtectedTableWrite { table, action });
        }
        let val = tx_res?;
        Ok((val, touched_tables))
    }

    /// Returns the configured byte budget for the SQLite channel disk cache.
    pub fn channel_cache_max_bytes(&self) -> u64 {
        self.channel_cache_max_bytes
    }

    /// Configures the byte budget for the SQLite channel disk cache (`0` disables caching and
    /// clears any existing cached entries).
    pub fn set_channel_cache_max_bytes(&mut self, max_bytes: u64) {
        self.channel_cache_max_bytes = max_bytes;
        if max_bytes == 0 {
            let _ = self.clear_channel_cache();
        }
    }

    fn next_cache_used_at(&self) -> i64 {
        let now = now_ms();
        let prev = self.last_cache_used_at.get();
        let next = if now > prev {
            now
        } else {
            prev.saturating_add(1)
        };
        self.last_cache_used_at.set(next);
        next
    }

    /// Reads the cached binary state and generation for `channel`, updating its `used_at`
    /// timestamp for LRU eviction when found.
    pub fn read_channel_cache(&self, channel: &str) -> Result<Option<ChannelCacheEntry>, SqliteError> {
        if self.channel_cache_max_bytes == 0 {
            return Ok(None);
        }
        let entry = read_channel_cache_on_conn(&self.conn, channel)?;
        if entry.is_some() {
            self.touch_channel_cache(channel)?;
        }
        Ok(entry)
    }

    /// Updates `used_at` for an existing cached channel entry (LRU touch).
    pub fn touch_channel_cache(&self, channel: &str) -> Result<(), SqliteError> {
        let used_at = self.next_cache_used_at();
        let mut stmt = self.conn.prepare_cached(SQL_CHANNEL_CACHE_TOUCH)?;
        stmt.execute(params![used_at, channel])?;
        Ok(())
    }

    fn run_in_channel_cache_tx<T>(
        &self,
        savepoint: &str,
        f: impl FnOnce(&Connection) -> Result<T, SqliteError>,
    ) -> Result<T, SqliteError> {
        if self.conn.is_autocommit() {
            let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
            let out = f(&tx)?;
            tx.commit()?;
            Ok(out)
        } else {
            self.conn
                .execute_batch(&format!("SAVEPOINT {savepoint}"))?;
            match f(&self.conn) {
                Ok(out) => {
                    self.conn
                        .execute_batch(&format!("RELEASE SAVEPOINT {savepoint}"))?;
                    Ok(out)
                }
                Err(err) => {
                    let _ = self.conn.execute_batch(&format!(
                        "ROLLBACK TO SAVEPOINT {savepoint}; RELEASE SAVEPOINT {savepoint};"
                    ));
                    Err(err)
                }
            }
        }
    }

    fn enforce_channel_cache_lru_in_tx(
        &self,
        tx: &Connection,
        keep_channel: &str,
    ) -> Result<(), SqliteError> {
        let max_bytes = self.channel_cache_max_bytes;
        let total_bytes: i64 = {
            let mut stmt = tx.prepare_cached(SQL_CHANNEL_CACHE_TOTAL_BYTES)?;
            stmt.query_row([], |row| row.get(0))?
        };
        let total_u64 = u64::try_from(total_bytes.max(0)).unwrap_or(0);
        if total_u64 <= max_bytes {
            return Ok(());
        }

        let mut excess = total_u64 - max_bytes;
        let mut victims: Vec<String> = Vec::new();
        {
            let mut stmt = tx.prepare_cached(SQL_CHANNEL_CACHE_EVICT_CANDIDATES)?;
            let mut rows = stmt.query(params![keep_channel])?;
            while excess > 0 {
                let Some(row) = rows.next()? else {
                    break;
                };
                let victim_channel: String = row.get(0)?;
                let victim_bytes: i64 = row.get(1)?;
                let victim_u64 = u64::try_from(victim_bytes.max(0)).unwrap_or(0);
                victims.push(victim_channel);
                excess = excess.saturating_sub(victim_u64);
            }
        }
        if !victims.is_empty() {
            let mut del_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_DELETE)?;
            let mut del_slices = tx.prepare_cached(SQL_CHANNEL_SLICES_DELETE_CHANNEL)?;
            for victim in victims {
                del_cache.execute(params![victim])?;
                del_slices.execute(params![victim])?;
            }
        }
        Ok(())
    }

    /// Reads the cached binary state, generation, synced `seq`, and `used_at` for `channel`.
    pub fn read_channel_cache_record(
        &self,
        channel: &str,
    ) -> Result<Option<ChannelCacheRecord>, SqliteError> {
        if self.channel_cache_max_bytes == 0 {
            return Ok(None);
        }
        let mut stmt = self.conn.prepare_cached(SQL_CHANNEL_CACHE_SELECT_RECORD)?;
        let record = stmt
            .query_row(params![channel], |row| {
                Ok(ChannelCacheRecord {
                    generation: row.get(0)?,
                    seq: row.get(1)?,
                    used_at: row.get(2)?,
                    state: row.get(3)?,
                })
            })
            .optional()?;
        Ok(record)
    }

    /// Inspects cached `(generation, seq, bytes)` metadata for `digests` (`(channel, generation, seq)`)
    /// using a single read-only scan, and when `slice` is `Some(s)`, records `(channel, s)` in
    /// `__warpsync_channel_slices` in **at most one** batched `IMMEDIATE` transaction for channels
    /// that are already cached and up-to-date (`cached.generation == digest.generation && cached.seq >= digest.seq`)
    /// but not yet tagged for `s`.
    ///
    /// Performs **zero** SQLite write transactions on warm steady-state checks (or when `slice` is `None`).
    pub fn prepare_channel_sync_digests(
        &self,
        slice: Option<&str>,
        digests: &[(String, String, i64)],
    ) -> Result<HashMap<String, ChannelCacheVersion>, SqliteError> {
        if self.channel_cache_max_bytes == 0 || digests.is_empty() {
            return Ok(HashMap::new());
        }
        let mut out = HashMap::with_capacity(digests.len());
        let mut untagged_up_to_date: Vec<&str> = Vec::new();
        match slice {
            Some(slice_name) => {
                {
                    let mut stmt = self
                        .conn
                        .prepare_cached(SQL_CHANNEL_CACHE_SELECT_VERSION_WITH_SLICE)?;
                    for (channel, digest_gen, digest_seq) in digests {
                        if out.contains_key(channel) {
                            continue;
                        }
                        if let Some((version, already_tagged)) = stmt
                            .query_row(params![channel, slice_name], |row| {
                                let bytes: i64 = row.get(2)?;
                                let tagged: bool = row.get(3)?;
                                Ok((
                                    ChannelCacheVersion {
                                        generation: row.get(0)?,
                                        seq: row.get(1)?,
                                        bytes: u64::try_from(bytes.max(0)).unwrap_or(0),
                                    },
                                    tagged,
                                ))
                            })
                            .optional()?
                        {
                            if !already_tagged
                                && version.generation == *digest_gen
                                && version.seq >= *digest_seq
                            {
                                untagged_up_to_date.push(channel.as_str());
                            }
                            out.insert(channel.clone(), version);
                        }
                    }
                }
                if !untagged_up_to_date.is_empty() {
                    self.run_in_channel_cache_tx("_warpsync_channel_slices_batch_tag", |tx| {
                        let mut tag_stmt = tx.prepare_cached(SQL_CHANNEL_SLICES_INSERT_EXISTING)?;
                        for ch in untagged_up_to_date {
                            tag_stmt.execute(params![ch, slice_name])?;
                        }
                        Ok(())
                    })?;
                }
            }
            None => {
                let mut stmt = self
                    .conn
                    .prepare_cached(SQL_CHANNEL_CACHE_SELECT_VERSION)?;
                for (channel, _, _) in digests {
                    if out.contains_key(channel) {
                        continue;
                    }
                    if let Some(version) = stmt
                        .query_row(params![channel], |row| {
                            let bytes: i64 = row.get(2)?;
                            Ok(ChannelCacheVersion {
                                generation: row.get(0)?,
                                seq: row.get(1)?,
                                bytes: u64::try_from(bytes.max(0)).unwrap_or(0),
                            })
                        })
                        .optional()?
                    {
                        out.insert(channel.clone(), version);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Reads `(generation, seq, bytes)` metadata for the requested channels without loading blobs.
    pub fn channel_cache_versions(
        &self,
        channels: &[String],
    ) -> Result<HashMap<String, ChannelCacheVersion>, SqliteError> {
        if self.channel_cache_max_bytes == 0 || channels.is_empty() {
            return Ok(HashMap::new());
        }
        let mut out = HashMap::with_capacity(channels.len());
        let mut stmt = self
            .conn
            .prepare_cached(SQL_CHANNEL_CACHE_SELECT_VERSION)?;
        for channel in channels {
            if out.contains_key(channel) {
                continue;
            }
            if let Some(version) = stmt
                .query_row(params![channel], |row| {
                    let bytes: i64 = row.get(2)?;
                    Ok(ChannelCacheVersion {
                        generation: row.get(0)?,
                        seq: row.get(1)?,
                        bytes: u64::try_from(bytes.max(0)).unwrap_or(0),
                    })
                })
                .optional()?
            {
                out.insert(channel.clone(), version);
            }
        }
        Ok(out)
    }

    /// Associates an already-cached `channel` with `slice` idempotently.
    ///
    /// No-ops if `channel` is not present in `__warpsync_channel_cache` or caching is disabled.
    pub fn tag_channel_slice(&self, channel: &str, slice: &str) -> Result<(), SqliteError> {
        if self.channel_cache_max_bytes == 0 {
            return Ok(());
        }
        let mut stmt = self
            .conn
            .prepare_cached(SQL_CHANNEL_SLICES_INSERT_EXISTING)?;
        stmt.execute(params![channel, slice])?;
        Ok(())
    }

    /// Writes (upserts) a channel's cached generation and binary state, enforcing the configured
    /// `channel_cache_max_bytes` budget via metadata-only LRU eviction.
    ///
    /// Preserves existing `seq` when `generation` matches (resets `seq` to `0` if `generation`
    /// changed) and preserves existing `__warpsync_channel_slices` ownership rows.
    ///
    /// - If `channel_cache_max_bytes == 0`, returns `Ok(())` immediately without starting a write
    ///   transaction.
    /// - If `state.len() as u64 > channel_cache_max_bytes`, deletes any existing entry for
    ///   `channel` without disturbing other cached entries and returns `Ok(())`.
    pub fn write_channel_cache(
        &self,
        channel: &str,
        generation: &str,
        state: &[u8],
    ) -> Result<(), SqliteError> {
        if self.channel_cache_max_bytes == 0 {
            return Ok(());
        }
        self.run_in_channel_cache_tx("_warpsync_channel_cache_write", |tx| {
            self.write_channel_cache_in_tx(tx, channel, generation, state)
        })
    }

    fn write_channel_cache_in_tx(
        &self,
        tx: &Connection,
        channel: &str,
        generation: &str,
        state: &[u8],
    ) -> Result<(), SqliteError> {
        let max_bytes = self.channel_cache_max_bytes;
        let entry_bytes = state.len() as u64;
        if entry_bytes > max_bytes {
            let mut del_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_DELETE)?;
            del_cache.execute(params![channel])?;
            let mut del_slices = tx.prepare_cached(SQL_CHANNEL_SLICES_DELETE_CHANNEL)?;
            del_slices.execute(params![channel])?;
            return Ok(());
        }

        let bytes_i64 = i64::try_from(entry_bytes).map_err(|_| {
            SqliteError::InvalidSchema(format!(
                "channel cache entry size {} exceeds SQLite i64 range",
                entry_bytes
            ))
        })?;
        let used_at = self.next_cache_used_at();
        {
            let mut stmt = tx.prepare_cached(SQL_CHANNEL_CACHE_UPSERT_PRESERVE_SEQ)?;
            stmt.execute(params![channel, generation, bytes_i64, used_at, state])?;
        }

        self.enforce_channel_cache_lru_in_tx(tx, channel)
    }

    /// Writes a slice-synced channel payload with explicit `seq` and optional `owner_slice` tag,
    /// enforcing the configured `channel_cache_max_bytes` LRU budget.
    ///
    /// Returns `Ok(false)` if caching is disabled (`channel_cache_max_bytes == 0`) or `state`
    /// exceeds `channel_cache_max_bytes`.
    pub fn write_synced_channel_cache(
        &self,
        channel: &str,
        owner_slice: Option<&str>,
        generation: &str,
        seq: i64,
        state: &[u8],
    ) -> Result<bool, SqliteError> {
        Ok(self.write_synced_channel_cache_checked(
            channel,
            owner_slice,
            generation,
            seq,
            state,
            None,
        )? == SyncedChannelCacheWrite::Written)
    }

    /// Writes a slice-synced channel payload with optional optimistic concurrency check on
    /// `expected_used_at`: when `Some(expected)` is supplied, checks inside the `IMMEDIATE`
    /// transaction that the row's current `used_at` matches `expected` (`None` if row was absent)
    /// and returns [`SyncedChannelCacheWrite::Conflict`] without overwriting if a concurrent
    /// local write modified the row.
    pub fn write_synced_channel_cache_checked(
        &self,
        channel: &str,
        owner_slice: Option<&str>,
        generation: &str,
        seq: i64,
        state: &[u8],
        expected_used_at: Option<Option<i64>>,
    ) -> Result<SyncedChannelCacheWrite, SqliteError> {
        let max_bytes = self.channel_cache_max_bytes;
        if max_bytes == 0 {
            return Ok(SyncedChannelCacheWrite::Skipped);
        }
        let entry_bytes = state.len() as u64;
        if entry_bytes > max_bytes {
            return Ok(SyncedChannelCacheWrite::Skipped);
        }
        let bytes_i64 = i64::try_from(entry_bytes).map_err(|_| {
            SqliteError::InvalidSchema(format!(
                "channel cache entry size {} exceeds SQLite i64 range",
                entry_bytes
            ))
        })?;

        self.run_in_channel_cache_tx("_warpsync_channel_cache_synced_write", |tx| {
            if let Some(expected) = expected_used_at {
                let current: Option<i64> = {
                    let mut stmt = tx.prepare_cached(SQL_CHANNEL_CACHE_SELECT_USED_AT)?;
                    stmt.query_row(params![channel], |row| row.get(0))
                        .optional()?
                };
                if current != expected {
                    return Ok(SyncedChannelCacheWrite::Conflict);
                }
            }
            let used_at = self.next_cache_used_at();
            {
                let mut stmt = tx.prepare_cached(SQL_CHANNEL_CACHE_UPSERT_SYNCED)?;
                stmt.execute(params![channel, generation, seq, bytes_i64, used_at, state])?;
            }
            if let Some(slice) = owner_slice {
                let mut tag_stmt = tx.prepare_cached(SQL_CHANNEL_SLICES_INSERT)?;
                tag_stmt.execute(params![channel, slice])?;
            }
            self.enforce_channel_cache_lru_in_tx(tx, channel)?;
            Ok(SyncedChannelCacheWrite::Written)
        })
    }

    /// Atomically removes `slice` ownership from `__warpsync_channel_slices` and deletes from
    /// `__warpsync_channel_cache` every channel that no longer has any owning slice.
    ///
    /// Returns the list of channel names whose cache rows were actually deleted.
    pub fn remove_channels_for_slice(&self, slice: &str) -> Result<Vec<String>, SqliteError> {
        self.run_in_channel_cache_tx("_warpsync_channel_slices_remove", |tx| {
            let candidates: Vec<String> = {
                let mut stmt = tx.prepare_cached(SQL_CHANNEL_SLICES_SELECT_BY_SLICE)?;
                let rows = stmt.query_map(params![slice], |row| row.get::<_, String>(0))?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            if candidates.is_empty() {
                return Ok(Vec::new());
            }
            {
                let mut del_slice = tx.prepare_cached(SQL_CHANNEL_SLICES_DELETE_BY_SLICE)?;
                del_slice.execute(params![slice])?;
            }
            let mut has_any = tx.prepare_cached(SQL_CHANNEL_SLICES_HAS_ANY)?;
            let mut del_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_DELETE)?;
            let mut removed = Vec::new();
            for channel in candidates {
                let still_owned: Option<i64> =
                    has_any.query_row(params![&channel], |row| row.get(0)).optional()?;
                if still_owned.is_none() {
                    let deleted = del_cache.execute(params![&channel])?;
                    if deleted > 0 {
                        removed.push(channel);
                    }
                }
            }
            Ok(removed)
        })
    }

    /// Removes the cached entry and slice ownership rows for `channel`, if present.
    pub fn remove_channel_cache(&self, channel: &str) -> Result<(), SqliteError> {
        self.run_in_channel_cache_tx("_warpsync_channel_cache_remove", |tx| {
            let mut del_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_DELETE)?;
            del_cache.execute(params![channel])?;
            let mut del_slices = tx.prepare_cached(SQL_CHANNEL_SLICES_DELETE_CHANNEL)?;
            del_slices.execute(params![channel])?;
            Ok(())
        })
    }

    /// Atomically removes the cached entries and slice ownership rows for all `channels` in one
    /// transaction.
    pub fn remove_channel_caches(&self, channels: &[String]) -> Result<(), SqliteError> {
        if channels.is_empty() {
            return Ok(());
        }
        self.run_in_channel_cache_tx("_warpsync_channel_cache_remove_batch", |tx| {
            let mut del_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_DELETE)?;
            let mut del_slices = tx.prepare_cached(SQL_CHANNEL_SLICES_DELETE_CHANNEL)?;
            for channel in channels {
                del_cache.execute(params![channel])?;
                del_slices.execute(params![channel])?;
            }
            Ok(())
        })
    }

    /// Removes all entries and slice ownership rows from the channel disk cache.
    pub fn clear_channel_cache(&self) -> Result<(), SqliteError> {
        self.run_in_channel_cache_tx("_warpsync_channel_cache_clear", |tx| {
            let mut clear_cache = tx.prepare_cached(SQL_CHANNEL_CACHE_CLEAR)?;
            clear_cache.execute([])?;
            let mut clear_slices = tx.prepare_cached(SQL_CHANNEL_SLICES_CLEAR)?;
            clear_slices.execute([])?;
            Ok(())
        })
    }

    /// Reads all currently visible rows across every table in the schema.
    pub fn read_all_rows(&self) -> Result<BTreeMap<RowKey, RowMap>, SqliteError> {
        let mut out = BTreeMap::new();
        for table in &self.schema.tables {
            let Some(cache) = self.table_stmts.get(&table.name) else {
                continue;
            };
            let mut stmt = self.conn.prepare_cached(&cache.select_all_sql)?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                let mut map = RowMap::new();
                if cache.includes_id {
                    map.insert("id".to_string(), serde_json::Value::String(id.clone()));
                }
                for (i, col) in cache.data_cols.iter().enumerate() {
                    let val_ref = row.get_ref(i + 1)?;
                    let json_val = sqlite_to_json_typed(col.col_type, val_ref)?;
                    map.insert(col.name.clone(), json_val);
                }
                out.insert(RowKey::new(cache.name.clone(), id), map);
            }
        }
        Ok(out)
    }
}

type LoadedDbState = (
    HashSet<String>,
    HashMap<String, Cursor>,
    HashMap<String, PendingEntry>,
    BackupMap,
);

fn load_state_from_db(conn: &Connection) -> Result<LoadedDbState, SqliteError> {
    let active_slices: HashSet<String> = {
        let mut stmt = conn.prepare_cached(SQL_SELECT_ACTIVE_SLICES)?;
        let iter = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut set = HashSet::new();
        for item in iter {
            set.insert(item?);
        }
        set
    };

    let cursors: HashMap<String, Cursor> = {
        let mut stmt = conn.prepare_cached(SQL_SELECT_ALL_CURSORS)?;
        let iter = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
        })?;
        let mut map = HashMap::new();
        for item in iter {
            let (slice, cursor) = item?;
            map.insert(slice, cursor);
        }
        map
    };

    let pending_requests: HashMap<String, PendingEntry> = {
        let mut stmt = conn.prepare_cached(SQL_PENDING_SELECT_ALL_ORDERED)?;
        let iter = stmt.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, i64>(7)?,
            ))
        })?;
        let mut map = HashMap::new();
        for item in iter {
            let (seq, rid, slice, ops_json, created_at_ms, payload_json, before_json, acked) =
                item?;
            let ops: Vec<RowOp> = serde_json::from_str(&ops_json)?;
            let payload = payload_json
                .map(|raw| serde_json::from_str(&raw))
                .transpose()?;
            let before = before_json
                .map(|raw| serde_json::from_str(&raw))
                .transpose()?;
            map.insert(
                rid,
                PendingEntry {
                    seq,
                    slice,
                    ops,
                    created_at_ms,
                    payload,
                    before,
                    acked: acked != 0,
                },
            );
        }
        map
    };

    let base_backup: BackupMap = {
        let mut stmt = conn.prepare_cached(SQL_BACKUP_SELECT_ALL)?;
        let iter = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        let mut map: BackupMap = HashMap::new();
        for item in iter {
            let (table_name, row_id, row_json) = item?;
            let entry = match row_json {
                None => BackupEntry::Missing,
                Some(raw) => BackupEntry::JsonRow(serde_json::from_str(&raw)?),
            };
            map.entry(table_name).or_default().insert(row_id, entry);
        }
        map
    };

    Ok((active_slices, cursors, pending_requests, base_backup))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn table_has_rows(conn: &Connection, sql: &str) -> Result<bool, SqliteError> {
    let mut stmt = conn.prepare_cached(sql)?;
    let exists: i64 = stmt.query_row([], |row| row.get(0))?;
    Ok(exists != 0)
}

/// Binds full `INSERT OR REPLACE` parameters in lockstep by walking sorted `cache.data_cols`
/// (or `cache.source_order` for aliased wire rows) and `row.iter()` (O(C) two-pointer merge),
/// reusing `json_bufs` across rows for `ColumnType::Json`.
/// Returns `Ok(false)` if a column with `default_sql` is omitted and needs `upsert_row_subset`.
fn bind_full_upsert_params(
    stmt: &mut Statement<'_>,
    cache: &TableStmtCache,
    id: &str,
    row: &RowMap,
    key_mode: KeyMode,
    json_bufs: &mut [Vec<u8>],
) -> Result<bool, SqliteError> {
    stmt.raw_bind_parameter(1, id)?;
    let mut row_iter = row.iter().peekable();
    if key_mode == KeyMode::Local || !cache.has_col_aliases {
        for (idx, col) in cache.data_cols.iter().enumerate() {
            let val_opt = loop {
                match row_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(col.name.as_str()) {
                        Ordering::Less => {
                            row_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            row_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };

            let bind_idx = idx + 2;
            if let Some(val) = val_opt {
                if col.col_type == ColumnType::Json && !val.is_null() {
                    let slot = cache.json_col_slot[idx];
                    let buf = &mut json_bufs[slot];
                    buf.clear();
                    serde_json::to_writer(&mut *buf, val)?;
                    stmt.raw_bind_parameter(
                        bind_idx,
                        ToSqlOutput::Borrowed(ValueRef::Text(buf.as_slice())),
                    )?;
                } else {
                    let sql_val = json_to_sql_output(&cache.name, &col.name, col.col_type, val)?;
                    stmt.raw_bind_parameter(bind_idx, sql_val)?;
                }
            } else if col.default_sql.is_some() {
                return Ok(false);
            } else {
                stmt.raw_bind_parameter(bind_idx, Null)?;
            }
        }
    } else {
        for &idx in &cache.source_order {
            let col = &cache.data_cols[idx];
            let wire_key = col.source_name();
            let val_opt = loop {
                match row_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(wire_key) {
                        Ordering::Less => {
                            row_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            row_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };

            let bind_idx = idx + 2;
            if let Some(val) = val_opt {
                if col.col_type == ColumnType::Json && !val.is_null() {
                    let slot = cache.json_col_slot[idx];
                    let buf = &mut json_bufs[slot];
                    buf.clear();
                    serde_json::to_writer(&mut *buf, val)?;
                    stmt.raw_bind_parameter(
                        bind_idx,
                        ToSqlOutput::Borrowed(ValueRef::Text(buf.as_slice())),
                    )?;
                } else {
                    let sql_val = json_to_sql_output(&cache.name, &col.name, col.col_type, val)?;
                    stmt.raw_bind_parameter(bind_idx, sql_val)?;
                }
            } else if col.default_sql.is_some() {
                return Ok(false);
            } else {
                stmt.raw_bind_parameter(bind_idx, Null)?;
            }
        }
    }
    Ok(true)
}

fn upsert_row_subset(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    id: &str,
    row: &RowMap,
    key_mode: KeyMode,
    sql_buf: &mut String,
) -> Result<(), SqliteError> {
    let mut scratch: Vec<ToSqlOutput<'_>> = Vec::with_capacity(cache.data_cols.len() + 1);
    scratch.push(ToSqlOutput::Borrowed(ValueRef::Text(id.as_bytes())));
    sql_buf.clear();
    let _ = write!(sql_buf, "INSERT OR REPLACE INTO \"{}\" (\"id\"", cache.name);

    let mut row_iter = row.iter().peekable();
    if key_mode == KeyMode::Local || !cache.has_col_aliases {
        for col in &cache.data_cols {
            let val_opt = loop {
                match row_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(col.name.as_str()) {
                        Ordering::Less => {
                            row_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            row_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };
            if let Some(val) = val_opt {
                let _ = write!(sql_buf, ", \"{}\"", col.name);
                scratch.push(json_to_sql_output(&cache.name, &col.name, col.col_type, val)?);
            }
        }
    } else {
        for &idx in &cache.source_order {
            let col = &cache.data_cols[idx];
            let wire_key = col.source_name();
            let val_opt = loop {
                match row_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(wire_key) {
                        Ordering::Less => {
                            row_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            row_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };
            if let Some(val) = val_opt {
                let _ = write!(sql_buf, ", \"{}\"", col.name);
                scratch.push(json_to_sql_output(&cache.name, &col.name, col.col_type, val)?);
            }
        }
    }
    sql_buf.push_str(") VALUES (?1");
    for i in 2..=scratch.len() {
        let _ = write!(sql_buf, ", ?{i}");
    }
    sql_buf.push(')');

    let mut stmt = tx.prepare_cached(sql_buf)?;
    stmt.execute(params_from_iter(scratch.iter()))?;
    Ok(())
}

fn upsert_row(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    id: &str,
    row: &RowMap,
    key_mode: KeyMode,
    json_bufs: &mut Vec<Vec<u8>>,
    sql_buf: &mut String,
) -> Result<(), SqliteError> {
    if json_bufs.len() < cache.json_col_count {
        json_bufs.resize_with(cache.json_col_count, || Vec::with_capacity(256));
    }
    let mut stmt = tx.prepare_cached(&cache.upsert_sql)?;
    if bind_full_upsert_params(&mut stmt, cache, id, row, key_mode, json_bufs)? {
        stmt.raw_execute()?;
        Ok(())
    } else {
        drop(stmt);
        upsert_row_subset(tx, cache, id, row, key_mode, sql_buf)
    }
}

/// Applies a partial field patch to `(cache.name, id)`.
/// Returns `Ok(true)` if an existing row was updated in place, `Ok(false)` if a new row was inserted.
fn patch_row(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    id: &str,
    fields: &RowMap,
    key_mode: KeyMode,
    sql_buf: &mut String,
) -> Result<bool, SqliteError> {
    let mut matched_cols: Vec<&str> = Vec::with_capacity(fields.len());
    let mut all_params: Vec<ToSqlOutput<'_>> = Vec::with_capacity(fields.len() + 1);
    all_params.push(ToSqlOutput::Borrowed(ValueRef::Text(id.as_bytes())));

    let mut field_iter = fields.iter().peekable();
    if key_mode == KeyMode::Local || !cache.has_col_aliases {
        for col in &cache.data_cols {
            let val_opt = loop {
                match field_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(col.name.as_str()) {
                        Ordering::Less => {
                            field_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            field_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };
            if let Some(val) = val_opt {
                matched_cols.push(col.name.as_str());
                all_params.push(json_to_sql_output(&cache.name, &col.name, col.col_type, val)?);
            }
        }
    } else {
        for &idx in &cache.source_order {
            let col = &cache.data_cols[idx];
            let wire_key = col.source_name();
            let val_opt = loop {
                match field_iter.peek() {
                    Some(&(k, v)) => match k.as_str().cmp(wire_key) {
                        Ordering::Less => {
                            field_iter.next();
                        }
                        Ordering::Equal => {
                            let val = v;
                            field_iter.next();
                            break Some(val);
                        }
                        Ordering::Greater => break None,
                    },
                    None => break None,
                }
            };
            if let Some(val) = val_opt {
                matched_cols.push(col.name.as_str());
                all_params.push(json_to_sql_output(&cache.name, &col.name, col.col_type, val)?);
            }
        }
    }

    if matched_cols.is_empty() {
        let exists: Option<i64> = {
            let mut exists_stmt = tx.prepare_cached(&cache.exists_row_sql)?;
            exists_stmt
                .query_row(params![id], |row| row.get(0))
                .optional()?
        };
        if exists.is_none() {
            let mut insert_stmt = tx.prepare_cached(&cache.insert_id_only_sql)?;
            insert_stmt.execute(params![id])?;
            return Ok(false);
        }
        return Ok(true);
    }

    // Attempt UPDATE first so existing NOT NULL columns not included in `fields` are preserved.
    sql_buf.clear();
    let _ = write!(sql_buf, "UPDATE \"{}\" SET ", cache.name);
    for (idx, col_name) in matched_cols.iter().enumerate() {
        if idx > 0 {
            sql_buf.push_str(", ");
        }
        let _ = write!(sql_buf, "\"{col_name}\" = ?{}", idx + 2);
    }
    sql_buf.push_str(" WHERE \"id\" = ?1");

    let updated = {
        let mut update_stmt = tx.prepare_cached(sql_buf)?;
        update_stmt.execute(params_from_iter(all_params.iter()))?
    };
    if updated > 0 {
        return Ok(true);
    }

    sql_buf.clear();
    let _ = write!(sql_buf, "INSERT INTO \"{}\" (\"id\"", cache.name);
    for col_name in &matched_cols {
        let _ = write!(sql_buf, ", \"{col_name}\"");
    }
    sql_buf.push_str(") VALUES (?1");
    for i in 2..=all_params.len() {
        let _ = write!(sql_buf, ", ?{i}");
    }
    sql_buf.push(')');

    let mut insert_stmt = tx.prepare_cached(sql_buf)?;
    match insert_stmt.execute(params_from_iter(all_params.iter())) {
        Ok(_) => Ok(false),
        // A patch replayed over a snapshot may be for a row deleted before the snapshot read it.
        // The delete follows, so there is nothing to create.
        Err(rusqlite::Error::SqliteFailure(err, _))
            if err.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_NOTNULL =>
        {
            Ok(false)
        }
        Err(err) => Err(err.into()),
    }
}

fn delete_row(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    id: &str,
) -> Result<(), SqliteError> {
    let mut stmt = tx.prepare_cached(&cache.delete_row_sql)?;
    stmt.execute(params![id])?;
    Ok(())
}

fn apply_row_op(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    op: &RowOp,
    key_mode: KeyMode,
    json_bufs: &mut Vec<Vec<u8>>,
    sql_buf: &mut String,
) -> Result<(), SqliteError> {
    match op {
        RowOp::Upsert { id, row, .. } => {
            upsert_row(tx, cache, id, row, key_mode, json_bufs, sql_buf)
        }
        RowOp::Patch { id, fields, .. } => {
            patch_row(tx, cache, id, fields, key_mode, sql_buf)?;
            Ok(())
        }
        RowOp::Delete { id, .. } => delete_row(tx, cache, id),
    }
}

/// Reads one row of a synced table as it is visible now, keyed by local column name.
fn read_row_local(
    conn: &Connection,
    cache: &TableStmtCache,
    id: &str,
) -> Result<Option<RowMap>, SqliteError> {
    let mut stmt = conn.prepare_cached(&cache.select_row_sql)?;
    let mut rows = stmt.query(params![id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let mut map = RowMap::new();
    if cache.includes_id {
        map.insert("id".to_string(), JsonValue::String(id.to_string()));
    }
    for (i, col) in cache.data_cols.iter().enumerate() {
        map.insert(
            col.name.clone(),
            sqlite_to_json_typed(col.col_type, row.get_ref(i + 1)?)?,
        );
    }
    Ok(Some(map))
}

/// Decodes an in-memory base backup (`[id, data_cols...]`) the same way [`read_row_local`]
/// decodes a live row, so the two compare equal when nothing changed.
fn raw_backup_to_row(
    cache: &TableStmtCache,
    id: &str,
    vals: &[RusqliteValue],
) -> Result<RowMap, SqliteError> {
    let mut map = RowMap::new();
    if cache.includes_id {
        map.insert("id".to_string(), JsonValue::String(id.to_string()));
    }
    for (i, col) in cache.data_cols.iter().enumerate() {
        let value = vals.get(i + 1).map(ValueRef::from).unwrap_or(ValueRef::Null);
        map.insert(col.name.clone(), sqlite_to_json_typed(col.col_type, value)?);
    }
    Ok(map)
}

/// Keeps only the fields `op` changes. A delete changes the whole row, so it keeps everything.
fn project_onto_op(mut row: RowMap, op: &RowOp) -> RowMap {
    match op {
        RowOp::Upsert { row: fields, .. } | RowOp::Patch { fields, .. } => {
            row.retain(|name, _| fields.contains_key(name));
            row
        }
        RowOp::Delete { .. } => row,
    }
}

/// Reads `(cache.name, id)` from SQLite once, writes a durable crash-recovery JSON backup into
/// `_sync_base_backup` without parsing/re-serializing `ColumnType::Json` columns, and returns the
/// in-memory `BackupEntry::RawRow` (or `Missing`) for zero-parse restore.
fn backup_row_to_db(
    tx: &Transaction<'_>,
    cache: &TableStmtCache,
    id: &str,
    json_buf: &mut Vec<u8>,
) -> Result<BackupEntry, SqliteError> {
    let entry = {
        let mut stmt = tx.prepare_cached(&cache.select_row_sql)?;
        let mut rows = stmt.query(params![id])?;
        if let Some(row) = rows.next()? {
            let total_cols = cache.data_cols.len() + 1;
            let mut raw_vals = Vec::with_capacity(total_cols);
            raw_vals.push(row.get_ref(0)?.into());

            json_buf.clear();
            json_buf.push(b'{');
            let mut first = true;
            if cache.includes_id {
                json_buf.extend_from_slice(b"\"id\":");
                serde_json::to_writer(&mut *json_buf, id)?;
                first = false;
            }
            for (i, col) in cache.data_cols.iter().enumerate() {
                let val_ref = row.get_ref(i + 1)?;
                raw_vals.push(val_ref.into());
                if !first {
                    json_buf.push(b',');
                }
                first = false;
                json_buf.push(b'"');
                json_buf.extend_from_slice(col.name.as_bytes());
                json_buf.extend_from_slice(b"\":");
                write_sqlite_val_as_json(col.col_type, val_ref, json_buf)?;
            }
            json_buf.push(b'}');
            Some(raw_vals)
        } else {
            None
        }
    };

    let mut insert_stmt = tx.prepare_cached(SQL_BACKUP_INSERT)?;
    match entry {
        Some(raw_vals) => {
            insert_stmt.execute(params![
                &cache.name,
                id,
                ToSqlOutput::Borrowed(ValueRef::Text(json_buf.as_slice()))
            ])?;
            Ok(BackupEntry::RawRow(raw_vals))
        }
        None => {
            insert_stmt.execute(params![&cache.name, id, Option::<&str>::None])?;
            Ok(BackupEntry::Missing)
        }
    }
}

fn should_skip_restore(
    table_name: &str,
    row_id: &str,
    tx_ops: &[RowOp],
    single_active_slice: bool,
) -> bool {
    for op in tx_ops {
        if op.table() == table_name && op.id() == row_id {
            return match op {
                RowOp::Upsert { .. } => true,
                RowOp::Delete { .. } => single_active_slice,
                RowOp::Patch { .. } => false,
            };
        }
    }
    false
}

/// Restores every backed-up `(table_name, row_id)` directly from the in-memory `base_backup`
/// (skipping keys immediately overwritten by `skip_for_tx`) and clears `_sync_base_backup`.
#[allow(clippy::too_many_arguments)]
fn restore_base_from_backup(
    tx: &Transaction<'_>,
    table_stmts: &HashMap<String, TableStmtCache>,
    base_backup: &BackupMap,
    skip_for_tx: Option<(&[RowOp], bool)>,
    json_bufs: &mut Vec<Vec<u8>>,
    sql_buf: &mut String,
) -> Result<(), SqliteError> {
    if base_backup.is_empty() {
        return Ok(());
    }

    for (table_name, rows) in base_backup {
        let Some(cache) = table_stmts.get(table_name) else {
            continue;
        };
        for (row_id, entry) in rows {
            if let Some((tx_ops, single_active_slice)) = skip_for_tx {
                if should_skip_restore(table_name, row_id, tx_ops, single_active_slice) {
                    continue;
                }
            }
            match entry {
                BackupEntry::Missing => delete_row(tx, cache, row_id)?,
                BackupEntry::RawRow(vals) => {
                    let mut stmt = tx.prepare_cached(&cache.upsert_sql)?;
                    stmt.execute(params_from_iter(vals.iter()))?;
                }
                BackupEntry::JsonRow(map) => {
                    upsert_row(tx, cache, row_id, map, KeyMode::Local, json_bufs, sql_buf)?
                }
            }
        }
    }

    let mut del_stmt = tx.prepare_cached(SQL_BACKUP_DELETE_ALL)?;
    del_stmt.execute([])?;
    Ok(())
}

/// Replays all matching pending optimistic mutations for currently active slices in `seq ASC` order,
/// copying each touched base row into `_sync_base_backup` and returning the new in-memory `BackupMap`.
#[allow(clippy::too_many_arguments)]
fn apply_pending_overlay_from_mem(
    tx: &Transaction<'_>,
    table_stmts: &HashMap<String, TableStmtCache>,
    active_slices: &HashSet<String>,
    pending_requests: &HashMap<String, PendingEntry>,
    json_bufs: &mut Vec<Vec<u8>>,
    backup_json_buf: &mut Vec<u8>,
    sql_buf: &mut String,
    mut include: impl FnMut(&str, &PendingEntry) -> bool,
) -> Result<BackupMap, SqliteError> {
    let mut active_entries: Vec<&PendingEntry> = pending_requests
        .iter()
        .filter_map(|(rid, entry)| {
            (include(rid, entry) && active_slices.contains(&entry.slice)).then_some(entry)
        })
        .collect();

    if active_entries.is_empty() {
        return Ok(BackupMap::new());
    }

    active_entries.sort_unstable_by_key(|e| e.seq);

    let mut next_backup: BackupMap = HashMap::new();

    for entry in active_entries {
        for op in &entry.ops {
            if let Some(cache) = table_stmts.get(op.table()) {
                let already_backed_up = next_backup
                    .get(&cache.name)
                    .is_some_and(|m| m.contains_key(op.id()));
                if !already_backed_up {
                    let backup_entry =
                        backup_row_to_db(tx, cache, op.id(), backup_json_buf)?;
                    next_backup
                        .entry(cache.name.clone())
                        .or_default()
                        .insert(op.id().to_string(), backup_entry);
                }
                apply_row_op(tx, cache, op, KeyMode::Local, json_bufs, sql_buf)?;
            }
        }
    }
    Ok(next_backup)
}

/// Deletes `(table_name, row_id)` from its typed table ONLY if no active slice still owns it in `_sync_slice_rows`.
fn delete_if_unowned(
    tx: &Transaction<'_>,
    table_stmts: &HashMap<String, TableStmtCache>,
    table_name: &str,
    row_id: &str,
) -> Result<bool, SqliteError> {
    let still_owned: Option<i64> = {
        let mut stmt = tx.prepare_cached(SQL_STILL_OWNED)?;
        stmt.query_row(params![table_name, row_id], |row| row.get(0))
            .optional()?
    };
    if still_owned.is_some() {
        return Ok(false);
    }
    if let Some(cache) = table_stmts.get(table_name) {
        delete_row(tx, cache, row_id)?;
        return Ok(true);
    }
    Ok(false)
}

/// The other slices that have caught up past `cursor`.
///
/// Slices catch up separately, and a row that moved between two of them, or is in both, has one
/// local copy. Changes are numbered in one order across slices, so a change at `cursor` is out of
/// date for a row that one of these slices has.
struct SlicesAhead<'a> {
    cursors: &'a HashMap<String, Cursor>,
    slice: &'a str,
    cursor: Cursor,
    /// Usually none, which saves looking up who owns each row.
    any: bool,
}

impl<'a> SlicesAhead<'a> {
    fn of(cursors: &'a HashMap<String, Cursor>, slice: &'a str, cursor: Cursor) -> Self {
        Self {
            cursors,
            slice,
            cursor,
            any: cursors.iter().any(|(other, at)| *at > cursor && other != slice),
        }
    }

    fn includes(&self, other: &str) -> bool {
        other != self.slice && self.cursors.get(other).is_some_and(|c| *c > self.cursor)
    }

    fn own(&self, conn: &Connection, table: &str, id: &str) -> Result<bool, SqliteError> {
        if !self.any {
            return Ok(false);
        }
        let mut stmt = conn.prepare_cached(SQL_SELECT_OWNERS)?;
        let mut owners = stmt.query(params![table, id])?;
        while let Some(owner) = owners.next()? {
            if self.includes(owner.get_ref(0)?.as_str().map_err(rusqlite::Error::from)?) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// An interrupted snapshot whose parts are in `_sync_partial_snapshot_rows`.
struct SavedSnapshot {
    cursor: Cursor,
    position: SnapshotPosition,
}

fn saved_snapshot(conn: &Connection, slice: &str) -> Result<Option<SavedSnapshot>, SqliteError> {
    let mut stmt =
        conn.prepare_cached("SELECT cursor, position FROM _sync_partial_snapshots WHERE slice = ?1")?;
    let saved = stmt.query_row(params![slice], |row| {
        Ok(SavedSnapshot {
            cursor: row.get::<_, i64>(0)? as u64,
            position: row.get(1)?,
        })
    });
    Ok(saved.optional()?)
}

/// Saved rows of `slice` per wire table name.
fn saved_row_counts(conn: &Connection, slice: &str) -> Result<HashMap<String, usize>, SqliteError> {
    let mut stmt = conn.prepare_cached(
        "SELECT table_name, SUM(row_count) FROM _sync_partial_snapshot_rows
         WHERE slice = ?1 GROUP BY table_name",
    )?;
    let counts = stmt.query_map(params![slice], |row| {
        Ok((row.get(0)?, row.get::<_, i64>(1)? as usize))
    })?;
    Ok(counts.collect::<Result<_, _>>()?)
}

/// Passes on the saved rows of one table, holding one part in memory at a time.
fn for_each_saved_part(
    conn: &Connection,
    slice: &str,
    table_name: &str,
    mut apply: impl FnMut(&[(String, RowMap)]) -> Result<(), SqliteError>,
) -> Result<(), SqliteError> {
    let mut stmt = conn.prepare_cached(
        "SELECT rows_json FROM _sync_partial_snapshot_rows
         WHERE slice = ?1 AND table_name = ?2 ORDER BY part",
    )?;
    let mut parts = stmt.query(params![slice, table_name])?;
    while let Some(part) = parts.next()? {
        let rows_json = part.get_ref(0)?.as_str().map_err(rusqlite::Error::from)?;
        let rows: Vec<(String, RowMap)> = serde_json::from_str(rows_json)?;
        apply(&rows)?;
    }
    Ok(())
}

fn delete_saved_snapshot(tx: &Transaction<'_>, slice: &str) -> Result<(), SqliteError> {
    tx.prepare_cached("DELETE FROM _sync_partial_snapshots WHERE slice = ?1")?
        .execute(params![slice])?;
    tx.prepare_cached("DELETE FROM _sync_partial_snapshot_rows WHERE slice = ?1")?
        .execute(params![slice])?;
    Ok(())
}

fn drop_slice_in_tx(
    tx: &Transaction<'_>,
    table_stmts: &HashMap<String, TableStmtCache>,
    slice: &str,
    pending_requests: Option<&HashMap<String, PendingEntry>>,
    dirty_tables: &mut BTreeSet<String>,
) -> Result<(), SqliteError> {
    let owned_rows: Vec<(String, String)> = {
        let mut stmt = tx.prepare_cached(SQL_SELECT_SLICE_ROWS)?;
        let iter = stmt.query_map(params![slice], |row| Ok((row.get(0)?, row.get(1)?)))?;
        let mut vec = Vec::new();
        for item in iter {
            vec.push(item?);
        }
        vec
    };

    {
        let mut stmt = tx.prepare_cached(SQL_DELETE_SLICE_ROWS_ALL)?;
        stmt.execute(params![slice])?;
    }

    for (table_name, row_id) in owned_rows {
        if delete_if_unowned(tx, table_stmts, &table_name, &row_id)? {
            dirty_tables.insert(table_name);
        }
    }

    {
        let mut stmt = tx.prepare_cached("DELETE FROM _sync_cursors WHERE slice = ?1")?;
        stmt.execute(params![slice])?;
    }
    {
        let mut stmt = tx.prepare_cached("DELETE FROM _sync_needs_resync WHERE slice = ?1")?;
        stmt.execute(params![slice])?;
    }
    delete_saved_snapshot(tx, slice)?;

    let mut had_pending = false;
    if let Some(pending) = pending_requests {
        for entry in pending.values() {
            if entry.slice == slice {
                had_pending = true;
                collect_row_ops_tables(table_stmts, &entry.ops, dirty_tables);
            }
        }
    }
    if had_pending {
        let mut stmt = tx.prepare_cached(SQL_PENDING_DELETE_BY_SLICE)?;
        stmt.execute(params![slice])?;
    }
    Ok(())
}

fn collect_row_ops_tables(
    table_stmts: &HashMap<String, TableStmtCache>,
    ops: &[RowOp],
    dirty_tables: &mut BTreeSet<String>,
) {
    for op in ops {
        if let Some(cache) = table_stmts.get(op.table()) {
            dirty_tables.insert(cache.name.clone());
        }
    }
}

/// Precomputed lowercased set of managed synced tables and indexes for O(1) zero-allocation
/// authorizer checks. Built once on `open*` and rebuilt only inside `apply_schema*`.
struct ProtectedCatalog {
    tables: HashSet<String>,
    indexes: HashSet<String>,
}

impl ProtectedCatalog {
    fn from_schema(schema: &SchemaDef) -> Self {
        let mut tables = HashSet::with_capacity(schema.tables.len());
        let mut indexes = HashSet::new();
        for table in &schema.tables {
            tables.insert(table.name.to_ascii_lowercase());
            for idx in &table.indexes {
                indexes.insert(idx.name.to_ascii_lowercase());
            }
        }
        Self { tables, indexes }
    }

    #[inline]
    fn is_synced_table(&self, name: &str) -> bool {
        with_ascii_lower(name, |lower| self.tables.contains(lower))
    }

    #[inline]
    fn is_protected_table(&self, name: &str) -> bool {
        with_ascii_lower(name, |lower| {
            self.tables.contains(lower)
                || lower.starts_with("_sync_")
                || lower.starts_with("__warpsync_")
                || lower.starts_with("sqlite_")
        })
    }

    #[inline]
    fn is_protected_index(&self, name: &str) -> bool {
        with_ascii_lower(name, |lower| {
            self.indexes.contains(lower)
                || lower.starts_with("_sync_")
                || lower.starts_with("idx_sync_")
                || lower.starts_with("__warpsync_")
                || lower.starts_with("idx_warpsync_")
        })
    }
}

#[inline]
fn is_internal_or_system_table(name: &str) -> bool {
    with_ascii_lower(name, |lower| {
        lower.starts_with("_sync_")
            || lower.starts_with("__warpsync_")
            || lower.starts_with("sqlite_")
    })
}

#[inline]
fn is_reserved_trigger_name(name: &str) -> bool {
    with_ascii_lower(name, |lower| {
        lower.starts_with("_sync_") || lower.starts_with("warpsync_")
    })
}

#[inline]
fn with_ascii_lower<R>(name: &str, f: impl FnOnce(&str) -> R) -> R {
    let bytes = name.as_bytes();
    if bytes.len() <= 128 && bytes.is_ascii() {
        let mut buf = [0u8; 128];
        for (dst, &src) in buf.iter_mut().zip(bytes.iter()) {
            *dst = src.to_ascii_lowercase();
        }
        if let Ok(lower) = std::str::from_utf8(&buf[..bytes.len()]) {
            return f(lower);
        }
    }
    let lower = name.to_ascii_lowercase();
    f(&lower)
}

struct AuthorizerGuard<'a> {
    conn: &'a mut Connection,
}

impl Drop for AuthorizerGuard<'_> {
    fn drop(&mut self) {
        self.conn
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    }
}

struct ReadAuthorizerGuard<'a> {
    conn: &'a Connection,
}

impl Drop for ReadAuthorizerGuard<'_> {
    fn drop(&mut self) {
        self.conn
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    }
}

#[derive(Default)]
struct AuthorizerState {
    violation: Option<(String, String)>,
    touched_tables: BTreeSet<String>,
    saw_ddl: bool,
    /// `(table_name, trigger_name, is_temp)` for triggers created on synced tables, which must be
    /// compile-probed to ensure their body never mutates a protected table.
    created_synced_triggers: Vec<(String, String, bool)>,
}

impl AuthorizerState {
    fn reset(&mut self) {
        self.violation = None;
        self.touched_tables.clear();
        self.saw_ddl = false;
        self.created_synced_triggers.clear();
    }
}

fn is_sqlite_internal_catalog(name: &str) -> bool {
    name.eq_ignore_ascii_case("sqlite_master")
        || name.eq_ignore_ascii_case("sqlite_schema")
        || name.eq_ignore_ascii_case("sqlite_temp_master")
        || name.eq_ignore_ascii_case("sqlite_temp_schema")
        || name.eq_ignore_ascii_case("sqlite_sequence")
}

fn install_local_authorizer<'a>(
    conn: &'a mut Connection,
    protected: Arc<ProtectedCatalog>,
    state: Arc<Mutex<AuthorizerState>>,
) -> AuthorizerGuard<'a> {
    {
        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
        st.reset();
    }

    conn.authorizer(Some(move |ctx: AuthContext<'_>| -> Authorization {
        let record_violation = |table: &str, action: &str| {
            let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
            if st.violation.is_none() {
                st.violation = Some((table.to_string(), action.to_string()));
            }
        };
        let record_touched = |table: &str| {
            let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
            st.touched_tables.insert(table.to_string());
        };
        let record_ddl = || {
            let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
            st.saw_ddl = true;
        };

        match ctx.action {
            AuthAction::Select
            | AuthAction::Read { .. }
            | AuthAction::Function { .. }
            | AuthAction::Transaction { .. }
            | AuthAction::Savepoint { .. }
            | AuthAction::Recursive
            | AuthAction::Analyze { .. } => Authorization::Allow,

            AuthAction::Pragma { pragma_name, .. } => {
                record_ddl();
                if pragma_name.eq_ignore_ascii_case("writable_schema") {
                    record_violation(pragma_name, "PRAGMA");
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }

            AuthAction::Attach { filename } => {
                record_ddl();
                record_violation(filename, "ATTACH");
                Authorization::Deny
            }
            AuthAction::Detach { database_name } => {
                record_ddl();
                record_violation(database_name, "DETACH");
                Authorization::Deny
            }

            AuthAction::Insert { table_name } => {
                if is_sqlite_internal_catalog(table_name) {
                    Authorization::Allow
                } else if protected.is_protected_table(table_name) {
                    record_violation(table_name, "INSERT");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::Update { table_name, .. } => {
                if is_sqlite_internal_catalog(table_name) {
                    Authorization::Allow
                } else if protected.is_protected_table(table_name) {
                    record_violation(table_name, "UPDATE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::Delete { table_name } => {
                if is_sqlite_internal_catalog(table_name) {
                    Authorization::Allow
                } else if protected.is_protected_table(table_name) {
                    record_violation(table_name, "DELETE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }

            AuthAction::CreateTable { table_name } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "CREATE TABLE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::DropTable { table_name } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "DROP TABLE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::AlterTable { table_name, .. } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "ALTER TABLE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::CreateVtable { table_name, .. } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "CREATE VTABLE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::DropVtable { table_name, .. } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "DROP VTABLE");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::CreateIndex {
                index_name,
                table_name,
            }
            | AuthAction::CreateTempIndex {
                index_name,
                table_name,
            } => {
                record_ddl();
                if protected.is_protected_table(table_name)
                    || protected.is_protected_index(index_name)
                {
                    record_violation(table_name, "CREATE INDEX");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::DropIndex {
                index_name,
                table_name,
            }
            | AuthAction::DropTempIndex {
                index_name,
                table_name,
            } => {
                record_ddl();
                if protected.is_protected_table(table_name)
                    || protected.is_protected_index(index_name)
                {
                    record_violation(table_name, "DROP INDEX");
                    Authorization::Deny
                } else {
                    record_touched(table_name);
                    Authorization::Allow
                }
            }
            AuthAction::CreateTrigger {
                trigger_name,
                table_name,
            } => {
                record_ddl();
                if is_internal_or_system_table(table_name)
                    || is_reserved_trigger_name(trigger_name)
                {
                    record_violation(table_name, "CREATE TRIGGER");
                    Authorization::Deny
                } else {
                    if protected.is_synced_table(table_name) {
                        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                        st.created_synced_triggers.push((
                            table_name.to_string(),
                            trigger_name.to_string(),
                            false,
                        ));
                    } else {
                        record_touched(table_name);
                    }
                    Authorization::Allow
                }
            }
            AuthAction::CreateTempTrigger {
                trigger_name,
                table_name,
            } => {
                record_ddl();
                if is_internal_or_system_table(table_name)
                    || is_reserved_trigger_name(trigger_name)
                {
                    record_violation(table_name, "CREATE TRIGGER");
                    Authorization::Deny
                } else {
                    if protected.is_synced_table(table_name) {
                        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                        st.created_synced_triggers.push((
                            table_name.to_string(),
                            trigger_name.to_string(),
                            true,
                        ));
                    } else {
                        record_touched(table_name);
                    }
                    Authorization::Allow
                }
            }
            AuthAction::DropTrigger {
                trigger_name,
                table_name,
            }
            | AuthAction::DropTempTrigger {
                trigger_name,
                table_name,
            } => {
                record_ddl();
                if is_internal_or_system_table(table_name)
                    || is_reserved_trigger_name(trigger_name)
                {
                    record_violation(table_name, "DROP TRIGGER");
                    Authorization::Deny
                } else {
                    if !protected.is_synced_table(table_name) {
                        record_touched(table_name);
                    }
                    Authorization::Allow
                }
            }
            AuthAction::CreateTempTable { table_name } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "CREATE TEMP TABLE");
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }
            AuthAction::DropTempTable { table_name } => {
                record_ddl();
                if protected.is_protected_table(table_name) {
                    record_violation(table_name, "DROP TEMP TABLE");
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }
            AuthAction::CreateView { view_name }
            | AuthAction::DropView { view_name }
            | AuthAction::CreateTempView { view_name }
            | AuthAction::DropTempView { view_name } => {
                record_ddl();
                if protected.is_protected_table(view_name) {
                    record_violation(view_name, "VIEW");
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }
            AuthAction::Reindex { index_name } => {
                record_ddl();
                if protected.is_protected_table(index_name)
                    || protected.is_protected_index(index_name)
                {
                    record_violation(index_name, "REINDEX");
                    Authorization::Deny
                } else {
                    Authorization::Allow
                }
            }
            AuthAction::Unknown { code, arg1, .. } => {
                record_ddl();
                record_violation(arg1.unwrap_or("unknown"), &format!("UNKNOWN({code})"));
                Authorization::Deny
            }
            _ => {
                record_ddl();
                record_violation("unknown", "UNKNOWN");
                Authorization::Deny
            }
        }
    }));

    AuthorizerGuard { conn }
}

/// Installs an observer-only authorizer that permits writes to synced tables (explicit escape
/// hatch) while still recording touched tables and DDL activity.
fn install_observer_authorizer<'a>(
    conn: &'a mut Connection,
    state: Arc<Mutex<AuthorizerState>>,
) -> AuthorizerGuard<'a> {
    {
        let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
        st.reset();
    }

    conn.authorizer(Some(move |ctx: AuthContext<'_>| -> Authorization {
        let record_touched = |table: &str| {
            if !is_sqlite_internal_catalog(table) && !is_internal_or_system_table(table) {
                let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
                st.touched_tables.insert(table.to_string());
            }
        };
        let record_ddl = || {
            let mut st = state.lock().unwrap_or_else(|e| e.into_inner());
            st.saw_ddl = true;
        };

        match ctx.action {
            AuthAction::Insert { table_name }
            | AuthAction::Update { table_name, .. }
            | AuthAction::Delete { table_name } => {
                record_touched(table_name);
                Authorization::Allow
            }
            AuthAction::CreateTable { table_name }
            | AuthAction::DropTable { table_name }
            | AuthAction::AlterTable { table_name, .. }
            | AuthAction::CreateVtable { table_name, .. }
            | AuthAction::DropVtable { table_name, .. }
            | AuthAction::CreateIndex { table_name, .. }
            | AuthAction::CreateTempIndex { table_name, .. }
            | AuthAction::DropIndex { table_name, .. }
            | AuthAction::DropTempIndex { table_name, .. } => {
                record_ddl();
                record_touched(table_name);
                Authorization::Allow
            }
            AuthAction::CreateTrigger { .. }
            | AuthAction::CreateTempTrigger { .. }
            | AuthAction::DropTrigger { .. }
            | AuthAction::DropTempTrigger { .. }
            | AuthAction::CreateTempTable { .. }
            | AuthAction::DropTempTable { .. }
            | AuthAction::CreateView { .. }
            | AuthAction::DropView { .. }
            | AuthAction::CreateTempView { .. }
            | AuthAction::DropTempView { .. }
            | AuthAction::Reindex { .. }
            | AuthAction::Pragma { .. }
            | AuthAction::Attach { .. }
            | AuthAction::Detach { .. } => {
                record_ddl();
                Authorization::Allow
            }
            _ => Authorization::Allow,
        }
    }));

    AuthorizerGuard { conn }
}

/// Compile-probes `INSERT`, `UPDATE`, and `DELETE` against every synced table that received a
/// newly created trigger so SQLite's own authorizer validates every statement inside the trigger
/// body (and any nested triggers) without executing any SQL.
///
/// If a trigger body attempts to mutate a protected (synced or `_sync_*`) table, the newly
/// created trigger(s) are dropped (when `drop_on_failure` is true) and
/// `Err(SqliteError::ProtectedTableWrite)` is returned.
fn validate_synced_triggers_on_conn(
    conn: &Connection,
    schema: &SchemaDef,
    protected: &Arc<ProtectedCatalog>,
    created: &[(String, String, bool)],
    drop_on_failure: bool,
) -> Result<(), SqliteError> {
    let mut unique_tables = BTreeSet::new();
    for (table_name, _, _) in created {
        unique_tables.insert(table_name.to_ascii_lowercase());
    }

    let mut violation_found: Option<(String, String)> = None;

    for target_lower in &unique_tables {
        let Some(table_def) = schema
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(target_lower))
        else {
            continue;
        };

        let probe_violation: Arc<Mutex<Option<(String, String)>>> = Arc::new(Mutex::new(None));
        let pv = Arc::clone(&probe_violation);
        let prot = Arc::clone(protected);
        let allowed_top_table = table_def.name.clone();

        conn.authorizer(Some(move |ctx: AuthContext<'_>| -> Authorization {
            let record_violation = |table: &str, action: &str| {
                let mut g = pv.lock().unwrap_or_else(|e| e.into_inner());
                if g.is_none() {
                    *g = Some((table.to_string(), action.to_string()));
                }
            };

            match ctx.action {
                AuthAction::Select
                | AuthAction::Read { .. }
                | AuthAction::Function { .. }
                | AuthAction::Transaction { .. }
                | AuthAction::Savepoint { .. }
                | AuthAction::Recursive
                | AuthAction::Analyze { .. } => Authorization::Allow,

                AuthAction::Insert { table_name } => {
                    if is_sqlite_internal_catalog(table_name)
                        || (ctx.accessor.is_none()
                            && table_name.eq_ignore_ascii_case(&allowed_top_table))
                    {
                        Authorization::Allow
                    } else if prot.is_protected_table(table_name) {
                        record_violation(table_name, "INSERT");
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }
                AuthAction::Update { table_name, .. } => {
                    if is_sqlite_internal_catalog(table_name)
                        || (ctx.accessor.is_none()
                            && table_name.eq_ignore_ascii_case(&allowed_top_table))
                    {
                        Authorization::Allow
                    } else if prot.is_protected_table(table_name) {
                        record_violation(table_name, "UPDATE");
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }
                AuthAction::Delete { table_name } => {
                    if is_sqlite_internal_catalog(table_name)
                        || (ctx.accessor.is_none()
                            && table_name.eq_ignore_ascii_case(&allowed_top_table))
                    {
                        Authorization::Allow
                    } else if prot.is_protected_table(table_name) {
                        record_violation(table_name, "DELETE");
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }
                _ => {
                    record_violation(&allowed_top_table, "TRIGGER_BODY");
                    Authorization::Deny
                }
            }
        }));
        let _guard = ReadAuthorizerGuard { conn };

        let insert_sql = format!("INSERT INTO \"{}\" (\"id\") VALUES (?1)", table_def.name);
        let mut update_sql = format!("UPDATE \"{}\" SET \"id\" = ?1", table_def.name);
        for col in table_def.data_columns() {
            let _ = write!(update_sql, ", \"{}\" = ?1", col.name);
        }
        update_sql.push_str(" WHERE \"id\" = ?1");
        let delete_sql = format!("DELETE FROM \"{}\" WHERE \"id\" = ?1", table_def.name);

        for probe_sql in [&insert_sql, &update_sql, &delete_sql] {
            let _ = conn.prepare(probe_sql);
            let v = probe_violation
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(found) = v {
                violation_found = Some(found);
                break;
            }
        }
        drop(_guard);

        if violation_found.is_some() {
            break;
        }
    }

    if let Some((table, action)) = violation_found {
        if drop_on_failure {
            for (_, trigger_name, is_temp) in created {
                let escaped = trigger_name.replace('"', "\"\"");
                let temp_kw = if *is_temp { "TEMP " } else { "" };
                let _ = conn.execute(
                    &format!("DROP {temp_kw}TRIGGER IF EXISTS \"{escaped}\""),
                    [],
                );
            }
        }
        return Err(SqliteError::ProtectedTableWrite { table, action });
    }

    Ok(())
}

fn json_param_to_sql<'a>(value: &'a JsonValue) -> Result<ToSqlOutput<'a>, SqliteError> {
    match value {
        JsonValue::Null => Ok(ToSqlOutput::Owned(RusqliteValue::Null)),
        JsonValue::Bool(b) => Ok(ToSqlOutput::Owned(RusqliteValue::Integer(if *b {
            1
        } else {
            0
        }))),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(ToSqlOutput::Owned(RusqliteValue::Integer(i)))
            } else if let Some(u) = n.as_u64() {
                match i64::try_from(u) {
                    Ok(i) => Ok(ToSqlOutput::Owned(RusqliteValue::Integer(i))),
                    Err(_) => Ok(ToSqlOutput::Owned(RusqliteValue::Real(u as f64))),
                }
            } else if let Some(f) = n.as_f64() {
                Ok(ToSqlOutput::Owned(RusqliteValue::Real(f)))
            } else {
                Ok(ToSqlOutput::Owned(RusqliteValue::Null))
            }
        }
        JsonValue::String(s) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes()))),
        JsonValue::Array(_) | JsonValue::Object(_) => Ok(ToSqlOutput::Owned(RusqliteValue::Text(
            serde_json::to_string(value)?,
        ))),
    }
}

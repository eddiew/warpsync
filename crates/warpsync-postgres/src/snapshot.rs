use crate::error::{
    i64_to_u64, u64_to_i64, validate_filter_sql, validate_identifier, PgSyncError,
};
use futures_util::future::{try_join, try_join_all};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::RwLock;
use tokio_postgres::types::ToSql;
use tokio_postgres::{IsolationLevel, Portal};
use warpsync_protocol::{
    Cursor, NextPart, RawSnapshotPart, RequestId, RowMap, SliceId, SliceSnapshot,
};

/// Shared cache mapping `(table, column)` to its detected Postgres parameter cast
/// (e.g. `"::text::uuid"`), avoiding repeated `pg_attribute` catalog lookups per snapshot.
pub(crate) type ParamCastCache = RwLock<HashMap<(String, String), String>>;

const PUBLISH_OUTBOX_SQL: &str = "SELECT warpsync_publish_outbox()";
const SNAPSHOT_CURSOR_SQL: &str = "\
SELECT GREATEST(m.last_published_seq, m.retention_floor, 0), COALESCE(m.retention_floor, 0) \
FROM (SELECT 1) one LEFT JOIN sync_outbox_meta m ON m.id = 1";
const SNAPSHOT_SETTLED_SQL: &str = "\
SELECT request_id \
FROM sync_settled_requests \
WHERE slice = $1 \
ORDER BY request_id ASC";
/// Requests settled at or before a cursor that is still retained: all of them, less those whose
/// change is after it.
const SNAPSHOT_SETTLED_AT_SQL: &str = "\
SELECT request_id \
FROM sync_settled_requests s \
WHERE slice = $1 \
  AND NOT EXISTS ( \
      SELECT 1 FROM sync_outbox o \
      WHERE o.xid = s.xid AND o.slice = s.slice \
        AND (o.published_seq IS NULL OR o.published_seq > $2) \
  ) \
ORDER BY request_id ASC";

/// Default size at which a snapshot part ends. Slices smaller than this are read in one go.
pub const DEFAULT_SNAPSHOT_PART_BYTES: usize = 4 * 1024 * 1024;
/// Rows in the first fetch from a table. Later fetches are sized by the rows seen so far.
const FIRST_FETCH_ROWS: usize = 200;
const FETCH_ROWS: std::ops::RangeInclusive<usize> = 50..=5_000;

/// Declarative specification of how to read one synced Postgres table during a slice snapshot
/// and capture mutations via Postgres outbox triggers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSnapshotSpec {
    pub table: String,
    /// Legacy single primary-key column (synchronized with `id_columns[0]`).
    pub id_column: String,
    /// One or more primary-key columns forming the canonical row ID.
    /// When multiple columns are specified, the canonical row ID in SQL is
    /// `((col1)::text || ':' || (col2)::text || ...)`.
    pub id_columns: Vec<String>,
    pub columns: Vec<String>,
    /// Legacy single slice column (synchronized with `slice_columns[0]`, or empty for global slices).
    pub slice_column: String,
    /// Zero, one, or more slice columns.
    /// - Empty: static/global slice (no slice-column `WHERE` filter; only `filter_sql` if present).
    /// - One column: binds `$1` to the slice entity value.
    /// - Multiple columns: splits the slice entity value on `:` and binds `$1`, `$2`, ...
    pub slice_columns: Vec<String>,
    /// Optional static SQL filter predicate (e.g. `"deleted_at IS NULL"`).
    pub filter_sql: Option<String>,
    /// Optional static slice value used by capture triggers when `slice_columns` is empty under a
    /// prefix slice (defaults to `"global"`, producing `<prefix>:global`). Ignored for exact slices.
    pub static_slice_value: Option<String>,
    /// Optional logical target table name emitted in snapshots and outbox ops.
    /// Defaults to `None` (uses physical `table`).
    pub target_table: Option<String>,
    /// Optional per-column SQL projection expressions keyed by logical column name
    /// (e.g. `"input_preview" => "substring(\"input_preview\", 1, 500)"`).
    pub column_expressions: BTreeMap<String, String>,
}

impl TableSnapshotSpec {
    /// Creates and validates a new single-PK, single-slice-column `TableSnapshotSpec`.
    pub fn new(
        table: impl Into<String>,
        id_column: impl Into<String>,
        columns: Vec<String>,
        slice_column: impl Into<String>,
    ) -> Result<Self, PgSyncError> {
        let id_col = id_column.into();
        let slice_col = slice_column.into();
        let spec = Self {
            table: table.into(),
            id_column: id_col.clone(),
            id_columns: vec![id_col],
            columns,
            slice_column: slice_col.clone(),
            slice_columns: vec![slice_col],
            filter_sql: None,
            static_slice_value: None,
            target_table: None,
            column_expressions: BTreeMap::new(),
        };
        spec.validate()?;
        Ok(spec)
    }

    /// Creates and validates a static/global `TableSnapshotSpec` with no slice-column filter.
    pub fn new_global(
        table: impl Into<String>,
        id_column: impl Into<String>,
        columns: Vec<String>,
    ) -> Result<Self, PgSyncError> {
        let id_col = id_column.into();
        let spec = Self {
            table: table.into(),
            id_column: id_col.clone(),
            id_columns: vec![id_col],
            columns,
            slice_column: String::new(),
            slice_columns: Vec::new(),
            filter_sql: None,
            static_slice_value: None,
            target_table: None,
            column_expressions: BTreeMap::new(),
        };
        spec.validate()?;
        Ok(spec)
    }

    /// Creates and validates a `TableSnapshotSpec` with arbitrary composite primary-key columns
    /// (`id_columns`, at least 1) and slice columns (`slice_columns`, 0 for global or 1+ for sliced).
    pub fn new_composite(
        table: impl Into<String>,
        id_columns: Vec<String>,
        columns: Vec<String>,
        slice_columns: Vec<String>,
    ) -> Result<Self, PgSyncError> {
        let id_column = id_columns.first().cloned().unwrap_or_default();
        let slice_column = slice_columns.first().cloned().unwrap_or_default();
        let spec = Self {
            table: table.into(),
            id_column,
            id_columns,
            columns,
            slice_column,
            slice_columns,
            filter_sql: None,
            static_slice_value: None,
            target_table: None,
            column_expressions: BTreeMap::new(),
        };
        spec.validate()?;
        Ok(spec)
    }

    /// Replaces the primary-key columns (single or composite) and re-validates.
    pub fn with_id_columns(mut self, id_columns: Vec<String>) -> Result<Self, PgSyncError> {
        self.id_column = id_columns.first().cloned().unwrap_or_default();
        self.id_columns = id_columns;
        self.validate()?;
        Ok(self)
    }

    /// Replaces the slice columns (empty for static/global, 1+ for sliced) and re-validates.
    pub fn with_slice_columns(mut self, slice_columns: Vec<String>) -> Result<Self, PgSyncError> {
        self.slice_column = slice_columns.first().cloned().unwrap_or_default();
        self.slice_columns = slice_columns;
        self.validate()?;
        Ok(self)
    }

    /// Attaches a static SQL `WHERE` filter predicate (e.g. `"deleted_at IS NULL"`) and re-validates.
    pub fn with_filter_sql(mut self, filter_sql: impl Into<String>) -> Result<Self, PgSyncError> {
        self.filter_sql = Some(filter_sql.into());
        self.validate()?;
        Ok(self)
    }

    /// Sets the static slice value used by capture triggers for prefix-registered global slices
    /// (defaults to `"global"`, yielding `<prefix>:global`).
    pub fn with_static_slice_value(mut self, value: impl Into<String>) -> Result<Self, PgSyncError> {
        self.static_slice_value = Some(value.into());
        self.validate()?;
        Ok(self)
    }

    /// Sets the logical target table name emitted in snapshots and outbox ops (validated as a SQL
    /// identifier). Allows projecting multiple logical synced tables from one physical Postgres table.
    pub fn with_target_table(mut self, name: impl Into<String>) -> Result<Self, PgSyncError> {
        self.target_table = Some(name.into());
        self.validate()?;
        Ok(self)
    }

    /// Attaches a SQL projection expression for a column listed in `self.columns`
    /// (e.g. `substring("input_preview", 1, 500)`) and re-validates.
    pub fn with_column_expression(
        mut self,
        col: impl Into<String>,
        expr: impl Into<String>,
    ) -> Result<Self, PgSyncError> {
        self.column_expressions.insert(col.into(), expr.into());
        self.validate()?;
        Ok(self)
    }

    /// Returns the effective target table name (`target_table` if set, otherwise physical `table`).
    pub fn effective_target_table(&self) -> &str {
        self.target_table.as_deref().unwrap_or(&self.table)
    }

    /// Returns the effective primary-key columns (falling back to `id_column` when `id_columns` is empty).
    pub fn effective_id_columns(&self) -> Vec<&str> {
        if !self.id_columns.is_empty() {
            self.id_columns.iter().map(String::as_str).collect()
        } else if !self.id_column.is_empty() {
            vec![self.id_column.as_str()]
        } else {
            Vec::new()
        }
    }

    /// Returns the effective slice columns (empty for static/global slices).
    pub fn effective_slice_columns(&self) -> Vec<&str> {
        if !self.slice_columns.is_empty() {
            self.slice_columns.iter().map(String::as_str).collect()
        } else if !self.slice_column.is_empty() {
            vec![self.slice_column.as_str()]
        } else {
            Vec::new()
        }
    }

    /// Validates all SQL identifiers and predicates in this table specification.
    pub fn validate(&self) -> Result<(), PgSyncError> {
        validate_identifier(&self.table)?;
        let id_cols = self.effective_id_columns();
        if id_cols.is_empty() {
            return Err(PgSyncError::InvalidSpec(format!(
                "table {:?} must specify at least one id column",
                self.table
            )));
        }
        for col in id_cols {
            validate_identifier(col)?;
        }
        for col in self.effective_slice_columns() {
            validate_identifier(col)?;
        }
        if self.columns.is_empty() {
            return Err(PgSyncError::InvalidSpec(format!(
                "table {:?} must specify at least one column",
                self.table
            )));
        }
        for col in &self.columns {
            validate_identifier(col)?;
        }
        if let Some(ref filter) = self.filter_sql {
            validate_filter_sql(filter)?;
        }
        if let Some(ref val) = self.static_slice_value {
            if val.trim().is_empty() {
                return Err(PgSyncError::InvalidSpec(format!(
                    "table {:?} static_slice_value must not be empty",
                    self.table
                )));
            }
        }
        if let Some(ref target_table) = self.target_table {
            validate_identifier(target_table)?;
        }
        for (col, expr) in &self.column_expressions {
            if !self.columns.iter().any(|c| c == col) {
                return Err(PgSyncError::InvalidSpec(format!(
                    "table {:?} column_expression references column {col:?} not present in columns",
                    self.table
                )));
            }
            validate_filter_sql(expr)?;
        }
        Ok(())
    }

    /// Builds the validated parameterized SQL query for reading rows of this table.
    ///
    /// Binds `$1`, `$2`, ... to slice entity parts, applying per-column `param_casts`
    /// (e.g. `"::text::uuid"`) so Postgres preserves B-tree index scans on `UUID` and integer columns.
    #[cfg(test)]
    fn build_query(&self) -> String {
        self.build_query_with_casts(&[])
    }

    fn build_query_with_casts(&self, param_casts: &[String]) -> String {
        self.build_query_inner(param_casts, None, false)
    }

    /// The query for a snapshot part: row id, JSON text and, for composite keys, the id columns
    /// one by one. With `after_casts`, only rows after the id bound to the parameters that follow
    /// the slice's own.
    fn build_part_query(&self, param_casts: &[String], after_casts: Option<&[String]>) -> String {
        self.build_query_inner(param_casts, after_casts, true)
    }

    fn build_query_inner(
        &self,
        param_casts: &[String],
        after_casts: Option<&[String]>,
        part: bool,
    ) -> String {
        let id_cols = self.effective_id_columns();
        let slice_cols = self.effective_slice_columns();
        let json_expr = if part {
            "to_jsonb(sub)::text"
        } else {
            "to_jsonb(sub)"
        };

        let all_ids_in_columns = id_cols
            .iter()
            .all(|id| self.columns.iter().any(|c| c == id));

        if all_ids_in_columns {
            let id_expr = format_row_id_expr("sub", &id_cols);
            let order_by = format_order_by_expr("sub", &id_cols);
            let key_expr = format_key_columns_expr("sub", &id_cols, part);
            // Rows are ordered by what is selected as their id, so compare that too.
            let ordered_ids: Vec<String> = id_cols
                .iter()
                .map(|c| match self.column_expressions.get(*c) {
                    Some(expr) => format!("({expr})"),
                    None => format!("\"{c}\""),
                })
                .collect();
            let where_clause = format_where_clause(
                "",
                &slice_cols,
                param_casts,
                after_casts.map(|casts| format_after_condition(&ordered_ids, slice_cols.len(), casts)),
                self.filter_sql.as_deref(),
            );
            let col_list = self
                .columns
                .iter()
                .map(|c| match self.column_expressions.get(c) {
                    Some(expr) => format!("({expr}) AS \"{c}\""),
                    None => format!("\"{c}\""),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT {id_expr}, {json_expr}{key_expr} \
                 FROM (SELECT {cols} FROM {sorted_rows} AS \"{table}\") AS sub \
                 ORDER BY {order_by}",
                id_expr = id_expr,
                json_expr = json_expr,
                cols = col_list,
                sorted_rows = self.format_sorted_rows("", &where_clause, &ordered_ids),
                table = self.table,
                order_by = order_by,
            )
        } else {
            let id_expr = format_row_id_expr("src", &id_cols);
            let order_by = format_order_by_expr("src", &id_cols);
            let key_expr = format_key_columns_expr("src", &id_cols, part);
            let ordered_ids: Vec<String> =
                id_cols.iter().map(|c| format!("src.\"{c}\"")).collect();
            let where_clause = format_where_clause(
                "src.",
                &slice_cols,
                param_casts,
                after_casts.map(|casts| format_after_condition(&ordered_ids, slice_cols.len(), casts)),
                self.filter_sql.as_deref(),
            );
            let col_list = self
                .columns
                .iter()
                .map(|c| match self.column_expressions.get(c) {
                    Some(expr) => format!("({expr}) AS \"{c}\""),
                    None => format!("src.\"{c}\""),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "SELECT {id_expr}, \
                        (SELECT {json_expr} FROM (SELECT {cols}) AS sub){key_expr} \
                 FROM {sorted_rows} AS src \
                 ORDER BY {order_by}",
                id_expr = id_expr,
                json_expr = json_expr,
                cols = col_list,
                sorted_rows = self.format_sorted_rows(" AS src", &where_clause, &ordered_ids),
                order_by = order_by,
            )
        }
    }

    /// The slice's rows as they are stored, in id order. Sorting them before they become JSON
    /// keeps the sort small, and lets a part stop without building the rows after it.
    fn format_sorted_rows(&self, alias: &str, where_clause: &str, ordered_ids: &[String]) -> String {
        format!(
            "(SELECT * FROM \"{table}\"{alias}{where_clause} ORDER BY {order})",
            table = self.table,
            order = ordered_ids.join(", "),
        )
    }
}

pub(crate) fn format_row_id_expr(alias: &str, id_cols: &[&str]) -> String {
    if id_cols.len() == 1 {
        format!("({alias}.\"{}\")::text", id_cols[0])
    } else {
        let joined = id_cols
            .iter()
            .map(|c| format!("({alias}.\"{c}\")::text"))
            .collect::<Vec<_>>()
            .join(" || ':' || ");
        format!("({joined})")
    }
}

fn format_order_by_expr(alias: &str, id_cols: &[&str]) -> String {
    id_cols
        .iter()
        .map(|c| format!("{alias}.\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The id columns as a text array, which a composite row id can't be split back into.
fn format_key_columns_expr(alias: &str, id_cols: &[&str], part: bool) -> String {
    if !part || id_cols.len() == 1 {
        return String::new();
    }
    let columns = id_cols
        .iter()
        .map(|c| format!("({alias}.\"{c}\")::text"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(", ARRAY[{columns}]")
}

/// `(id, ...) > ($n, ...)`, with parameters numbered after the slice's `slice_params`.
fn format_after_condition(ordered_ids: &[String], slice_params: usize, casts: &[String]) -> String {
    let params = casts
        .iter()
        .enumerate()
        .map(|(idx, cast)| format!("${}{cast}", slice_params + idx + 1))
        .collect::<Vec<_>>()
        .join(", ");
    format!("({}) > ({params})", ordered_ids.join(", "))
}

fn format_where_clause(
    qual: &str,
    slice_cols: &[&str],
    param_casts: &[String],
    after: Option<String>,
    filter_sql: Option<&str>,
) -> String {
    let mut conditions = Vec::with_capacity(slice_cols.len() + 2);
    for (idx, col) in slice_cols.iter().enumerate() {
        let param_idx = idx + 1;
        let cast = param_casts.get(idx).map_or("", String::as_str);
        conditions.push(format!("{qual}\"{col}\" = ${param_idx}{cast}"));
    }
    conditions.extend(after);
    if let Some(filter) = filter_sql {
        conditions.push(format!("({filter})"));
    }
    if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    }
}

fn resolve_slice_params<'a>(
    slice: &SliceId,
    entity_value: &'a str,
    spec: &TableSnapshotSpec,
) -> Result<Vec<&'a str>, PgSyncError> {
    let slice_cols = spec.effective_slice_columns();
    match slice_cols.len() {
        0 => Ok(Vec::new()),
        1 => Ok(vec![entity_value]),
        expected => {
            let parts: Vec<&'a str> = entity_value.split(':').collect();
            if parts.len() != expected {
                return Err(PgSyncError::InvalidSlice(format!(
                    "slice {:?} for table {:?} expects {} composite slice parts separated by ':', got {} ({:?})",
                    slice.0,
                    spec.table,
                    expected,
                    parts.len(),
                    entity_value
                )));
            }
            Ok(parts)
        }
    }
}

/// Maps slice prefixes (e.g. `"workspace"` for `"workspace:123"`) or exact `SliceId`s
/// to the tables that belong to that slice.
#[derive(Debug, Default, Clone)]
pub struct SnapshotSchema {
    exact: BTreeMap<SliceId, Vec<TableSnapshotSpec>>,
    prefixes: BTreeMap<String, Vec<TableSnapshotSpec>>,
}

impl SnapshotSchema {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers table specs for all slices with prefix `<prefix>:<entity_id>`.
    ///
    /// Validates every SQL identifier up front.
    pub fn register_prefix(
        &mut self,
        prefix: impl Into<String>,
        specs: Vec<TableSnapshotSpec>,
    ) -> Result<&mut Self, PgSyncError> {
        let prefix = prefix.into();
        if prefix.is_empty() || prefix.contains(':') {
            return Err(PgSyncError::InvalidSpec(format!(
                "slice prefix must be non-empty and contain no ':': {prefix:?}"
            )));
        }
        for spec in &specs {
            spec.validate()?;
        }
        self.prefixes.insert(prefix, specs);
        Ok(self)
    }

    /// Appends a single table spec to a slice prefix.
    pub fn add_prefix_table(
        &mut self,
        prefix: impl Into<String>,
        spec: TableSnapshotSpec,
    ) -> Result<&mut Self, PgSyncError> {
        let prefix = prefix.into();
        if prefix.is_empty() || prefix.contains(':') {
            return Err(PgSyncError::InvalidSpec(format!(
                "slice prefix must be non-empty and contain no ':': {prefix:?}"
            )));
        }
        spec.validate()?;
        self.prefixes.entry(prefix).or_default().push(spec);
        Ok(self)
    }

    /// Registers table specs for an exact `SliceId`.
    ///
    /// Validates every SQL identifier up front.
    pub fn register_exact(
        &mut self,
        slice: SliceId,
        specs: Vec<TableSnapshotSpec>,
    ) -> Result<&mut Self, PgSyncError> {
        for spec in &specs {
            spec.validate()?;
        }
        self.exact.insert(slice, specs);
        Ok(self)
    }

    /// Appends a single table spec to an exact `SliceId`.
    pub fn add_exact_table(
        &mut self,
        slice: SliceId,
        spec: TableSnapshotSpec,
    ) -> Result<&mut Self, PgSyncError> {
        spec.validate()?;
        self.exact.entry(slice).or_default().push(spec);
        Ok(self)
    }

    /// Resolves `(entity_value, table_specs)` for `slice`.
    ///
    /// Exact matches take precedence over prefix matches. For prefix matches (`prefix:entity`),
    /// `entity` is bound as `$1` (or split on `:` for composite slices); for exact matches, the
    /// full slice string is bound as `$1` when slice columns are configured.
    pub fn resolve<'a>(&'a self, slice: &'a SliceId) -> Option<(&'a str, &'a [TableSnapshotSpec])> {
        if let Some(specs) = self.exact.get(slice) {
            return Some((slice.0.as_str(), specs.as_slice()));
        }
        if let Some((prefix, entity)) = slice.0.split_once(':') {
            if let Some(specs) = self.prefixes.get(prefix) {
                return Some((entity, specs.as_slice()));
            }
        }
        None
    }

    /// Returns all registered prefix slice rules.
    pub fn prefix_entries(&self) -> &BTreeMap<String, Vec<TableSnapshotSpec>> {
        &self.prefixes
    }

    /// Returns all registered exact slice rules.
    pub fn exact_entries(&self) -> &BTreeMap<SliceId, Vec<TableSnapshotSpec>> {
        &self.exact
    }
}

/// Reads a consistent `REPEATABLE READ READ ONLY` snapshot of `slice` from Postgres.
pub async fn read_snapshot_client(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
) -> Result<SliceSnapshot, PgSyncError> {
    read_snapshot_client_with_cache(client, schema, slice, None, true).await
}

pub(crate) async fn read_snapshot_client_with_cache(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
    cast_cache: Option<&ParamCastCache>,
    publish_outbox: bool,
) -> Result<SliceSnapshot, PgSyncError> {
    // Publish any committable outbox rows behind current xmin first when enabled so the snapshot
    // cursor starts at the latest published frontier and avoids needlessly replaying
    // already-snapshotted history. Skipped on HA follower nodes so snapshots stay 100% read-only
    // with zero write-lock contention on `sync_outbox_meta`.
    if publish_outbox {
        client.query_one(PUBLISH_OUTBOX_SQL, &[]).await?;
    }

    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;

    // Step 1: Take the REPEATABLE READ snapshot and read its published cursor.
    let meta_row = tx.query_one(SNAPSHOT_CURSOR_SQL, &[]).await?;
    let cursor = i64_to_u64(meta_row.get(0), "cursor")?;

    // Step 2: Query every table registered for this slice.
    let mut tables: BTreeMap<String, Vec<(String, RowMap)>> = BTreeMap::new();
    if let Some((entity_value, specs)) = schema.resolve(slice) {
        for spec in specs {
            let slice_cols = spec.effective_slice_columns();
            let param_values = resolve_slice_params(slice, entity_value, spec)?;
            let param_casts = resolve_param_casts(&tx, &spec.table, &slice_cols, cast_cache).await?;
            let sql = spec.build_query_with_casts(&param_casts);
            let sql_params: Vec<&(dyn ToSql + Sync)> = param_values
                .iter()
                .map(|v| v as &(dyn ToSql + Sync))
                .collect();
            let rows = tx.query(&sql, &sql_params).await?;
            let mut table_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let id: String = row.get(0);
                let json_val: serde_json::Value = row.get(1);
                let row_map = json_object_to_row_map(json_val, spec.effective_target_table())?;
                table_rows.push((id, row_map));
            }
            tables
                .entry(spec.effective_target_table().to_string())
                .or_default()
                .extend(table_rows);
        }
    }

    // Step 3: Collect settled request IDs visible in this exact REPEATABLE READ snapshot
    // (a row in `sync_settled_requests` is visible iff its transaction's data mutations are).
    let settled_rows = tx.query(SNAPSHOT_SETTLED_SQL, &[&slice.0]).await?;
    let settled_request_ids: Vec<RequestId> = settled_rows
        .into_iter()
        .map(|row| RequestId::new(row.get::<_, String>(0)))
        .collect();

    tx.commit().await?;

    Ok(SliceSnapshot {
        slice: slice.clone(),
        cursor,
        tables,
        settled_request_ids,
    })
}

/// Where a snapshot part ended, handed to the client as an opaque
/// [`SnapshotPosition`](warpsync_protocol::SnapshotPosition).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct SnapshotPlace {
    /// Fingerprint of the slice's tables. A snapshot begun under another configuration can't be
    /// continued: its stored rows may lack columns.
    tables: u64,
    /// The cursor of the first part.
    cursor: Cursor,
    /// Index of the table to read next.
    table: usize,
    /// Id columns of the last row read from it.
    after: Option<Vec<String>>,
}

impl SnapshotPlace {
    fn encode(&self) -> Result<String, PgSyncError> {
        serde_json::to_string(self)
            .map_err(|err| PgSyncError::InvalidData(format!("snapshot position: {err}")))
    }

    /// Returns `None` if `position` doesn't fit `specs`.
    fn decode(position: &str, specs: &[TableSnapshotSpec]) -> Option<Self> {
        let place: Self = serde_json::from_str(position).ok()?;
        let spec = specs.get(place.table)?;
        let fits = place.tables == fingerprint(specs)
            && place
                .after
                .as_ref()
                .is_none_or(|after| after.len() == spec.effective_id_columns().len());
        fits.then_some(place)
    }
}

/// May differ between builds, which only makes an interrupted snapshot start over.
fn fingerprint(specs: &[TableSnapshotSpec]) -> u64 {
    let mut hasher = DefaultHasher::new();
    format!("{specs:?}").hash(&mut hasher);
    hasher.finish()
}

/// How [`read_snapshot_part`] reads.
pub(crate) struct PartOptions<'a> {
    pub part_bytes: usize,
    pub cast_cache: &'a ParamCastCache,
    pub publish_outbox: bool,
}

/// Reads one part of `slice`'s snapshot in a `REPEATABLE READ READ ONLY` transaction, as the JSON
/// text Postgres produced.
///
/// A part ends once it holds `part_bytes`, so memory and the time the connection is held don't
/// grow with the slice. The next one continues after the last row's id.
pub(crate) async fn read_snapshot_part(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
    position: Option<&str>,
    options: PartOptions<'_>,
) -> Result<RawSnapshotPart, PgSyncError> {
    if options.publish_outbox {
        client.query_one(PUBLISH_OUTBOX_SQL, &[]).await?;
    }

    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;

    let meta_row = tx.query_one(SNAPSHOT_CURSOR_SQL, &[]).await?;
    let cursor = i64_to_u64(meta_row.get(0), "cursor")?;
    let retention_floor = i64_to_u64(meta_row.get(1), "retention_floor")?;

    let (entity_value, specs) = schema.resolve(slice).unwrap_or(("", &[]));
    let resume_at = position
        .and_then(|position| SnapshotPlace::decode(position, specs))
        // The changes since then have to be replayed over the snapshot.
        .filter(|place| (retention_floor..=cursor).contains(&place.cursor));
    let resumed = resume_at.is_some();
    let start = resume_at.unwrap_or_else(|| SnapshotPlace {
        tables: fingerprint(specs),
        cursor,
        table: 0,
        after: None,
    });

    // Bound together, so a slice of many tables doesn't wait on a round trip for each.
    let binding = try_join_all(specs.iter().enumerate().skip(start.table).map(|(idx, spec)| {
        let after = start.after.as_deref().filter(|_| idx == start.table);
        bind_part_query(&tx, slice, entity_value, spec, after, options.cast_cache)
    }));
    // Most snapshots are a single part, which needs the settled requests too. Asking for them now
    // saves it a round trip.
    let settling = async {
        if resumed {
            return Ok(None);
        }
        let settled = tx.query(SNAPSHOT_SETTLED_SQL, &[&slice.0]).await?;
        Ok::<_, PgSyncError>(Some(settled))
    };
    let (portals, settled_now) = try_join(binding, settling).await?;

    let mut tables = Vec::with_capacity(portals.len());
    let mut bytes = 0usize;
    let mut next = None;
    for (idx, portal) in portals.iter().enumerate() {
        let table = start.table + idx;
        let spec = &specs[table];
        let (rows, stopped_after) = read_table(&tx, portal, &mut bytes, options.part_bytes).await?;
        if !rows.is_empty() {
            tables.push((spec.effective_target_table().to_string(), rows));
        }
        let more_tables = table + 1 < specs.len();
        next = match stopped_after {
            Some(after) => Some((table, Some(after))),
            None if bytes >= options.part_bytes && more_tables => Some((table + 1, None)),
            None => continue,
        };
        break;
    }

    let next = match next {
        Some((table, after)) => NextPart::At(
            SnapshotPlace {
                table,
                after,
                ..start
            }
            .encode()?,
        ),
        None => {
            let settled = match settled_now {
                Some(settled) => settled,
                None => {
                    let cursor = u64_to_i64(start.cursor, "cursor")?;
                    tx.query(SNAPSHOT_SETTLED_AT_SQL, &[&slice.0, &cursor]).await?
                }
            };
            NextPart::Done {
                settled_request_ids: settled
                    .iter()
                    .map(|row| RequestId::new(row.get::<_, String>(0)))
                    .collect(),
            }
        }
    };
    drop(portals);
    tx.commit().await?;

    Ok(RawSnapshotPart {
        cursor: start.cursor,
        resumed,
        tables,
        next,
    })
}

async fn bind_part_query(
    tx: &tokio_postgres::Transaction<'_>,
    slice: &SliceId,
    entity_value: &str,
    spec: &TableSnapshotSpec,
    after: Option<&[String]>,
    cast_cache: &ParamCastCache,
) -> Result<Portal, PgSyncError> {
    let cache = Some(cast_cache);
    let slice_values = resolve_slice_params(slice, entity_value, spec)?;
    let slice_casts =
        resolve_param_casts(tx, &spec.table, &spec.effective_slice_columns(), cache).await?;
    let after_casts = match after {
        Some(_) => {
            Some(resolve_param_casts(tx, &spec.table, &spec.effective_id_columns(), cache).await?)
        }
        None => None,
    };
    let sql = spec.build_part_query(&slice_casts, after_casts.as_deref());
    let after_values: Vec<&str> = after.into_iter().flatten().map(String::as_str).collect();
    let params: Vec<&(dyn ToSql + Sync)> = slice_values
        .iter()
        .chain(&after_values)
        .map(|value| value as &(dyn ToSql + Sync))
        .collect();
    let statement = tx.prepare(&sql).await?;
    Ok(tx.bind(&statement, &params).await?)
}

/// Reads rows until the table ends or `bytes`, the size of the part so far, reaches `part_bytes`.
/// In the second case it also returns the id columns of the last row.
async fn read_table(
    tx: &tokio_postgres::Transaction<'_>,
    portal: &Portal,
    bytes: &mut usize,
    part_bytes: usize,
) -> Result<(Vec<(String, String)>, Option<Vec<String>>), PgSyncError> {
    let mut rows: Vec<(String, String)> = Vec::new();
    let bytes_before = *bytes;
    let mut fetch = FIRST_FETCH_ROWS;
    loop {
        let fetched = tx.query_portal(portal, fetch as i32).await?;
        rows.reserve(fetched.len());
        for row in &fetched {
            let json: String = row.get(1);
            *bytes += json.len();
            rows.push((row.get(0), json));
        }
        let Some(last) = fetched.last().filter(|_| fetched.len() == fetch) else {
            return Ok((rows, None));
        };
        if *bytes >= part_bytes {
            let after = if last.len() > 2 {
                last.get(2)
            } else {
                vec![last.get(0)]
            };
            return Ok((rows, Some(after)));
        }
        let row_bytes = ((*bytes - bytes_before) / rows.len()).max(1);
        fetch = ((part_bytes - *bytes) / row_bytes).clamp(*FETCH_ROWS.start(), *FETCH_ROWS.end());
    }
}

fn json_object_to_row_map(value: serde_json::Value, table: &str) -> Result<RowMap, PgSyncError> {
    match value {
        serde_json::Value::Object(map) => Ok(map.into_iter().collect()),
        other => Err(PgSyncError::InvalidData(format!(
            "expected JSON object from table {table:?}, got {other}"
        ))),
    }
}

/// The casts that turn text parameters into the types of `columns`, so Postgres can use its
/// indexes on them.
async fn resolve_param_casts(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    columns: &[&str],
    cache: Option<&ParamCastCache>,
) -> Result<Vec<String>, PgSyncError> {
    let mut casts = Vec::with_capacity(columns.len());
    for column in columns {
        casts.push(resolve_param_cast(tx, table, column, cache).await?);
    }
    Ok(casts)
}

async fn resolve_param_cast(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    column: &str,
    cache: Option<&ParamCastCache>,
) -> Result<String, PgSyncError> {
    let key = (table.to_string(), column.to_string());
    if let Some(cache) = cache {
        let guard = cache.read().unwrap_or_else(|p| p.into_inner());
        if let Some(cast) = guard.get(&key) {
            return Ok(cast.clone());
        }
    }
    let cast = detect_param_cast(tx, table, column).await?;
    if let Some(cache) = cache {
        let mut guard = cache.write().unwrap_or_else(|p| p.into_inner());
        guard.insert(key, cast.clone());
    }
    Ok(cast)
}

async fn detect_param_cast(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    column: &str,
) -> Result<String, PgSyncError> {
    let row = tx
        .query_opt(
            "SELECT a.atttypid::regtype::text \
             FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = $1 \
               AND a.attname = $2 \
               AND a.attnum > 0 \
               AND NOT a.attisdropped \
               AND pg_table_is_visible(c.oid) \
             LIMIT 1",
            &[&table, &column],
        )
        .await?;
    Ok(match row.map(|row| row.get::<_, String>(0)).as_deref() {
        // Text parameters compare with these as they are.
        None | Some("text" | "character varying") => String::new(),
        Some(column_type) => format!("::text::{column_type}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_rejects_sql_injection_in_identifiers() {
        let mut schema = SnapshotSchema::new();
        let bad = TableSnapshotSpec {
            table: "tasks; DROP TABLE users".into(),
            id_column: "id".into(),
            id_columns: vec!["id".into()],
            columns: vec!["id".into()],
            slice_column: "workspace_id".into(),
            slice_columns: vec!["workspace_id".into()],
            filter_sql: None,
            static_slice_value: None,
            target_table: None,
            column_expressions: BTreeMap::new(),
        };
        assert!(schema.register_prefix("workspace", vec![bad]).is_err());
    }

    #[test]
    fn schema_resolves_prefix_and_exact_slices() {
        let mut schema = SnapshotSchema::new();
        let spec = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["id".into(), "title".into()],
            "workspace_id",
        )
        .unwrap();
        schema
            .register_prefix("workspace", vec![spec.clone()])
            .unwrap();

        let ws_slice = SliceId::new("workspace:ws-42");
        let (val, specs) = schema.resolve(&ws_slice).unwrap();
        assert_eq!(val, "ws-42");
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].table, "tasks");

        assert!(schema.resolve(&SliceId::new("user:u-1")).is_none());

        let global_slice = SliceId::new("global");
        schema
            .register_exact(global_slice.clone(), vec![spec])
            .unwrap();
        let (val, specs) = schema.resolve(&global_slice).unwrap();
        assert_eq!(val, "global");
        assert_eq!(specs.len(), 1);
    }

    #[test]
    fn build_query_handles_id_in_and_out_of_columns() {
        let with_id = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["id".into(), "title".into()],
            "workspace_id",
        )
        .unwrap();
        let sql1 = with_id.build_query();
        assert!(sql1.contains("SELECT (sub.\"id\")::text, to_jsonb(sub)"));
        let sorted = "(SELECT * FROM \"tasks\" WHERE \"workspace_id\" = $1 ORDER BY \"id\") AS \"tasks\"";
        assert!(sql1.contains(sorted), "{sql1}");
        assert!(sql1.ends_with("ORDER BY sub.\"id\""), "{sql1}");

        let raw_sql1 = with_id.build_part_query(&[], None);
        assert!(raw_sql1.contains("SELECT (sub.\"id\")::text, to_jsonb(sub)::text"));
        assert!(raw_sql1.contains(sorted), "{raw_sql1}");

        let without_id = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["title".into()],
            "workspace_id",
        )
        .unwrap();
        let sql2 = without_id.build_query();
        assert!(sql2.contains("SELECT (src.\"id\")::text"));
        assert!(sql2.ends_with("ORDER BY src.\"id\""), "{sql2}");

        let raw_sql2 = without_id.build_part_query(&[], None);
        assert!(raw_sql2.contains("SELECT (src.\"id\")::text"));
        assert!(raw_sql2.contains("to_jsonb(sub)::text"));
    }

    #[test]
    fn build_query_supports_composite_pk_composite_slice_global_and_filter() {
        // Composite PK + composite slice + filter + per-column casts.
        let spec = TableSnapshotSpec::new_composite(
            "thread_reads",
            vec!["thread_id".into(), "user_id".into()],
            vec![
                "thread_id".into(),
                "user_id".into(),
                "month".into(),
                "read_at".into(),
            ],
            vec!["thread_id".into(), "month".into()],
        )
        .unwrap()
        .with_filter_sql("deleted_at IS NULL")
        .unwrap();

        let sql = spec.build_query_with_casts(&["::text::uuid".to_string(), String::new()]);
        assert!(sql.contains("((sub.\"thread_id\")::text || ':' || (sub.\"user_id\")::text)"));
        assert!(sql.contains(
            "WHERE \"thread_id\" = $1::text::uuid AND \"month\" = $2 AND (deleted_at IS NULL)"
        ));
        assert!(sql.contains("ORDER BY sub.\"thread_id\", sub.\"user_id\""));

        // Global slice with no filter has no WHERE clause.
        let global = TableSnapshotSpec::new_global(
            "catalog_items",
            "id",
            vec!["id".into(), "name".into()],
        )
        .unwrap();
        let gsql = global.build_query();
        assert!(!gsql.contains("WHERE"), "global query should omit WHERE: {gsql}");

        // Global slice with filter_sql applies WHERE (<filter>).
        let global_filtered = global.with_filter_sql("active = true").unwrap();
        let gfsql = global_filtered.build_query();
        assert!(gfsql.contains("WHERE (active = true)"));

        // Composite slice parameter splitting and InvalidSlice error on mismatch.
        let slice_ok = SliceId::new("thread_month:t1:2026-01");
        let parts = resolve_slice_params(&slice_ok, "t1:2026-01", &spec).unwrap();
        assert_eq!(parts, vec!["t1", "2026-01"]);

        let slice_bad = SliceId::new("thread_month:only_one_part");
        let err = resolve_slice_params(&slice_bad, "only_one_part", &spec).unwrap_err();
        assert!(matches!(err, PgSyncError::InvalidSlice(_)));
    }

    #[test]
    fn target_table_and_column_expressions_validation_and_query_generation() {
        let base = TableSnapshotSpec::new(
            "items",
            "id",
            vec!["id".into(), "workspace_id".into(), "body".into()],
            "workspace_id",
        )
        .unwrap();
        assert_eq!(base.effective_target_table(), "items");

        let projected = base
            .clone()
            .with_target_table("item_contents")
            .unwrap()
            .with_column_expression("body", r#"substring("body", 1, 500)"#)
            .unwrap();
        assert_eq!(projected.effective_target_table(), "item_contents");
        let sql = projected.build_query();
        assert!(
            sql.contains(r#""id", "workspace_id", (substring("body", 1, 500)) AS "body""#),
            "unexpected projected SQL: {sql}"
        );

        // Also works when id is not in columns.
        let no_id = TableSnapshotSpec::new("items", "id", vec!["body".into()], "workspace_id")
            .unwrap()
            .with_column_expression("body", r#"left("body", 100)"#)
            .unwrap();
        let no_id_sql = no_id.build_query();
        assert!(
            no_id_sql.contains(r#"(left("body", 100)) AS "body""#),
            "unexpected no-id projected SQL: {no_id_sql}"
        );

        // Invalid target_table identifier rejected.
        assert!(base
            .clone()
            .with_target_table("bad; DROP TABLE items")
            .is_err());

        // Unknown column in column_expression rejected.
        assert!(base
            .clone()
            .with_column_expression("nonexistent", r#"left("body", 10)"#)
            .is_err());

        // Unsafe SQL in column_expression rejected.
        assert!(base
            .with_column_expression("body", r#"left("body", 10); DROP TABLE items"#)
            .is_err());
    }
}

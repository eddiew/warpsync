use crate::error::{i64_to_u64, u64_to_i64, validate_filter_sql, validate_identifier, PgSyncError};
use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;
use tokio_postgres::types::ToSql;
use tokio_postgres::IsolationLevel;
use warpsync_protocol::{RawSliceSnapshot, RequestId, RowMap, SliceId, SliceSnapshot};

/// Shared cache mapping `(table, slice_column)` to its detected Postgres parameter cast
/// (e.g. `Some("::text::uuid")`), avoiding repeated `pg_attribute` catalog lookups per snapshot.
pub(crate) type ParamCastCache = RwLock<HashMap<(String, String), Option<&'static str>>>;

const PUBLISH_OUTBOX_SQL: &str = "SELECT warpsync_publish_outbox()";
const SNAPSHOT_META_SQL: &str = "\
SELECT \
    pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
    GREATEST( \
        COALESCE((SELECT last_published_seq FROM sync_outbox_meta WHERE id = 1), 0), \
        COALESCE((SELECT retention_floor FROM sync_outbox_meta WHERE id = 1), 0) \
    )";
const SNAPSHOT_SETTLED_SQL: &str = "\
SELECT request_id \
FROM sync_settled_requests \
WHERE slice = $1 AND xid < $2 \
ORDER BY request_id ASC";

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

    #[cfg(test)]
    fn build_raw_query(&self) -> String {
        self.build_raw_query_with_casts(&[])
    }

    fn build_query_with_casts(&self, param_casts: &[Option<&str>]) -> String {
        self.build_query_inner(param_casts, false)
    }

    fn build_raw_query_with_casts(&self, param_casts: &[Option<&str>]) -> String {
        self.build_query_inner(param_casts, true)
    }

    fn build_query_inner(&self, param_casts: &[Option<&str>], raw_text: bool) -> String {
        let id_cols = self.effective_id_columns();
        let slice_cols = self.effective_slice_columns();
        let json_expr = if raw_text {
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
            let where_clause =
                format_where_clause("", &slice_cols, param_casts, self.filter_sql.as_deref());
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
                "SELECT {id_expr}, {json_expr} \
                 FROM (SELECT {cols} FROM \"{table}\"{where_clause}) AS sub \
                 ORDER BY {order_by}",
                id_expr = id_expr,
                json_expr = json_expr,
                cols = col_list,
                table = self.table,
                where_clause = where_clause,
                order_by = order_by,
            )
        } else {
            let id_expr = format_row_id_expr("src", &id_cols);
            let order_by = format_order_by_expr("src", &id_cols);
            let where_clause =
                format_where_clause("src.", &slice_cols, param_casts, self.filter_sql.as_deref());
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
                        (SELECT {json_expr} FROM (SELECT {cols}) AS sub) \
                 FROM \"{table}\" AS src{where_clause} \
                 ORDER BY {order_by}",
                id_expr = id_expr,
                json_expr = json_expr,
                cols = col_list,
                table = self.table,
                where_clause = where_clause,
                order_by = order_by,
            )
        }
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

fn format_where_clause(
    qual: &str,
    slice_cols: &[&str],
    param_casts: &[Option<&str>],
    filter_sql: Option<&str>,
) -> String {
    let mut conditions = Vec::with_capacity(slice_cols.len() + usize::from(filter_sql.is_some()));
    for (idx, col) in slice_cols.iter().enumerate() {
        let param_idx = idx + 1;
        let cast = param_casts.get(idx).copied().flatten().unwrap_or("");
        conditions.push(format!("{qual}\"{col}\" = ${param_idx}{cast}"));
    }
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
    read_snapshot_client_with_cache(client, schema, slice, None).await
}

pub(crate) async fn read_snapshot_client_with_cache(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
    cast_cache: Option<&ParamCastCache>,
) -> Result<SliceSnapshot, PgSyncError> {
    // Publish any committable outbox rows behind current xmin first so the snapshot cursor starts
    // at the latest published frontier and avoids needlessly replaying already-snapshotted history.
    client.query_one(PUBLISH_OUTBOX_SQL, &[]).await?;

    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;

    // Step 1: Take the REPEATABLE READ snapshot and read its `xmin` horizon and published cursor.
    let meta_row = tx.query_one(SNAPSHOT_META_SQL, &[]).await?;
    let snap_xmin = i64_to_u64(meta_row.get(0), "snap_xmin")?;
    let cursor = i64_to_u64(meta_row.get(1), "cursor")?;

    // Step 2: Query every table registered for this slice.
    let mut tables: BTreeMap<String, Vec<(String, RowMap)>> = BTreeMap::new();
    if let Some((entity_value, specs)) = schema.resolve(slice) {
        for spec in specs {
            let slice_cols = spec.effective_slice_columns();
            let param_values = resolve_slice_params(slice, entity_value, spec)?;
            let mut param_casts = Vec::with_capacity(slice_cols.len());
            for col in &slice_cols {
                param_casts
                    .push(resolve_slice_param_cast(&tx, &spec.table, col, cast_cache).await?);
            }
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

    // Step 3: Collect settled request IDs committed strictly before `snap_xmin` from
    // `sync_settled_requests` (which survives `sync_outbox` pruning).
    let snap_xmin_i64 = u64_to_i64(snap_xmin, "snap_xmin")?;
    let settled_rows = tx.query(SNAPSHOT_SETTLED_SQL, &[&slice.0, &snap_xmin_i64]).await?;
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

/// Reads a consistent `REPEATABLE READ READ ONLY` raw JSON snapshot of `slice` from Postgres,
/// returning Postgres's already-serialized `to_jsonb(sub)::text` UTF-8 row strings without
/// parsing into `serde_json::Value` or allocating `RowMap`s.
pub async fn read_snapshot_raw_client(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
) -> Result<RawSliceSnapshot, PgSyncError> {
    read_snapshot_raw_client_with_cache(client, schema, slice, None).await
}

pub(crate) async fn read_snapshot_raw_client_with_cache(
    client: &mut tokio_postgres::Client,
    schema: &SnapshotSchema,
    slice: &SliceId,
    cast_cache: Option<&ParamCastCache>,
) -> Result<RawSliceSnapshot, PgSyncError> {
    client.query_one(PUBLISH_OUTBOX_SQL, &[]).await?;

    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;

    // Step 1: Take the REPEATABLE READ snapshot and read its `xmin` horizon and published cursor.
    let meta_row = tx.query_one(SNAPSHOT_META_SQL, &[]).await?;
    let snap_xmin = i64_to_u64(meta_row.get(0), "snap_xmin")?;
    let cursor = i64_to_u64(meta_row.get(1), "cursor")?;

    // Step 2: Query every table registered for this slice as raw JSON object text.
    let mut tables: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    if let Some((entity_value, specs)) = schema.resolve(slice) {
        for spec in specs {
            let slice_cols = spec.effective_slice_columns();
            let param_values = resolve_slice_params(slice, entity_value, spec)?;
            let mut param_casts = Vec::with_capacity(slice_cols.len());
            for col in &slice_cols {
                param_casts
                    .push(resolve_slice_param_cast(&tx, &spec.table, col, cast_cache).await?);
            }
            let sql = spec.build_raw_query_with_casts(&param_casts);
            let sql_params: Vec<&(dyn ToSql + Sync)> = param_values
                .iter()
                .map(|v| v as &(dyn ToSql + Sync))
                .collect();
            let rows = tx.query(&sql, &sql_params).await?;
            let mut table_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let id: String = row.get(0);
                let json_text: String = row.get(1);
                table_rows.push((id, json_text));
            }
            tables
                .entry(spec.effective_target_table().to_string())
                .or_default()
                .extend(table_rows);
        }
    }

    // Step 3: Collect settled request IDs committed strictly before `snap_xmin` from
    // `sync_settled_requests` (which survives `sync_outbox` pruning).
    let snap_xmin_i64 = u64_to_i64(snap_xmin, "snap_xmin")?;
    let settled_rows = tx.query(SNAPSHOT_SETTLED_SQL, &[&slice.0, &snap_xmin_i64]).await?;
    let settled_request_ids: Vec<RequestId> = settled_rows
        .into_iter()
        .map(|row| RequestId::new(row.get::<_, String>(0)))
        .collect();

    tx.commit().await?;

    Ok(RawSliceSnapshot {
        slice: slice.clone(),
        cursor,
        tables,
        settled_request_ids,
    })
}

fn json_object_to_row_map(value: serde_json::Value, table: &str) -> Result<RowMap, PgSyncError> {
    match value {
        serde_json::Value::Object(map) => Ok(map.into_iter().collect()),
        other => Err(PgSyncError::InvalidData(format!(
            "expected JSON object from table {table:?}, got {other}"
        ))),
    }
}

async fn resolve_slice_param_cast(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    slice_column: &str,
    cache: Option<&ParamCastCache>,
) -> Result<Option<&'static str>, PgSyncError> {
    if let Some(cache) = cache {
        let guard = cache.read().unwrap_or_else(|p| p.into_inner());
        if let Some(&cast) = guard.get(&(table.to_string(), slice_column.to_string())) {
            return Ok(cast);
        }
    }
    let cast = detect_slice_param_cast(tx, table, slice_column).await?;
    if let Some(cache) = cache {
        let mut guard = cache.write().unwrap_or_else(|p| p.into_inner());
        guard.insert((table.to_string(), slice_column.to_string()), cast);
    }
    Ok(cast)
}

async fn detect_slice_param_cast(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    slice_column: &str,
) -> Result<Option<&'static str>, PgSyncError> {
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
            &[&table, &slice_column],
        )
        .await?;
    let cast = match row.as_ref().map(|r| r.get::<_, String>(0)).as_deref() {
        Some("uuid") => Some("::text::uuid"),
        Some("bigint") => Some("::text::bigint"),
        Some("integer") => Some("::text::integer"),
        Some("smallint") => Some("::text::smallint"),
        _ => None,
    };
    Ok(cast)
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
        assert_eq!(
            sql1.matches("ORDER BY").count(),
            1,
            "query must not duplicate ORDER BY: {sql1}"
        );

        let raw_sql1 = with_id.build_raw_query();
        assert!(raw_sql1.contains("SELECT (sub.\"id\")::text, to_jsonb(sub)::text"));
        assert_eq!(
            raw_sql1.matches("ORDER BY").count(),
            1,
            "raw query must not duplicate ORDER BY: {raw_sql1}"
        );

        let without_id = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["title".into()],
            "workspace_id",
        )
        .unwrap();
        let sql2 = without_id.build_query();
        assert!(sql2.contains("SELECT (src.\"id\")::text"));
        assert_eq!(sql2.matches("ORDER BY").count(), 1);

        let raw_sql2 = without_id.build_raw_query();
        assert!(raw_sql2.contains("SELECT (src.\"id\")::text"));
        assert!(raw_sql2.contains("to_jsonb(sub)::text"));
        assert_eq!(raw_sql2.matches("ORDER BY").count(), 1);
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

        let sql = spec.build_query_with_casts(&[Some("::text::uuid"), None]);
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

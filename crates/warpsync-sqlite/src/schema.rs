use crate::error::SqliteError;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const META_MANAGED_TABLES: &str = "managed_tables";
const META_SCHEMA_JSON: &str = "schema_json";

/// Declarative column type for a synced SQLite table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    Text,
    Integer,
    Real,
    Boolean,
    Json,
    Blob,
}

impl ColumnType {
    /// Declared SQLite column type string.
    ///
    /// - `Boolean` uses `BOOLEAN` (NUMERIC affinity, stores 0/1 integers) so `PRAGMA table_info`
    ///   and `Statement::columns().decl_type()` distinguish booleans from plain integers.
    /// - `Json` uses `JSON_TEXT` (TEXT affinity because it contains `TEXT`) so SQLite never
    ///   coerces numeric JSON strings into numbers, while still preserving JSON metadata.
    pub fn sqlite_decl_type(self) -> &'static str {
        match self {
            ColumnType::Text => "TEXT",
            ColumnType::Integer => "INTEGER",
            ColumnType::Real => "REAL",
            ColumnType::Boolean => "BOOLEAN",
            ColumnType::Json => "JSON_TEXT",
            ColumnType::Blob => "BLOB",
        }
    }
}

/// Declarative column definition for a synced SQLite table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_name: Option<String>,
    pub col_type: ColumnType,
    pub nullable: bool,
    pub default_sql: Option<String>,
}

impl ColumnDef {
    pub fn new(name: impl Into<String>, col_type: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            source_name: None,
            col_type,
            nullable,
            default_sql: None,
        }
    }

    pub fn with_default(mut self, default_sql: impl Into<String>) -> Self {
        self.default_sql = Some(default_sql.into());
        self
    }

    pub fn with_source_name(mut self, name: impl Into<String>) -> Self {
        self.source_name = Some(name.into());
        self
    }

    pub fn source_name(&self) -> &str {
        self.source_name.as_deref().unwrap_or(&self.name)
    }
}

/// Declarative secondary index on a synced SQLite table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
}

impl IndexDef {
    pub fn new(name: impl Into<String>, columns: Vec<String>, unique: bool) -> Self {
        Self {
            name: name.into(),
            columns,
            unique,
        }
    }
}

/// Declarative synced table definition.
///
/// Every synced table automatically has `id TEXT PRIMARY KEY NOT NULL` plus its declared typed columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDef {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub indexes: Vec<IndexDef>,
}

impl TableDef {
    pub fn new(name: impl Into<String>, columns: Vec<ColumnDef>, indexes: Vec<IndexDef>) -> Self {
        Self {
            name: name.into(),
            columns,
            indexes,
        }
    }

    /// Returns whether the user explicitly included `id` in `columns`.
    pub(crate) fn includes_id_column(&self) -> bool {
        self.columns.iter().any(|c| c.name.eq_ignore_ascii_case("id"))
    }

    /// Returns all non-`id` columns in declaration order.
    pub(crate) fn data_columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.columns
            .iter()
            .filter(|c| !c.name.eq_ignore_ascii_case("id"))
    }

    /// Looks up a declared non-`id` column by exact name.
    pub(crate) fn find_data_column(&self, name: &str) -> Option<&ColumnDef> {
        self.data_columns().find(|c| c.name == name)
    }
}

/// Top-level declarative local SQLite schema.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SchemaDef {
    pub tables: Vec<TableDef>,
}

impl SchemaDef {
    pub fn new(tables: Vec<TableDef>) -> Self {
        Self { tables }
    }

    pub fn table(&self, name: &str) -> Option<&TableDef> {
        self.tables.iter().find(|t| t.name == name)
    }
}

/// Summary of changes performed by `apply_schema`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SchemaDiffReport {
    pub created_tables: Vec<String>,
    pub rebuilt_tables: Vec<String>,
    pub dropped_tables: Vec<String>,
    /// Pairs of `(table_name, column_name)` added via `ALTER TABLE ADD COLUMN`.
    pub added_columns: Vec<(String, String)>,
    pub created_indexes: Vec<String>,
    pub dropped_indexes: Vec<String>,
    pub resync_triggered: bool,
}

impl SchemaDiffReport {
    pub fn is_empty(&self) -> bool {
        self.created_tables.is_empty()
            && self.rebuilt_tables.is_empty()
            && self.dropped_tables.is_empty()
            && self.added_columns.is_empty()
            && self.created_indexes.is_empty()
            && self.dropped_indexes.is_empty()
            && !self.resync_triggered
    }
}

/// Validates a SQL identifier against `^[a-zA-Z_][a-zA-Z0-9_]*$`.
pub fn is_valid_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Strictly validates a declarative `SchemaDef`.
pub fn validate_schema(schema: &SchemaDef) -> Result<(), SqliteError> {
    let mut seen_tables = BTreeSet::new();
    let mut seen_indexes = BTreeSet::new();

    for table in &schema.tables {
        if !is_valid_identifier(&table.name) {
            return Err(SqliteError::InvalidSchema(format!(
                "invalid table name '{}'",
                table.name
            )));
        }
        let lower_table = table.name.to_ascii_lowercase();
        if lower_table.starts_with("_sync_")
            || lower_table.starts_with("__warpsync_")
            || lower_table.starts_with("sqlite_")
        {
            return Err(SqliteError::InvalidSchema(format!(
                "table name '{}' uses reserved prefix",
                table.name
            )));
        }
        if !seen_tables.insert(lower_table) {
            return Err(SqliteError::InvalidSchema(format!(
                "duplicate table name '{}'",
                table.name
            )));
        }

        let mut seen_cols = BTreeSet::new();
        let mut seen_source_cols = BTreeSet::new();
        for col in &table.columns {
            if !is_valid_identifier(&col.name) {
                return Err(SqliteError::InvalidSchema(format!(
                    "invalid column name '{}' in table '{}'",
                    col.name, table.name
                )));
            }
            let lower_col = col.name.to_ascii_lowercase();
            if !seen_cols.insert(lower_col.clone()) {
                return Err(SqliteError::InvalidSchema(format!(
                    "duplicate column '{}' in table '{}'",
                    col.name, table.name
                )));
            }
            if let Some(ref src) = col.source_name {
                if !is_valid_identifier(src) {
                    return Err(SqliteError::InvalidSchema(format!(
                        "invalid column source_name '{}' on column '{}.{}'",
                        src, table.name, col.name
                    )));
                }
            }
            if !seen_source_cols.insert(col.source_name().to_ascii_lowercase()) {
                return Err(SqliteError::InvalidSchema(format!(
                    "duplicate column source_name '{}' in table '{}'",
                    col.source_name(),
                    table.name
                )));
            }
            if lower_col == "id" && (col.col_type != ColumnType::Text || col.nullable) {
                return Err(SqliteError::InvalidSchema(format!(
                    "reserved primary key column 'id' in table '{}' must be non-null Text",
                    table.name
                )));
            }
            if let Some(ref def) = col.default_sql {
                if def.trim().is_empty() || def.contains(';') {
                    return Err(SqliteError::InvalidSchema(format!(
                        "invalid default_sql '{}' on column '{}.{}'",
                        def, table.name, col.name
                    )));
                }
            }
        }

        for idx in &table.indexes {
            if !is_valid_identifier(&idx.name) {
                return Err(SqliteError::InvalidSchema(format!(
                    "invalid index name '{}' on table '{}'",
                    idx.name, table.name
                )));
            }
            let lower_idx = idx.name.to_ascii_lowercase();
            if lower_idx.starts_with("_sync_")
                || lower_idx.starts_with("idx_sync_")
                || lower_idx.starts_with("__warpsync_")
                || lower_idx.starts_with("idx_warpsync_")
                || lower_idx.starts_with("sqlite_")
            {
                return Err(SqliteError::InvalidSchema(format!(
                    "index name '{}' uses reserved prefix",
                    idx.name
                )));
            }
            if !seen_indexes.insert(lower_idx) {
                return Err(SqliteError::InvalidSchema(format!(
                    "duplicate index name '{}'",
                    idx.name
                )));
            }
            if idx.columns.is_empty() {
                return Err(SqliteError::InvalidSchema(format!(
                    "index '{}' on table '{}' must specify at least one column",
                    idx.name, table.name
                )));
            }
            for col_name in &idx.columns {
                if !is_valid_identifier(col_name) {
                    return Err(SqliteError::InvalidSchema(format!(
                        "invalid column '{}' in index '{}'",
                        col_name, idx.name
                    )));
                }
                let lower_c = col_name.to_ascii_lowercase();
                if lower_c != "id" && !seen_cols.contains(&lower_c) {
                    return Err(SqliteError::InvalidSchema(format!(
                        "index '{}' references unknown column '{}' on table '{}'",
                        idx.name, col_name, table.name
                    )));
                }
            }
        }
    }

    Ok(())
}

/// Ensures all internal WarpSync bookkeeping tables exist.
pub(crate) fn ensure_internal_tables(conn: &Connection) -> Result<(), SqliteError> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS _sync_cursors (
            slice TEXT PRIMARY KEY NOT NULL,
            cursor INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _sync_active_slices (
            slice TEXT PRIMARY KEY NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _sync_needs_resync (
            slice TEXT PRIMARY KEY NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _sync_slice_rows (
            slice TEXT NOT NULL,
            table_name TEXT NOT NULL,
            row_id TEXT NOT NULL,
            PRIMARY KEY (slice, table_name, row_id)
        );

        CREATE INDEX IF NOT EXISTS idx_sync_slice_rows_target
            ON _sync_slice_rows (table_name, row_id);

        CREATE TABLE IF NOT EXISTS _sync_pending (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT UNIQUE NOT NULL,
            slice TEXT NOT NULL,
            ops_json TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            payload_json TEXT,
            before_json TEXT,
            acked INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS _sync_base_backup (
            table_name TEXT NOT NULL,
            row_id TEXT NOT NULL,
            row_json TEXT,
            PRIMARY KEY (table_name, row_id)
        );

        -- Snapshots interrupted between parts: where to continue, and the rows received so far.
        CREATE TABLE IF NOT EXISTS _sync_partial_snapshots (
            slice TEXT PRIMARY KEY NOT NULL,
            cursor INTEGER NOT NULL,
            position TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _sync_partial_snapshot_rows (
            slice TEXT NOT NULL,
            table_name TEXT NOT NULL,
            part INTEGER PRIMARY KEY AUTOINCREMENT,
            row_count INTEGER NOT NULL,
            rows_json TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_sync_partial_snapshot_rows_slice
            ON _sync_partial_snapshot_rows (slice, table_name);

        CREATE TABLE IF NOT EXISTS _sync_meta (
            key TEXT PRIMARY KEY NOT NULL,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS __warpsync_channel_cache (
            channel TEXT PRIMARY KEY,
            generation TEXT NOT NULL,
            seq INTEGER NOT NULL DEFAULT 0,
            bytes INTEGER NOT NULL,
            used_at INTEGER NOT NULL,
            state BLOB NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_warpsync_channel_cache_used_at
            ON __warpsync_channel_cache (used_at, channel, bytes);

        CREATE TABLE IF NOT EXISTS __warpsync_channel_slices (
            channel TEXT NOT NULL,
            slice TEXT NOT NULL,
            PRIMARY KEY (channel, slice)
        );

        DROP INDEX IF EXISTS idx_warpsync_channel_slices_slice;
        CREATE INDEX IF NOT EXISTS idx_warpsync_channel_slices_slice_channel
            ON __warpsync_channel_slices (slice, channel);
        "#,
    )?;
    add_missing_pending_columns(conn)?;
    add_missing_channel_cache_columns(conn)?;
    Ok(())
}

/// Databases created before protocol v4 lack the `seq` column on `__warpsync_channel_cache`.
/// Add it in place with default `0` so existing cached entries migrate cleanly.
fn add_missing_channel_cache_columns(conn: &Connection) -> Result<(), SqliteError> {
    let existing: Vec<String> = {
        let mut stmt = conn.prepare("SELECT name FROM pragma_table_info('__warpsync_channel_cache')")?;
        let names = stmt.query_map([], |row| row.get::<_, String>(0))?;
        names.collect::<Result<_, _>>()?
    };
    if !existing.iter().any(|c| c == "seq") {
        conn.execute_batch(
            "ALTER TABLE __warpsync_channel_cache ADD COLUMN seq INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    Ok(())
}

/// Databases created before the send queue lack its `_sync_pending` columns. Add them in place
/// so mutations queued by an older build survive the upgrade.
fn add_missing_pending_columns(conn: &Connection) -> Result<(), SqliteError> {
    let existing: Vec<String> = {
        let mut stmt = conn.prepare("SELECT name FROM pragma_table_info('_sync_pending')")?;
        let names = stmt.query_map([], |row| row.get::<_, String>(0))?;
        names.collect::<Result<_, _>>()?
    };
    for (name, definition) in [
        ("payload_json", "TEXT"),
        ("before_json", "TEXT"),
        ("acked", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !existing.iter().any(|c| c == name) {
            conn.execute_batch(&format!(
                "ALTER TABLE _sync_pending ADD COLUMN {name} {definition};"
            ))?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct ExistingColumnInfo {
    name: String,
    col_type: String,
    notnull: bool,
    pk: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExistingIndexInfo {
    name: String,
    unique: bool,
    columns: Vec<String>,
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, SqliteError> {
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![name],
            |row| row.get(0),
        )
        .optional()?;
    Ok(exists.is_some())
}

fn inspect_table_columns(
    conn: &Connection,
    table_name: &str,
) -> Result<Vec<ExistingColumnInfo>, SqliteError> {
    let sql = format!("PRAGMA table_info(\"{table_name}\")");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(ExistingColumnInfo {
            name: row.get(1)?,
            col_type: row.get(2)?,
            notnull: row.get::<_, i64>(3)? != 0,
            pk: row.get(5)?,
        })
    })?;
    let mut cols = Vec::new();
    for r in rows {
        cols.push(r?);
    }
    Ok(cols)
}

fn inspect_table_indexes(
    conn: &Connection,
    table_name: &str,
) -> Result<Vec<ExistingIndexInfo>, SqliteError> {
    let list_sql = format!("PRAGMA index_list(\"{table_name}\")");
    let mut stmt = conn.prepare(&list_sql)?;
    let raw_indexes: Vec<(String, bool, String)> = stmt
        .query_map([], |row| {
            let name: String = row.get(1)?;
            let unique: i64 = row.get(2)?;
            let origin: String = row.get(3)?;
            Ok((name, unique != 0, origin))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut result = Vec::new();
    for (idx_name, unique, origin) in raw_indexes {
        // Only manage user-created indexes (`origin == "c"`), never SQLite autoindexes.
        if origin != "c" || idx_name.starts_with("sqlite_autoindex_") {
            continue;
        }
        let info_sql = format!("PRAGMA index_info(\"{idx_name}\")");
        let mut info_stmt = conn.prepare(&info_sql)?;
        let mut cols_with_seq: Vec<(i64, String)> = info_stmt
            .query_map([], |row| {
                let seqno: i64 = row.get(0)?;
                let col_name: Option<String> = row.get(2)?;
                Ok((seqno, col_name.unwrap_or_default()))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        cols_with_seq.sort_by_key(|(seq, _)| *seq);
        let columns = cols_with_seq.into_iter().map(|(_, name)| name).collect();
        result.push(ExistingIndexInfo {
            name: idx_name,
            unique,
            columns,
        });
    }
    Ok(result)
}

fn column_ddl(col: &ColumnDef) -> String {
    let mut ddl = format!("\"{}\" {}", col.name, col.col_type.sqlite_decl_type());
    if !col.nullable {
        ddl.push_str(" NOT NULL");
    }
    if let Some(ref default_sql) = col.default_sql {
        ddl.push_str(" DEFAULT ");
        ddl.push_str(default_sql);
    }
    ddl
}

fn create_table_sql(table: &TableDef) -> String {
    let mut col_defs = Vec::with_capacity(table.columns.len() + 1);
    col_defs.push("\"id\" TEXT PRIMARY KEY NOT NULL".to_string());
    for col in table.data_columns() {
        col_defs.push(column_ddl(col));
    }
    format!(
        "CREATE TABLE \"{}\" ({})",
        table.name,
        col_defs.join(", ")
    )
}

pub(crate) fn create_index_sql(table_name: &str, idx: &IndexDef) -> String {
    let unique = if idx.unique { "UNIQUE " } else { "" };
    let cols: Vec<String> = idx.columns.iter().map(|c| format!("\"{c}\"")).collect();
    format!(
        "CREATE {unique}INDEX \"{}\" ON \"{table_name}\" ({})",
        idx.name,
        cols.join(", ")
    )
}

fn read_meta(conn: &Connection, key: &str) -> Result<Option<String>, SqliteError> {
    let val = conn
        .query_row(
            "SELECT value FROM _sync_meta WHERE key = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()?;
    Ok(val)
}

fn write_meta(conn: &Connection, key: &str, value: &str) -> Result<(), SqliteError> {
    conn.execute(
        "INSERT INTO _sync_meta (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )?;
    Ok(())
}

/// Atomically applies `schema` to `conn`:
/// - Creates bookkeeping tables and new declarative tables/indexes.
/// - Applies additive column changes via `ALTER TABLE ADD COLUMN`, keeping existing rows visible
///   while marking affected slices for re-snapshot so pre-existing rows backfill the new columns.
/// - Marks already-synced slices for re-snapshot when a newly created table belongs to them.
/// - Drops obsolete indexes on managed tables (without triggering resync).
/// - Rebuilds managed tables with breaking changes (removed column, changed column type,
///   changed nullability, changed `source_name`, or non-null added column without a default),
///   clearing `_sync_cursors` and marking active slices in `_sync_needs_resync`.
/// - Drops previously managed tables removed from `schema` and cleans their sync bookkeeping.
/// - Completely idempotent when re-run with an unchanged schema.
pub fn apply_schema(conn: &Connection, schema: &SchemaDef) -> Result<SchemaDiffReport, SqliteError> {
    apply_schema_sliced(conn, schema, None)
}

/// Atomically applies `schema` to `conn` with optional slice-to-table ownership mapping.
///
/// When `slice_tables` is `Some(map)`, each key maps either an exact slice ID or a slice prefix
/// (the segment before `:`) to the list of local table names owned by that slice. On a breaking
/// table rebuild, an additive `ALTER TABLE ADD COLUMN`, or a newly created table belonging to
/// already-synced slices, only affected slices (matching `slice_tables` or currently holding rows
/// for that table in `_sync_slice_rows`) have their cursors and partial snapshots cleared and are
/// marked in `_sync_needs_resync`. Unaffected slices retain their cursors and rows untouched.
///
/// When `slice_tables` is `None`, any resync-requiring table change falls back to clearing all
/// cursors and partial snapshots and marking all known slices for resync.
pub fn apply_schema_sliced(
    conn: &Connection,
    schema: &SchemaDef,
    slice_tables: Option<&BTreeMap<String, Vec<String>>>,
) -> Result<SchemaDiffReport, SqliteError> {
    validate_schema(schema)?;

    if conn.is_autocommit() {
        let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        let report = apply_schema_sliced_in_tx(&tx, schema, slice_tables)?;
        tx.commit()?;
        Ok(report)
    } else {
        conn.execute_batch("SAVEPOINT _sync_apply_schema")?;
        match apply_schema_sliced_in_tx(conn, schema, slice_tables) {
            Ok(report) => {
                conn.execute_batch("RELEASE SAVEPOINT _sync_apply_schema")?;
                Ok(report)
            }
            Err(err) => {
                let _ = conn.execute_batch(
                    "ROLLBACK TO SAVEPOINT _sync_apply_schema;
                     RELEASE SAVEPOINT _sync_apply_schema;",
                );
                Err(err)
            }
        }
    }
}

fn apply_schema_sliced_in_tx(
    tx: &Connection,
    schema: &SchemaDef,
    slice_tables: Option<&BTreeMap<String, Vec<String>>>,
) -> Result<SchemaDiffReport, SqliteError> {
    ensure_internal_tables(tx)?;

    let mut report = SchemaDiffReport::default();

    let prev_managed: Vec<String> = match read_meta(tx, META_MANAGED_TABLES)? {
        Some(raw) => serde_json::from_str(&raw)?,
        None => Vec::new(),
    };
    let prev_schema: Option<SchemaDef> = match read_meta(tx, META_SCHEMA_JSON)? {
        Some(raw) => Some(serde_json::from_str(&raw)?),
        None => None,
    };

    let new_table_names: BTreeSet<&str> = schema.tables.iter().map(|t| t.name.as_str()).collect();

    // 1. Drop previously managed tables removed from SchemaDef.
    for old_name in &prev_managed {
        if !new_table_names.contains(old_name.as_str()) {
            if is_valid_identifier(old_name) && table_exists(tx, old_name)? {
                tx.execute(&format!("DROP TABLE IF EXISTS \"{old_name}\""), [])?;
                report.dropped_tables.push(old_name.clone());
            }
            tx.execute(
                "DELETE FROM _sync_slice_rows WHERE table_name = ?1",
                params![old_name],
            )?;
            tx.execute(
                "DELETE FROM _sync_base_backup WHERE table_name = ?1",
                params![old_name],
            )?;
        }
    }

    // 2. Create, alter, or rebuild tables in SchemaDef.
    for table in &schema.tables {
        if !table_exists(tx, &table.name)? {
            tx.execute(&create_table_sql(table), [])?;
            report.created_tables.push(table.name.clone());
            for idx in &table.indexes {
                tx.execute(&create_index_sql(&table.name, idx), [])?;
                report.created_indexes.push(idx.name.clone());
            }
            if mark_table_slices_for_resync(tx, &table.name, slice_tables)? {
                report.resync_triggered = true;
            }
            continue;
        }

        let existing_cols = inspect_table_columns(tx, &table.name)?;
        let prev_table_def = prev_schema
            .as_ref()
            .and_then(|s| s.table(&table.name));

        let existing_by_name: BTreeMap<&str, &ExistingColumnInfo> = existing_cols
            .iter()
            .map(|c| (c.name.as_str(), c))
            .collect();

        // Determine if any breaking schema change occurred on this table.
        let mut breaking = false;

        // Check `id` primary key integrity.
        match existing_by_name.get("id") {
            Some(id_col) if id_col.col_type.eq_ignore_ascii_case("TEXT") && id_col.pk > 0 => {}
            _ => breaking = true,
        }

        // Check for removed columns.
        if !breaking {
            let desired_data_names: BTreeSet<&str> =
                table.data_columns().map(|c| c.name.as_str()).collect();
            for ex in &existing_cols {
                if ex.name.eq_ignore_ascii_case("id") {
                    continue;
                }
                if !desired_data_names.contains(ex.name.as_str()) {
                    breaking = true;
                    break;
                }
            }
        }

        // Check existing columns for type/nullability/source_name changes and new columns for ADD COLUMN feasibility.
        let mut columns_to_add: Vec<&ColumnDef> = Vec::new();
        if !breaking {
            for col in table.data_columns() {
                if let Some(ex) = existing_by_name.get(col.name.as_str()) {
                    if !ex
                        .col_type
                        .eq_ignore_ascii_case(col.col_type.sqlite_decl_type())
                    {
                        breaking = true;
                        break;
                    }
                    if ex.notnull != !col.nullable {
                        breaking = true;
                        break;
                    }
                    if let Some(prev_col) =
                        prev_table_def.and_then(|pt| pt.find_data_column(&col.name))
                    {
                        if prev_col.col_type != col.col_type
                            || prev_col.nullable != col.nullable
                            || prev_col.source_name() != col.source_name()
                        {
                            breaking = true;
                            break;
                        }
                    }
                } else {
                    // SQLite forbids `ALTER TABLE ADD COLUMN ... NOT NULL` without a DEFAULT.
                    if !col.nullable && col.default_sql.is_none() {
                        breaking = true;
                        break;
                    }
                    columns_to_add.push(col);
                }
            }
        }

        if breaking {
            // Breaking local cache change: drop & recreate table, clear sync ownership & cursors.
            mark_table_slices_for_resync(tx, &table.name, slice_tables)?;

            tx.execute(&format!("DROP TABLE IF EXISTS \"{}\"", table.name), [])?;
            tx.execute(&create_table_sql(table), [])?;
            tx.execute(
                "DELETE FROM _sync_slice_rows WHERE table_name = ?1",
                params![&table.name],
            )?;
            tx.execute(
                "DELETE FROM _sync_base_backup WHERE table_name = ?1",
                params![&table.name],
            )?;

            report.rebuilt_tables.push(table.name.clone());
            report.resync_triggered = true;

            for idx in &table.indexes {
                tx.execute(&create_index_sql(&table.name, idx), [])?;
                report.created_indexes.push(idx.name.clone());
            }
            continue;
        }

        // Additive column updates via ALTER TABLE. Existing rows remain readable while
        // offline/reconnecting, and affected slices are marked to re-snapshot so server-side
        // values for the new columns backfill automatically instead of staying NULL/DEFAULT.
        if !columns_to_add.is_empty() {
            for col in columns_to_add {
                let alter_sql = format!(
                    "ALTER TABLE \"{}\" ADD COLUMN {}",
                    table.name,
                    column_ddl(col)
                );
                tx.execute(&alter_sql, [])?;
                report
                    .added_columns
                    .push((table.name.clone(), col.name.clone()));
            }
            if mark_table_slices_for_resync(tx, &table.name, slice_tables)? {
                report.resync_triggered = true;
            }
        }

        // Diff indexes on this managed table.
        let existing_indexes = inspect_table_indexes(tx, &table.name)?;
        let desired_by_name: BTreeMap<&str, &IndexDef> = table
            .indexes
            .iter()
            .map(|i| (i.name.as_str(), i))
            .collect();

        let mut kept_indexes = BTreeSet::new();
        for ex_idx in &existing_indexes {
            let matches_desired = desired_by_name.get(ex_idx.name.as_str()).is_some_and(|d| {
                d.unique == ex_idx.unique && d.columns == ex_idx.columns
            });
            if matches_desired {
                kept_indexes.insert(ex_idx.name.as_str());
            } else {
                tx.execute(&format!("DROP INDEX IF EXISTS \"{}\"", ex_idx.name), [])?;
                report.dropped_indexes.push(ex_idx.name.clone());
            }
        }

        for idx in &table.indexes {
            if !kept_indexes.contains(idx.name.as_str()) {
                tx.execute(&create_index_sql(&table.name, idx), [])?;
                report.created_indexes.push(idx.name.clone());
            }
        }
    }

    // 3. Persist updated managed table registry and schema metadata.
    let managed_names: Vec<&str> = schema.tables.iter().map(|t| t.name.as_str()).collect();
    write_meta(
        tx,
        META_MANAGED_TABLES,
        &serde_json::to_string(&managed_names)?,
    )?;
    write_meta(tx, META_SCHEMA_JSON, &serde_json::to_string(schema)?)?;

    Ok(report)
}

/// Clears cursors and any interrupted partial snapshot state for slices affected by a schema
/// change on `table_name`, and marks them in `_sync_needs_resync`.
///
/// Returns `true` if at least one synced/active/partial slice was marked for resync.
fn mark_table_slices_for_resync(
    tx: &Connection,
    table_name: &str,
    slice_tables: Option<&BTreeMap<String, Vec<String>>>,
) -> Result<bool, SqliteError> {
    let mut affected_slices: BTreeSet<String> = BTreeSet::new();

    if let Some(slice_map) = slice_tables {
        // 1) Any slice currently owning rows for this table in `_sync_slice_rows`.
        {
            let mut stmt = tx.prepare(
                "SELECT DISTINCT slice FROM _sync_slice_rows WHERE table_name = ?1",
            )?;
            let rows = stmt.query_map(params![table_name], |row| row.get::<_, String>(0))?;
            for r in rows {
                affected_slices.insert(r?);
            }
        }

        // 2) Any active, cursored, or partially-snapshotted slice whose exact ID or prefix
        //    (before `:`) maps to this table.
        {
            let mut stmt = tx.prepare(
                "SELECT slice FROM _sync_active_slices
                 UNION
                 SELECT slice FROM _sync_cursors
                 UNION
                 SELECT slice FROM _sync_partial_snapshots",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for r in rows {
                let slice = r?;
                if slice_owns_table(slice_map, &slice, table_name) {
                    affected_slices.insert(slice);
                }
            }
        }
    } else {
        let mut stmt = tx.prepare(
            "SELECT slice FROM _sync_active_slices
             UNION
             SELECT slice FROM _sync_cursors
             UNION
             SELECT slice FROM _sync_partial_snapshots
             UNION
             SELECT DISTINCT slice FROM _sync_slice_rows",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        for r in rows {
            affected_slices.insert(r?);
        }
    }

    if affected_slices.is_empty() {
        return Ok(false);
    }

    for slice in &affected_slices {
        tx.execute("DELETE FROM _sync_cursors WHERE slice = ?1", params![slice])?;
        tx.execute(
            "DELETE FROM _sync_partial_snapshots WHERE slice = ?1",
            params![slice],
        )?;
        tx.execute(
            "DELETE FROM _sync_partial_snapshot_rows WHERE slice = ?1",
            params![slice],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO _sync_needs_resync (slice) VALUES (?1)",
            params![slice],
        )?;
    }

    Ok(true)
}

fn slice_owns_table(
    slice_map: &BTreeMap<String, Vec<String>>,
    slice: &str,
    table_name: &str,
) -> bool {
    if let Some(tables) = slice_map.get(slice) {
        if tables.iter().any(|t| t == table_name) {
            return true;
        }
    }
    if let Some((prefix, _)) = slice.split_once(':') {
        if let Some(tables) = slice_map.get(prefix) {
            if tables.iter().any(|t| t == table_name) {
                return true;
            }
        }
    }
    false
}

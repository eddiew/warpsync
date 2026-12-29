//! Typed SQLite client core with declarative schema auto-diff, optimistic overlay, and reactive queries.

pub mod codec;
pub mod error;
pub mod reactive;
pub mod schema;
pub mod store;

pub use codec::SqlValue;
pub use error::SqliteError;
pub use reactive::{
    extract_referenced_tables, ReactiveSqliteClient, SubscriptionId, TableChangeEvent,
    TableSubscriptionId,
};
pub use rusqlite;
pub use schema::{
    apply_schema, apply_schema_sliced, is_valid_identifier, validate_schema, ColumnDef, ColumnType,
    IndexDef, SchemaDef, SchemaDiffReport, TableDef,
};
pub use store::{
    open_readonly_connection, query_raw_on_conn, query_rows_on_conn, query_rows_sql_on_conn,
    read_channel_cache_on_conn, ApplyOutcome, ChannelCacheEntry, ChannelCacheRecord,
    ChannelCacheVersion, LocalWriteResult, OutgoingMutation, PendingMutation, RawQueryResult,
    SqliteClientStore, SyncedChannelCacheWrite, DEFAULT_CHANNEL_CACHE_MAX_BYTES,
};

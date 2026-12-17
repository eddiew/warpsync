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
pub use schema::{
    apply_schema, apply_schema_sliced, is_valid_identifier, validate_schema, ColumnDef, ColumnType,
    IndexDef, SchemaDef, SchemaDiffReport, TableDef,
};
pub use store::{ApplyOutcome, LocalWriteResult, SqliteClientStore};

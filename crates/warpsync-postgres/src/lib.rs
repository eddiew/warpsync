//! Postgres `xmin`-gated `AsyncChangeSource` and declarative snapshot reader for WarpSync.

pub mod auth;
pub mod error;
pub mod schema;
pub mod snapshot;
pub mod source;
pub mod triggers;
pub mod writer;

pub use auth::{PostgresSliceAuthRules, PostgresSliceAuthorizer};
pub use error::{validate_filter_sql, validate_identifier, PgSyncError};
pub use schema::{migrate_client, migrate_pool, MIGRATION_SQL};
pub use snapshot::{
    read_snapshot_client, read_snapshot_raw_client, SnapshotSchema, TableSnapshotSpec,
};
pub use source::PostgresChangeSource;
pub use triggers::{
    apply_capture_triggers, apply_capture_triggers_with_options, drop_capture_triggers,
    verify_capture_triggers, verify_capture_triggers_with_options, TriggerOptions, TriggerReport,
    WAKEUP_CHANNEL,
};
pub use writer::{write_tx, TxOutboxBuffer};

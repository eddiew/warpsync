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
pub use schema::{
    migrate_client, migrate_client_locked, migrate_pool, migrate_pool_locked,
    ADVISORY_LOCK_MIGRATE, ADVISORY_LOCK_PRUNE, ADVISORY_LOCK_PUBLISHER, CONTROL_CHANNEL,
    MIGRATION_SQL, PUBLISHED_CHANNEL,
};
pub use snapshot::{
    read_snapshot_client, SnapshotSchema, TableSnapshotSpec, DEFAULT_SNAPSHOT_PART_BYTES,
};
pub use source::{PostgresChangeSource, RevocationEvent, TailMode};
pub use triggers::{
    apply_capture_triggers, apply_capture_triggers_with_options,
    apply_capture_triggers_with_options_locked, drop_capture_triggers, verify_capture_triggers,
    verify_capture_triggers_with_options, TriggerOptions, TriggerReport, WAKEUP_CHANNEL,
};
pub use writer::{write_tx, TxOutboxBuffer};

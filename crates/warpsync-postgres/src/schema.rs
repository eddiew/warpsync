use crate::error::PgSyncError;

/// DDL statements for the WarpSync Postgres outbox and retention metadata tables.
pub const MIGRATION_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS sync_outbox (
    xid BIGINT NOT NULL,
    slice TEXT NOT NULL,
    ops JSONB NOT NULL,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (xid, slice)
);

CREATE INDEX IF NOT EXISTS idx_sync_outbox_slice_xid
    ON sync_outbox (slice, xid);

CREATE TABLE IF NOT EXISTS sync_outbox_meta (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    retention_floor BIGINT NOT NULL DEFAULT 0
);

INSERT INTO sync_outbox_meta (id, retention_floor)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS sync_settled_requests (
    slice TEXT NOT NULL,
    request_id TEXT NOT NULL,
    xid BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (slice, request_id)
);

CREATE INDEX IF NOT EXISTS idx_sync_settled_requests_slice_xid
    ON sync_settled_requests (slice, xid);

CREATE TABLE IF NOT EXISTS sync_trigger_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"#;

/// Applies the WarpSync outbox schema migration using an existing `tokio_postgres::Client`.
pub async fn migrate_client(client: &tokio_postgres::Client) -> Result<(), PgSyncError> {
    client.batch_execute(MIGRATION_SQL).await?;
    Ok(())
}

/// Applies the WarpSync outbox schema migration using a `deadpool_postgres::Pool`.
pub async fn migrate_pool(pool: &deadpool_postgres::Pool) -> Result<(), PgSyncError> {
    let client = pool.get().await?;
    migrate_client(&client).await
}

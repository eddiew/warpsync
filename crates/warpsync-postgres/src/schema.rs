use crate::error::PgSyncError;

/// DDL statements for the WarpSync Postgres outbox and retention metadata tables.
pub const MIGRATION_SQL: &str = r#"
CREATE SEQUENCE IF NOT EXISTS sync_outbox_write_seq;

CREATE TABLE IF NOT EXISTS sync_outbox (
    xid BIGINT NOT NULL,
    slice TEXT NOT NULL,
    write_seq BIGINT NOT NULL DEFAULT nextval('sync_outbox_write_seq'),
    published_seq BIGINT,
    ops JSONB NOT NULL,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (xid, slice)
);

ALTER TABLE sync_outbox
    ADD COLUMN IF NOT EXISTS write_seq BIGINT NOT NULL DEFAULT nextval('sync_outbox_write_seq');

ALTER TABLE sync_outbox
    ADD COLUMN IF NOT EXISTS published_seq BIGINT;

DROP INDEX IF EXISTS idx_sync_outbox_slice_xid;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_published_seq
    ON sync_outbox (published_seq)
    WHERE published_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_slice_published_seq
    ON sync_outbox (slice, published_seq)
    WHERE published_seq IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_outbox_unpublished_xid
    ON sync_outbox (xid)
    WHERE published_seq IS NULL;

CREATE TABLE IF NOT EXISTS sync_outbox_meta (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    retention_floor BIGINT NOT NULL DEFAULT 0,
    last_published_seq BIGINT NOT NULL DEFAULT 0
);

ALTER TABLE sync_outbox_meta
    ADD COLUMN IF NOT EXISTS last_published_seq BIGINT NOT NULL DEFAULT 0;

INSERT INTO sync_outbox_meta (id, retention_floor, last_published_seq)
VALUES (1, 0, 0)
ON CONFLICT (id) DO NOTHING;

DO $$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
    v_max_xid BIGINT;
    v_xmin BIGINT;
BEGIN
    SELECT retention_floor, last_published_seq
    INTO v_floor, v_last
    FROM sync_outbox_meta
    WHERE id = 1
    FOR UPDATE;

    IF v_last = 0 THEN
        v_xmin := pg_snapshot_xmin(pg_current_snapshot())::text::bigint;
        SELECT COALESCE(MAX(xid), 0) INTO v_max_xid
        FROM sync_outbox
        WHERE published_seq IS NULL AND xid < v_xmin;

        IF v_floor > 0 OR v_max_xid > 0 THEN
            UPDATE sync_outbox
            SET published_seq = xid
            WHERE published_seq IS NULL AND xid < v_xmin;

            UPDATE sync_outbox_meta
            SET last_published_seq = GREATEST(v_floor, v_max_xid)
            WHERE id = 1;
        END IF;
    END IF;
END $$;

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

CREATE OR REPLACE FUNCTION warpsync_publish_outbox()
RETURNS BIGINT
LANGUAGE plpgsql
AS $warpsync_pub$
DECLARE
    v_last BIGINT;
    v_next BIGINT;
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM sync_outbox
        WHERE published_seq IS NULL
          AND xid < pg_snapshot_xmin(pg_current_snapshot())::text::bigint
    ) THEN
        RETURN COALESCE((SELECT last_published_seq FROM sync_outbox_meta WHERE id = 1), 0);
    END IF;

    SELECT last_published_seq
    INTO v_last
    FROM sync_outbox_meta
    WHERE id = 1
    FOR UPDATE;

    WITH batch AS (
        SELECT
            xid,
            v_last + ROW_NUMBER() OVER (ORDER BY MAX(write_seq) ASC, xid ASC) AS pseq
        FROM sync_outbox
        WHERE published_seq IS NULL
          AND xid < pg_snapshot_xmin(pg_current_snapshot())::text::bigint
        GROUP BY xid
    ),
    upd AS (
        UPDATE sync_outbox o
        SET published_seq = b.pseq
        FROM batch b
        WHERE o.xid = b.xid
          AND o.published_seq IS NULL
        RETURNING b.pseq
    )
    SELECT COALESCE(MAX(pseq), v_last) INTO v_next FROM upd;

    IF v_next > v_last THEN
        UPDATE sync_outbox_meta
        SET last_published_seq = v_next
        WHERE id = 1;
    END IF;

    RETURN v_next;
END;
$warpsync_pub$;

CREATE OR REPLACE FUNCTION warpsync_read_changes(
    p_slice TEXT,
    p_after BIGINT,
    p_limit BIGINT
)
RETURNS TABLE (
    retention_floor BIGINT,
    last_published_seq BIGINT,
    published_seq BIGINT,
    xid BIGINT,
    slice TEXT,
    ops JSONB,
    request_id TEXT
)
LANGUAGE plpgsql
AS $warpsync_rc$
DECLARE
    v_last BIGINT;
BEGIN
    v_last := warpsync_publish_outbox();

    IF p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            COALESCE(m.retention_floor, 0),
            COALESCE(m.last_published_seq, 0),
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT
        FROM sync_outbox_meta m
        WHERE m.id = 1;
        RETURN;
    END IF;

    RETURN QUERY
    WITH meta AS (
        SELECT
            COALESCE(m.retention_floor, 0) AS retention_floor,
            COALESCE(m.last_published_seq, 0) AS last_published_seq
        FROM sync_outbox_meta m
        WHERE m.id = 1
    ),
    matched AS (
        SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
        FROM sync_outbox o
        CROSS JOIN meta m
        WHERE p_after >= m.retention_floor
          AND o.slice = p_slice
          AND o.published_seq IS NOT NULL
          AND o.published_seq > p_after
        ORDER BY o.published_seq ASC
        LIMIT p_limit
    )
    SELECT
        m.retention_floor,
        m.last_published_seq,
        matched.published_seq,
        matched.xid,
        matched.slice,
        matched.ops,
        matched.request_id
    FROM meta m
    LEFT JOIN matched ON TRUE
    ORDER BY matched.published_seq ASC NULLS LAST;
END;
$warpsync_rc$;

CREATE OR REPLACE FUNCTION warpsync_tail_committed(
    p_after BIGINT,
    p_limit BIGINT
)
RETURNS TABLE (
    retention_floor BIGINT,
    last_published_seq BIGINT,
    published_seq BIGINT,
    xid BIGINT,
    slice TEXT,
    ops JSONB,
    request_id TEXT
)
LANGUAGE plpgsql
AS $warpsync_tc$
DECLARE
    v_last BIGINT;
BEGIN
    v_last := warpsync_publish_outbox();

    IF p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            COALESCE(m.retention_floor, 0),
            COALESCE(m.last_published_seq, 0),
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT
        FROM sync_outbox_meta m
        WHERE m.id = 1;
        RETURN;
    END IF;

    IF (v_last - p_after) <= p_limit THEN
        RETURN QUERY
        WITH meta AS (
            SELECT
                COALESCE(m.retention_floor, 0) AS retention_floor,
                LEAST(COALESCE(m.last_published_seq, 0), v_last) AS last_published_seq
            FROM sync_outbox_meta m
            WHERE m.id = 1
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            CROSS JOIN meta m
            WHERE p_after >= m.retention_floor
              AND o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC, o.slice ASC
        )
        SELECT
            m.retention_floor,
            m.last_published_seq,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM meta m
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    ELSE
        RETURN QUERY
        WITH meta AS (
            SELECT
                COALESCE(m.retention_floor, 0) AS retention_floor,
                COALESCE(m.last_published_seq, 0) AS last_published_seq
            FROM sync_outbox_meta m
            WHERE m.id = 1
        ),
        page_seqs AS (
            SELECT DISTINCT o.published_seq
            FROM sync_outbox o
            CROSS JOIN meta m
            WHERE p_after >= m.retention_floor
              AND o.published_seq IS NOT NULL
              AND o.published_seq > p_after
            ORDER BY o.published_seq ASC
            LIMIT p_limit
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            INNER JOIN page_seqs p ON o.published_seq = p.published_seq
        )
        SELECT
            m.retention_floor,
            m.last_published_seq,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM meta m
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    END IF;
END;
$warpsync_tc$;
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

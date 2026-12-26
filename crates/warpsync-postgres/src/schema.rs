use crate::error::PgSyncError;

/// Postgres `LISTEN`/`NOTIFY` channel signaled by the HA publisher leader once per published batch
/// so read-only follower nodes wake up immediately after `published_seq` commits.
pub const PUBLISHED_CHANNEL: &str = "warpsync_published";

/// Postgres `LISTEN`/`NOTIFY` channel signaled on cluster-wide control-plane events (such as
/// slice revocations recorded in `sync_revocations`).
pub const CONTROL_CHANNEL: &str = "warpsync_control";

/// Postgres session advisory lock key held by the single active HA publisher leader.
pub const ADVISORY_LOCK_PUBLISHER: i64 = 0x5753_5055_424C_0001;

/// Postgres advisory lock key serializing concurrent startup DDL / trigger installation in HA mode.
pub const ADVISORY_LOCK_MIGRATE: i64 = 0x5753_4D49_4752_0002;

/// Postgres advisory lock key ensuring at most one HA node runs retention pruning at a time.
pub const ADVISORY_LOCK_PRUNE: i64 = 0x5753_5052_554E_0003;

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

-- Upgrades an outbox from before `published_seq`, when cursors were transaction ids. Existing rows
-- keep theirs. Numbering continues after the newest transaction id in the whole database: clients
-- hold cursors up to that, and would skip any later change numbered below their own.
DO $$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
BEGIN
    SELECT retention_floor, last_published_seq
    INTO v_floor, v_last
    FROM sync_outbox_meta
    WHERE id = 1
    FOR UPDATE;

    IF v_last = 0 THEN
        IF v_floor > 0 OR EXISTS (SELECT 1 FROM sync_outbox WHERE published_seq IS NULL) THEN
            UPDATE sync_outbox
            SET published_seq = xid
            WHERE published_seq IS NULL;

            UPDATE sync_outbox_meta
            SET last_published_seq =
                GREATEST(v_floor, pg_snapshot_xmax(pg_current_snapshot())::text::bigint)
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

CREATE INDEX IF NOT EXISTS idx_sync_settled_requests_created_at
    ON sync_settled_requests (created_at);

CREATE TABLE IF NOT EXISTS sync_trigger_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_revocations (
    seq BIGSERIAL PRIMARY KEY,
    slice TEXT,
    client_id TEXT,
    subject TEXT,
    origin_node TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE sync_revocations
    ADD COLUMN IF NOT EXISTS origin_node TEXT;

ALTER TABLE sync_revocations
    ADD COLUMN IF NOT EXISTS subject TEXT;

ALTER TABLE sync_revocations
    ALTER COLUMN slice DROP NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sync_revocations_created_at
    ON sync_revocations (created_at);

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
    v_floor BIGINT;
    v_last BIGINT;
    v_has_unpublished BOOLEAN;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM sync_outbox o WHERE o.published_seq IS NULL
    ) INTO v_has_unpublished;

    IF v_has_unpublished THEN
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1
        FOR UPDATE;

        -- Fused live-commit fast path: when the tailer is caught up (`p_after = v_last`),
        -- publish up to `p_limit` transactions and return them directly via `UPDATE ... RETURNING`
        -- in one statement without a second scan of `sync_outbox`.
        IF p_limit > 0 AND p_after = v_last AND p_after >= v_floor THEN
            RETURN QUERY
            WITH batch AS (
                SELECT
                    o.xid,
                    v_last + ROW_NUMBER() OVER (ORDER BY MAX(o.write_seq) ASC, o.xid ASC) AS pseq
                FROM sync_outbox o
                WHERE o.published_seq IS NULL
                GROUP BY o.xid
                ORDER BY MAX(o.write_seq) ASC, o.xid ASC
                LIMIT p_limit
            ),
            upd AS (
                UPDATE sync_outbox o
                SET published_seq = b.pseq
                FROM batch b
                WHERE o.xid = b.xid
                  AND o.published_seq IS NULL
                RETURNING o.published_seq, o.xid, o.slice, o.ops, o.request_id
            ),
            max_p AS (
                SELECT COALESCE(MAX(u.published_seq), v_last) AS next_last FROM upd u
            ),
            meta_upd AS (
                UPDATE sync_outbox_meta m
                SET last_published_seq = mp.next_last
                FROM max_p mp
                WHERE m.id = 1 AND mp.next_last > v_last
            )
            SELECT
                v_floor,
                mp.next_last,
                u.published_seq,
                u.xid,
                u.slice,
                u.ops,
                u.request_id
            FROM max_p mp
            LEFT JOIN upd u ON TRUE
            ORDER BY u.published_seq ASC NULLS LAST, u.slice ASC NULLS LAST;
            RETURN;
        END IF;

        v_last := warpsync_publish_outbox();
    ELSE
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1;
    END IF;

    IF p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            v_floor,
            v_last,
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT;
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

CREATE OR REPLACE FUNCTION warpsync_read_changes_readonly(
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
AS $warpsync_rc_ro$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
BEGIN
    SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
    INTO v_floor, v_last
    FROM sync_outbox_meta m
    WHERE m.id = 1;

    IF p_after < v_floor OR p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            v_floor,
            v_last,
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT;
        RETURN;
    END IF;

    RETURN QUERY
    WITH matched AS (
        SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
        FROM sync_outbox o
        WHERE o.slice = p_slice
          AND o.published_seq IS NOT NULL
          AND o.published_seq > p_after
          AND o.published_seq <= v_last
        ORDER BY o.published_seq ASC
        LIMIT p_limit
    )
    SELECT
        v_floor,
        v_last,
        matched.published_seq,
        matched.xid,
        matched.slice,
        matched.ops,
        matched.request_id
    FROM (SELECT 1) AS _sentinel
    LEFT JOIN matched ON TRUE
    ORDER BY matched.published_seq ASC NULLS LAST;
END;
$warpsync_rc_ro$;

CREATE OR REPLACE FUNCTION warpsync_tail_committed_readonly(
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
AS $warpsync_tc_ro$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
BEGIN
    SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
    INTO v_floor, v_last
    FROM sync_outbox_meta m
    WHERE m.id = 1;

    IF p_after < v_floor OR p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            v_floor,
            v_last,
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT;
        RETURN;
    END IF;

    IF (v_last - p_after) <= p_limit THEN
        RETURN QUERY
        WITH matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            WHERE o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC, o.slice ASC
        )
        SELECT
            v_floor,
            v_last,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM (SELECT 1) AS _sentinel
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    ELSE
        RETURN QUERY
        WITH page_seqs AS (
            SELECT DISTINCT o.published_seq
            FROM sync_outbox o
            WHERE o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC
            LIMIT p_limit
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            INNER JOIN page_seqs p ON o.published_seq = p.published_seq
        )
        SELECT
            v_floor,
            v_last,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM (SELECT 1) AS _sentinel
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    END IF;
END;
$warpsync_tc_ro$;

CREATE OR REPLACE FUNCTION warpsync_tail_committed_leader(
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
AS $warpsync_tc_lead$
DECLARE
    v_floor BIGINT;
    v_last BIGINT;
    v_prev_last BIGINT;
    v_has_unpublished BOOLEAN;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM sync_outbox o WHERE o.published_seq IS NULL
    ) INTO v_has_unpublished;

    IF v_has_unpublished THEN
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1
        FOR UPDATE;

        v_prev_last := v_last;

        IF p_limit > 0 AND p_after = v_last AND p_after >= v_floor THEN
            RETURN QUERY
            WITH batch AS (
                SELECT
                    o.xid,
                    v_last + ROW_NUMBER() OVER (ORDER BY MAX(o.write_seq) ASC, o.xid ASC) AS pseq
                FROM sync_outbox o
                WHERE o.published_seq IS NULL
                GROUP BY o.xid
                ORDER BY MAX(o.write_seq) ASC, o.xid ASC
                LIMIT p_limit
            ),
            upd AS (
                UPDATE sync_outbox o
                SET published_seq = b.pseq
                FROM batch b
                WHERE o.xid = b.xid
                  AND o.published_seq IS NULL
                RETURNING o.published_seq, o.xid, o.slice, o.ops, o.request_id
            ),
            max_p AS (
                SELECT COALESCE(MAX(u.published_seq), v_last) AS next_last FROM upd u
            ),
            meta_upd AS (
                UPDATE sync_outbox_meta m
                SET last_published_seq = mp.next_last
                FROM max_p mp
                WHERE m.id = 1 AND mp.next_last > v_last
            )
            SELECT
                v_floor,
                mp.next_last,
                u.published_seq,
                u.xid,
                u.slice,
                u.ops,
                u.request_id
            FROM max_p mp
            LEFT JOIN upd u ON TRUE
            ORDER BY u.published_seq ASC NULLS LAST, u.slice ASC NULLS LAST;

            IF EXISTS (
                SELECT 1 FROM sync_outbox_meta m WHERE m.id = 1 AND m.last_published_seq > v_prev_last
            ) THEN
                PERFORM pg_notify('warpsync_published', '');
            END IF;
            RETURN;
        END IF;

        v_last := warpsync_publish_outbox();
        IF v_last > v_prev_last THEN
            PERFORM pg_notify('warpsync_published', '');
        END IF;
    ELSE
        SELECT COALESCE(m.retention_floor, 0), COALESCE(m.last_published_seq, 0)
        INTO v_floor, v_last
        FROM sync_outbox_meta m
        WHERE m.id = 1;
    END IF;

    IF p_after < v_floor OR p_after >= v_last OR p_limit <= 0 THEN
        RETURN QUERY
        SELECT
            v_floor,
            v_last,
            NULL::BIGINT,
            NULL::BIGINT,
            NULL::TEXT,
            NULL::JSONB,
            NULL::TEXT;
        RETURN;
    END IF;

    IF (v_last - p_after) <= p_limit THEN
        RETURN QUERY
        WITH matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            WHERE o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC, o.slice ASC
        )
        SELECT
            v_floor,
            v_last,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM (SELECT 1) AS _sentinel
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    ELSE
        RETURN QUERY
        WITH page_seqs AS (
            SELECT DISTINCT o.published_seq
            FROM sync_outbox o
            WHERE o.published_seq IS NOT NULL
              AND o.published_seq > p_after
              AND o.published_seq <= v_last
            ORDER BY o.published_seq ASC
            LIMIT p_limit
        ),
        matched AS (
            SELECT o.published_seq, o.xid, o.slice, o.ops, o.request_id
            FROM sync_outbox o
            INNER JOIN page_seqs p ON o.published_seq = p.published_seq
        )
        SELECT
            v_floor,
            v_last,
            matched.published_seq,
            matched.xid,
            matched.slice,
            matched.ops,
            matched.request_id
        FROM (SELECT 1) AS _sentinel
        LEFT JOIN matched ON TRUE
        ORDER BY matched.published_seq ASC NULLS LAST, matched.slice ASC NULLS LAST;
    END IF;
END;
$warpsync_tc_lead$;
"#;

/// Applies the WarpSync outbox schema migration using an existing `tokio_postgres::Client`.
pub async fn migrate_client(client: &tokio_postgres::Client) -> Result<(), PgSyncError> {
    client.batch_execute(MIGRATION_SQL).await?;
    Ok(())
}

/// Applies the WarpSync outbox schema migration while holding [`ADVISORY_LOCK_MIGRATE`] so
/// concurrent HA startups never deadlock on DDL statements.
pub async fn migrate_client_locked(client: &tokio_postgres::Client) -> Result<(), PgSyncError> {
    client
        .execute("SELECT pg_advisory_lock($1)", &[&ADVISORY_LOCK_MIGRATE])
        .await?;
    let res = migrate_client(client).await;
    let _ = client
        .execute("SELECT pg_advisory_unlock($1)", &[&ADVISORY_LOCK_MIGRATE])
        .await;
    res
}

/// Applies the WarpSync outbox schema migration using a `deadpool_postgres::Pool`.
pub async fn migrate_pool(pool: &deadpool_postgres::Pool) -> Result<(), PgSyncError> {
    let client = pool.get().await?;
    migrate_client(&client).await
}

/// Applies the WarpSync outbox schema migration using a `deadpool_postgres::Pool` serialized
/// behind [`ADVISORY_LOCK_MIGRATE`].
pub async fn migrate_pool_locked(pool: &deadpool_postgres::Pool) -> Result<(), PgSyncError> {
    let client = pool.get().await?;
    migrate_client_locked(&client).await
}

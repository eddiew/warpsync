use crate::error::{i64_to_u64, u64_to_i64, PgSyncError};
use crate::snapshot::{read_snapshot_client, read_snapshot_raw_client, SnapshotSchema};
use std::sync::Arc;
use warpsync_protocol::{
    AsyncChangeSource, BoxFuture, CommittedTx, Cursor, RawSliceSnapshot, RequestId, RowOp, SliceId,
    SliceSnapshot, SourceError,
};

const READ_CHANGES_SQL: &str = "\
WITH snap AS ( \
    SELECT \
        COALESCE((SELECT retention_floor FROM sync_outbox_meta WHERE id = 1), 0) AS retention_floor, \
        pg_snapshot_xmin(pg_current_snapshot())::text::bigint AS xmin \
), \
matched AS ( \
    SELECT o.xid, o.slice, o.ops, o.request_id \
    FROM sync_outbox o \
    CROSS JOIN snap s \
    WHERE $2 >= s.retention_floor \
      AND o.slice = $1 \
      AND o.xid > $2 \
      AND o.xid < s.xmin \
    ORDER BY o.xid ASC \
    LIMIT $3 \
) \
SELECT \
    s.retention_floor, \
    s.xmin, \
    m.xid, \
    m.slice, \
    m.ops, \
    m.request_id \
FROM snap s \
LEFT JOIN matched m ON TRUE \
ORDER BY m.xid ASC NULLS LAST";

const TAIL_COMMITTED_SQL: &str = "\
WITH snap AS ( \
    SELECT \
        COALESCE((SELECT retention_floor FROM sync_outbox_meta WHERE id = 1), 0) AS retention_floor, \
        pg_snapshot_xmin(pg_current_snapshot())::text::bigint AS xmin \
), \
page_xids AS ( \
    SELECT DISTINCT o.xid \
    FROM sync_outbox o \
    CROSS JOIN snap s \
    WHERE $1 >= s.retention_floor \
      AND o.xid > $1 \
      AND o.xid < s.xmin \
    ORDER BY o.xid ASC \
    LIMIT $2 \
), \
matched AS ( \
    SELECT o.xid, o.slice, o.ops, o.request_id \
    FROM sync_outbox o \
    INNER JOIN page_xids p ON o.xid = p.xid \
) \
SELECT \
    s.retention_floor, \
    s.xmin, \
    m.xid, \
    m.slice, \
    m.ops, \
    m.request_id \
FROM snap s \
LEFT JOIN matched m ON TRUE \
ORDER BY m.xid ASC NULLS LAST, m.slice ASC NULLS LAST";

/// Production Postgres `AsyncChangeSource` backed by `sync_outbox` and `pg_snapshot_xmin`.
///
/// Every outbox read (`read_changes` and `tail_committed`) executes as a single prepared SQL
/// statement so the retention-floor check, `xmin` horizon, and `sync_outbox` scan observe one
/// consistent MVCC snapshot in a single round-trip with zero prune races.
#[derive(Clone)]
pub struct PostgresChangeSource {
    pool: deadpool_postgres::Pool,
    schema: Arc<SnapshotSchema>,
}

impl PostgresChangeSource {
    /// Creates a new `PostgresChangeSource` over a `deadpool_postgres::Pool` and declarative
    /// [`SnapshotSchema`].
    pub fn new(pool: deadpool_postgres::Pool, schema: SnapshotSchema) -> Self {
        Self {
            pool,
            schema: Arc::new(schema),
        }
    }

    /// Creates a new `PostgresChangeSource` sharing an `Arc<SnapshotSchema>`.
    pub fn with_shared_schema(pool: deadpool_postgres::Pool, schema: Arc<SnapshotSchema>) -> Self {
        Self { pool, schema }
    }

    /// Returns the underlying connection pool.
    pub fn pool(&self) -> &deadpool_postgres::Pool {
        &self.pool
    }

    /// Returns the declarative snapshot schema.
    pub fn schema(&self) -> &SnapshotSchema {
        &self.schema
    }

    /// Returns the current `pg_snapshot_xmin(pg_current_snapshot())`.
    pub async fn current_xmin(&self) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let row = client
            .query_one(
                "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint",
                &[],
            )
            .await
            .map_err(PgSyncError::from)?;
        Ok(i64_to_u64(row.get(0), "xmin")?)
    }

    /// Returns the current `retention_floor` stored in `sync_outbox_meta`.
    pub async fn retention_floor(&self) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let row = client
            .query_one(
                "SELECT COALESCE((SELECT retention_floor FROM sync_outbox_meta WHERE id = 1), 0)",
                &[],
            )
            .await
            .map_err(PgSyncError::from)?;
        Ok(i64_to_u64(row.get(0), "retention_floor")?)
    }

    /// Atomically prunes `sync_outbox` entries up to `effective_floor = min(target_xid, xmin - 1)`
    /// and advances `sync_outbox_meta.retention_floor`.
    ///
    /// Clamping to `xmin - 1` guarantees that no in-flight or held-back transaction is ever pruned
    /// before it becomes visible to tailers.
    pub async fn prune_up_to(&self, target_xid: u64) -> Result<u64, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let tx = client
            .transaction()
            .await
            .map_err(PgSyncError::from)?;

        // Serialize concurrent pruners on the singleton metadata row and read current xmin.
        let meta_row = tx
            .query_one(
                "SELECT retention_floor, pg_snapshot_xmin(pg_current_snapshot())::text::bigint \
                 FROM sync_outbox_meta \
                 WHERE id = 1 \
                 FOR UPDATE",
                &[],
            )
            .await
            .map_err(PgSyncError::from)?;

        let _current_floor = i64_to_u64(meta_row.get(0), "retention_floor")?;
        let xmin = i64_to_u64(meta_row.get(1), "xmin")?;
        let effective_floor = target_xid.min(xmin.saturating_sub(1));
        let floor_i64 = u64_to_i64(effective_floor, "effective_floor")?;

        tx.execute("DELETE FROM sync_outbox WHERE xid <= $1", &[&floor_i64])
            .await
            .map_err(PgSyncError::from)?;

        tx.execute(
            "UPDATE sync_outbox_meta \
             SET retention_floor = GREATEST(retention_floor, $1) \
             WHERE id = 1",
            &[&floor_i64],
        )
        .await
        .map_err(PgSyncError::from)?;

        tx.commit().await.map_err(PgSyncError::from)?;
        Ok(effective_floor)
    }

    /// Prunes `sync_outbox` entries whose `created_at` is older than `max_age_secs` seconds.
    ///
    /// Finds the highest `xid` matching the age threshold and delegates to [`Self::prune_up_to`]
    /// so `retention_floor` is updated atomically and clamped to `xmin - 1`. Returns `Ok(None)`
    /// when no outbox rows qualify for pruning.
    pub async fn prune_older_than(&self, max_age_secs: i64) -> Result<Option<u64>, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let secs = max_age_secs as f64;
        let row = client
            .query_one(
                "SELECT MAX(xid) \
                 FROM sync_outbox \
                 WHERE created_at < now() - make_interval(secs => $1::double precision)",
                &[&secs],
            )
            .await
            .map_err(PgSyncError::from)?;
        let maybe_max_xid: Option<i64> = row.get(0);
        match maybe_max_xid {
            Some(max_xid) => {
                let target_xid = i64_to_u64(max_xid, "target_xid")?;
                let effective_floor = self.prune_up_to(target_xid).await?;
                Ok(Some(effective_floor))
            }
            None => Ok(None),
        }
    }

    /// Deletes rows from `sync_settled_requests` older than `max_age_secs` seconds whose `xid`
    /// is strictly behind the current `xmin` horizon, returning the number of rows deleted.
    pub async fn prune_settled_requests_older_than(
        &self,
        max_age_secs: i64,
    ) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let secs = max_age_secs as f64;
        let deleted = client
            .execute(
                "DELETE FROM sync_settled_requests \
                 WHERE created_at < now() - make_interval(secs => $1::double precision) \
                   AND xid < pg_snapshot_xmin(pg_current_snapshot())::text::bigint",
                &[&secs],
            )
            .await
            .map_err(PgSyncError::from)?;
        Ok(deleted)
    }

    /// Executes a lightweight `SELECT 1` liveness/readiness check against the Postgres pool.
    pub async fn ping(&self) -> Result<(), SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        client
            .query_one("SELECT 1", &[])
            .await
            .map_err(PgSyncError::from)?;
        Ok(())
    }

    async fn read_changes_impl(
        &self,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError> {
        let after_i64 = u64_to_i64(after_cursor, "after_cursor")?;
        let limit_i64 = u64_to_i64(limit as u64, "limit")?;

        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let stmt = client
            .prepare_cached(READ_CHANGES_SQL)
            .await
            .map_err(PgSyncError::from)?;
        let rows = client
            .query(&stmt, &[&slice.0, &after_i64, &limit_i64])
            .await
            .map_err(PgSyncError::from)?;

        let Some(first) = rows.first() else {
            return Err(SourceError::Storage(
                "postgres read_changes query returned no snapshot row".into(),
            ));
        };
        let retention_floor = i64_to_u64(first.get(0), "retention_floor")?;
        if after_cursor < retention_floor {
            return Err(SourceError::CursorExpired {
                slice: slice.clone(),
                cursor: after_cursor,
                min_retained: retention_floor,
            });
        }
        if limit == 0 {
            return Ok(Vec::new());
        }

        decode_cte_outbox_rows(rows)
    }

    async fn read_snapshot_impl(&self, slice: &SliceId) -> Result<SliceSnapshot, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        read_snapshot_client(&mut client, &self.schema, slice)
            .await
            .map_err(SourceError::from)
    }

    async fn read_snapshot_raw_impl(
        &self,
        slice: &SliceId,
    ) -> Result<RawSliceSnapshot, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        read_snapshot_raw_client(&mut client, &self.schema, slice)
            .await
            .map_err(SourceError::from)
    }

    async fn tail_committed_impl(
        &self,
        after_watermark: Cursor,
        limit: usize,
    ) -> Result<(Cursor, Vec<CommittedTx>), SourceError> {
        let after_i64 = u64_to_i64(after_watermark, "after_watermark")?;
        let limit_i64 = u64_to_i64(limit as u64, "limit")?;

        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let stmt = client
            .prepare_cached(TAIL_COMMITTED_SQL)
            .await
            .map_err(PgSyncError::from)?;
        let rows = client
            .query(&stmt, &[&after_i64, &limit_i64])
            .await
            .map_err(PgSyncError::from)?;

        let Some(first) = rows.first() else {
            return Err(SourceError::Storage(
                "postgres tail_committed query returned no snapshot row".into(),
            ));
        };
        let retention_floor = i64_to_u64(first.get(0), "retention_floor")?;
        let xmin = i64_to_u64(first.get(1), "xmin")?;
        if after_watermark < retention_floor {
            return Err(SourceError::CursorExpired {
                slice: SliceId::new("*"),
                cursor: after_watermark,
                min_retained: retention_floor,
            });
        }
        if limit == 0 {
            return Ok((after_watermark, Vec::new()));
        }

        let txs = decode_cte_outbox_rows(rows)?;
        let next_watermark = match txs.last() {
            Some(last) => last.cursor,
            None => after_watermark.max(xmin.saturating_sub(1)),
        };

        Ok((next_watermark, txs))
    }
}

impl AsyncChangeSource for PostgresChangeSource {
    fn read_changes<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        Box::pin(self.read_changes_impl(slice, after_cursor, limit))
    }

    fn read_snapshot<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
        Box::pin(self.read_snapshot_impl(slice))
    }

    fn read_snapshot_raw<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<RawSliceSnapshot, SourceError>> {
        Box::pin(self.read_snapshot_raw_impl(slice))
    }

    fn tail_committed<'a>(
        &'a self,
        after_watermark: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
        Box::pin(self.tail_committed_impl(after_watermark, limit))
    }
}

fn decode_cte_outbox_rows(rows: Vec<tokio_postgres::Row>) -> Result<Vec<CommittedTx>, SourceError> {
    if rows
        .first()
        .and_then(|row| row.get::<_, Option<i64>>(2))
        .is_none()
    {
        return Ok(Vec::new());
    }

    let mut txs = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(xid_i64): Option<i64> = row.get(2) else {
            continue;
        };
        let xid = i64_to_u64(xid_i64, "xid")?;
        let slice_str: String = row.get(3);
        let ops_val: serde_json::Value = row.get(4);
        let request_id: Option<String> = row.get(5);
        let ops: Vec<RowOp> = serde_json::from_value(ops_val).map_err(PgSyncError::from)?;
        txs.push(CommittedTx {
            slice: SliceId::new(slice_str),
            cursor: xid,
            tx_id: xid,
            request_id: request_id.map(RequestId::new),
            ops,
        });
    }
    Ok(txs)
}

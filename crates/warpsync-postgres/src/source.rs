use crate::error::{i64_to_u64, u64_to_i64, PgSyncError};
use crate::schema::{ADVISORY_LOCK_PRUNE, CONTROL_CHANNEL};
use crate::snapshot::{
    read_snapshot_client_with_cache, read_snapshot_part, ParamCastCache, PartOptions,
    SnapshotSchema, DEFAULT_SNAPSHOT_PART_BYTES,
};
use crate::triggers::WAKEUP_CHANNEL;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, RwLock};
use tokio_postgres::types::Json;
use warpsync_protocol::{
    AsyncChangeSource, BoxFuture, CommittedTx, Cursor, RawSnapshotPart, RequestId, RowOp, SliceId,
    SliceSnapshot, SourceError,
};

const READ_CHANGES_SQL: &str = "\
SELECT retention_floor, last_published_seq, published_seq, xid, slice, ops, request_id \
FROM warpsync_read_changes($1, $2, $3)";

const READ_CHANGES_READONLY_SQL: &str = "\
SELECT retention_floor, last_published_seq, published_seq, xid, slice, ops, request_id \
FROM warpsync_read_changes_readonly($1, $2, $3)";

const UNCHANGED_SLICES_SQL: &str = "\
SELECT p.slice \
FROM sync_outbox_meta m, unnest($1::text[], $2::bigint[]) AS p(slice, after_cursor) \
WHERE m.id = 1 \
  AND p.after_cursor >= m.retention_floor \
  AND NOT EXISTS ( \
      SELECT 1 FROM sync_outbox o \
      WHERE o.slice = p.slice AND o.published_seq > p.after_cursor \
  )";

const TAIL_COMMITTED_SQL: &str = "\
SELECT retention_floor, last_published_seq, published_seq, xid, slice, ops, request_id \
FROM warpsync_tail_committed($1, $2)";

const TAIL_COMMITTED_LEADER_SQL: &str = "\
SELECT retention_floor, last_published_seq, published_seq, xid, slice, ops, request_id \
FROM warpsync_tail_committed_leader($1, $2)";

const TAIL_COMMITTED_READONLY_SQL: &str = "\
SELECT retention_floor, last_published_seq, published_seq, xid, slice, ops, request_id \
FROM warpsync_tail_committed_readonly($1, $2)";

/// Controls how [`PostgresChangeSource`] tails `sync_outbox` and runs snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TailMode {
    /// Single-node default: publishes and tails in one fused query with zero HA notify overhead.
    Standalone = 0,
    /// HA publisher leader: publishes and tails in one fused query, then emits a single
    /// `pg_notify('warpsync_published', '')` per published batch to wake follower nodes.
    Leader = 1,
    /// HA follower: pure read-only outbox tailing and snapshots with zero `FOR UPDATE` locks.
    Follower = 2,
}

impl TailMode {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => TailMode::Leader,
            2 => TailMode::Follower,
            _ => TailMode::Standalone,
        }
    }
}

/// Durable cluster-wide revocation event recorded in `sync_revocations`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevocationEvent {
    pub seq: u64,
    pub slice: Option<SliceId>,
    pub client_id: Option<String>,
    pub subject: Option<String>,
    pub origin_node: Option<String>,
}

/// Production Postgres `AsyncChangeSource` backed by `sync_outbox` and `pg_snapshot_xmin`.
///
/// Every outbox read (`read_changes` and `tail_committed`) executes as a single prepared SQL
/// statement so the retention-floor check, `xmin` horizon, and `sync_outbox` scan observe one
/// consistent MVCC snapshot in a single round-trip with zero prune races.
#[derive(Clone)]
pub struct PostgresChangeSource {
    pool: deadpool_postgres::Pool,
    schema: Arc<SnapshotSchema>,
    param_cast_cache: Arc<ParamCastCache>,
    tail_mode: Arc<AtomicU8>,
    snapshot_part_bytes: usize,
}

impl PostgresChangeSource {
    /// Creates a new `PostgresChangeSource` over a `deadpool_postgres::Pool` and declarative
    /// [`SnapshotSchema`].
    pub fn new(pool: deadpool_postgres::Pool, schema: SnapshotSchema) -> Self {
        Self::with_shared_schema(pool, Arc::new(schema))
    }

    /// Creates a new `PostgresChangeSource` sharing an `Arc<SnapshotSchema>`.
    pub fn with_shared_schema(pool: deadpool_postgres::Pool, schema: Arc<SnapshotSchema>) -> Self {
        Self {
            pool,
            schema,
            param_cast_cache: Arc::new(RwLock::new(HashMap::new())),
            tail_mode: Arc::new(AtomicU8::new(TailMode::Standalone as u8)),
            snapshot_part_bytes: DEFAULT_SNAPSHOT_PART_BYTES,
        }
    }

    /// Sets the size at which a snapshot part ends.
    pub fn with_snapshot_part_bytes(mut self, bytes: usize) -> Self {
        self.snapshot_part_bytes = bytes.max(1);
        self
    }

    /// Returns the active [`TailMode`] (`Standalone`, `Leader`, or `Follower`).
    pub fn tail_mode(&self) -> TailMode {
        TailMode::from_u8(self.tail_mode.load(Ordering::Acquire))
    }

    /// Atomically updates the [`TailMode`] used for subsequent outbox tailing and snapshots.
    pub fn set_tail_mode(&self, mode: TailMode) {
        self.tail_mode.store(mode as u8, Ordering::Release);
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

    /// Returns `GREATEST(last_published_seq, retention_floor)` from `sync_outbox_meta` without
    /// publishing unpublished rows. Used to initialize a newly booted node's watermark so it
    /// skips replaying hours of historical outbox entries.
    pub async fn latest_published_seq(&self) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let row = client
            .query_one(
                "SELECT GREATEST(\
                     COALESCE((SELECT last_published_seq FROM sync_outbox_meta WHERE id = 1), 0), \
                     COALESCE((SELECT retention_floor FROM sync_outbox_meta WHERE id = 1), 0)\
                 )",
                &[],
            )
            .await
            .map_err(PgSyncError::from)?;
        Ok(i64_to_u64(row.get(0), "latest_published_seq")?)
    }

    /// Records a cluster-wide revocation targeting any combination of `slice`, `client_id`, and
    /// `subject` in `sync_revocations` and signals `NOTIFY warpsync_control` in a single
    /// round-trip, returning the monotonic revocation `seq`.
    pub async fn record_revocation_event(
        &self,
        slice: Option<&SliceId>,
        client_id: Option<&str>,
        subject: Option<&str>,
        origin_node: Option<&str>,
    ) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let slice_str = slice.map(|s| s.0.as_str());
        let row = client
            .query_one(
                "WITH ins AS (\
                     INSERT INTO sync_revocations (slice, client_id, subject, origin_node) \
                     VALUES ($1, $2, $3, $4) \
                     RETURNING seq\
                 ) \
                 SELECT ins.seq, pg_notify($5, ins.seq::text) FROM ins",
                &[&slice_str, &client_id, &subject, &origin_node, &CONTROL_CHANNEL],
            )
            .await
            .map_err(PgSyncError::from)?;
        Ok(i64_to_u64(row.get(0), "revocation_seq")?)
    }

    /// Records a cluster-wide slice revocation in `sync_revocations` and signals
    /// `NOTIFY warpsync_control` in a single round-trip, returning the monotonic revocation `seq`.
    pub async fn record_revocation(
        &self,
        slice: &SliceId,
        client_id: Option<&str>,
        origin_node: Option<&str>,
    ) -> Result<u64, SourceError> {
        self.record_revocation_event(Some(slice), client_id, None, origin_node)
            .await
    }

    /// Returns the highest recorded `seq` in `sync_revocations` (or `0` when empty).
    pub async fn latest_revocation_seq(&self) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let row = client
            .query_one("SELECT COALESCE(MAX(seq), 0) FROM sync_revocations", &[])
            .await
            .map_err(PgSyncError::from)?;
        Ok(i64_to_u64(row.get(0), "latest_revocation_seq")?)
    }

    /// Reads cluster-wide revocations with `seq > after_seq`, ordered ascending.
    pub async fn read_revocations_after(
        &self,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<RevocationEvent>, SourceError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let after_i64 = u64_to_i64(after_seq, "after_revocation_seq")?;
        let limit_i64 = u64_to_i64(limit as u64, "revocation_limit")?;
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let rows = client
            .query(
                "SELECT seq, slice, client_id, subject, origin_node \
                 FROM sync_revocations \
                 WHERE seq > $1 \
                 ORDER BY seq ASC \
                 LIMIT $2",
                &[&after_i64, &limit_i64],
            )
            .await
            .map_err(PgSyncError::from)?;
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            events.push(RevocationEvent {
                seq: i64_to_u64(row.get(0), "revocation_seq")?,
                slice: row.get::<_, Option<String>>(1).map(SliceId::new),
                client_id: row.get::<_, Option<String>>(2),
                subject: row.get::<_, Option<String>>(3),
                origin_node: row.get::<_, Option<String>>(4),
            });
        }
        Ok(events)
    }

    /// Prunes historical rows from `sync_revocations` older than `max_age_secs` seconds.
    pub async fn prune_revocations_older_than(&self, max_age_secs: i64) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        prune_revocations_on(&**client, max_age_secs).await
    }

    /// Emits `pg_notify('warpsync_wakeup', '')` to nudge the active publisher leader (e.g. when
    /// `POST /internal/wakeup` lands on an HA follower node).
    pub async fn notify_wakeup_channel(&self) -> Result<(), SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        client
            .execute("SELECT pg_notify($1, '')", &[&WAKEUP_CHANNEL])
            .await
            .map_err(PgSyncError::from)?;
        Ok(())
    }

    /// Attempts to run one retention-pruning pass while holding `ADVISORY_LOCK_PRUNE` scoped to a
    /// single transaction (`pg_try_advisory_xact_lock`).
    ///
    /// Returns `Ok(None)` immediately without blocking if another HA node is already pruning.
    /// Using a transaction-scoped advisory lock guarantees the lock is released automatically on
    /// commit, rollback, error, or dropped future, and works cleanly behind transaction poolers.
    pub async fn try_prune_cycle_locked(
        &self,
        outbox_retention_secs: Option<i64>,
        settled_request_retention_secs: Option<i64>,
    ) -> Result<Option<(Option<u64>, u64, u64)>, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let tx = client
            .transaction()
            .await
            .map_err(PgSyncError::from)?;
        let acquired: bool = tx
            .query_one("SELECT pg_try_advisory_xact_lock($1)", &[&ADVISORY_LOCK_PRUNE])
            .await
            .map_err(PgSyncError::from)?
            .get(0);
        if !acquired {
            return Ok(None);
        }

        let floor = match outbox_retention_secs {
            Some(secs) => prune_older_than_on_tx(&tx, secs).await?,
            None => None,
        };
        let settled = match settled_request_retention_secs {
            Some(secs) => prune_settled_requests_on(&*tx, secs).await?,
            None => 0,
        };
        let rev_secs = outbox_retention_secs
            .or(settled_request_retention_secs)
            .map(|s| s.max(3600));
        let revocations = match rev_secs {
            Some(secs) => prune_revocations_on(&*tx, secs).await?,
            None => 0,
        };

        tx.commit().await.map_err(PgSyncError::from)?;
        Ok(Some((floor, settled, revocations)))
    }

    /// Atomically prunes `sync_outbox` entries up to `effective_floor = min(target_cursor, last_published_seq)`
    /// and advances `sync_outbox_meta.retention_floor`.
    ///
    /// Publishing committable rows first and clamping to `last_published_seq` guarantees that no
    /// in-flight or held-back transaction is ever pruned before it becomes visible to tailers.
    pub async fn prune_up_to(&self, target_cursor: u64) -> Result<u64, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let tx = client
            .transaction()
            .await
            .map_err(PgSyncError::from)?;
        let effective_floor = prune_up_to_on_tx(&tx, target_cursor, true).await?;
        tx.commit().await.map_err(PgSyncError::from)?;
        Ok(effective_floor)
    }

    /// Prunes `sync_outbox` entries whose `created_at` is older than `max_age_secs` seconds.
    ///
    /// Finds the highest `published_seq` matching the age threshold and delegates to
    /// [`Self::prune_up_to`] so `retention_floor` is updated atomically and never overtakes
    /// unpublished or in-flight transactions. Returns `Ok(None)` when no outbox rows qualify.
    pub async fn prune_older_than(&self, max_age_secs: i64) -> Result<Option<u64>, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let tx = client
            .transaction()
            .await
            .map_err(PgSyncError::from)?;
        let effective_floor = prune_older_than_on_tx(&tx, max_age_secs).await?;
        tx.commit().await.map_err(PgSyncError::from)?;
        Ok(effective_floor)
    }

    /// Deletes rows from `sync_settled_requests` older than `max_age_secs` seconds whose `xid`
    /// is strictly behind the current `xmin` horizon, returning the number of rows deleted.
    pub async fn prune_settled_requests_older_than(
        &self,
        max_age_secs: i64,
    ) -> Result<u64, SourceError> {
        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        prune_settled_requests_on(&**client, max_age_secs).await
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

    async fn read_changes_with_sql(
        &self,
        sql: &'static str,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError> {
        let after_i64 = u64_to_i64(after_cursor, "after_cursor")?;
        let limit_i64 = u64_to_i64(limit as u64, "limit")?;

        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let stmt = client
            .prepare_cached(sql)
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

    async fn read_changes_impl(
        &self,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError> {
        let sql = match self.tail_mode() {
            TailMode::Follower => READ_CHANGES_READONLY_SQL,
            TailMode::Standalone | TailMode::Leader => READ_CHANGES_SQL,
        };
        self.read_changes_with_sql(sql, slice, after_cursor, limit)
            .await
    }

    async fn read_changes_published_impl(
        &self,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError> {
        self.read_changes_with_sql(READ_CHANGES_READONLY_SQL, slice, after_cursor, limit)
            .await
    }

    async fn unchanged_slices_impl(
        &self,
        positions: &[(SliceId, Cursor)],
    ) -> Result<BTreeSet<SliceId>, SourceError> {
        let slices: Vec<&str> = positions.iter().map(|(slice, _)| slice.0.as_str()).collect();
        let cursors: Vec<i64> = positions
            .iter()
            .map(|(_, cursor)| u64_to_i64(*cursor, "after_cursor"))
            .collect::<Result<_, _>>()?;

        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let stmt = client
            .prepare_cached(UNCHANGED_SLICES_SQL)
            .await
            .map_err(PgSyncError::from)?;
        let rows = client
            .query(&stmt, &[&slices, &cursors])
            .await
            .map_err(PgSyncError::from)?;
        Ok(rows.iter().map(|row| SliceId::new(row.get::<_, String>(0))).collect())
    }

    async fn read_snapshot_impl(&self, slice: &SliceId) -> Result<SliceSnapshot, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let publish_outbox = self.tail_mode() != TailMode::Follower;
        read_snapshot_client_with_cache(
            &mut client,
            &self.schema,
            slice,
            Some(&self.param_cast_cache),
            publish_outbox,
        )
        .await
        .map_err(SourceError::from)
    }

    async fn read_snapshot_part_impl(
        &self,
        slice: &SliceId,
        position: Option<&str>,
    ) -> Result<RawSnapshotPart, SourceError> {
        let mut client = self.pool.get().await.map_err(PgSyncError::from)?;
        let options = PartOptions {
            part_bytes: self.snapshot_part_bytes,
            cast_cache: &self.param_cast_cache,
            publish_outbox: self.tail_mode() != TailMode::Follower,
        };
        read_snapshot_part(&mut client, &self.schema, slice, position, options)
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
        let sql = match self.tail_mode() {
            TailMode::Standalone => TAIL_COMMITTED_SQL,
            TailMode::Leader => TAIL_COMMITTED_LEADER_SQL,
            TailMode::Follower => TAIL_COMMITTED_READONLY_SQL,
        };

        let client = self.pool.get().await.map_err(PgSyncError::from)?;
        let stmt = client
            .prepare_cached(sql)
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
        let last_published_seq = i64_to_u64(first.get(1), "last_published_seq")?;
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
            None => after_watermark.max(last_published_seq),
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

    fn read_changes_published<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        Box::pin(self.read_changes_published_impl(slice, after_cursor, limit))
    }

    fn unchanged_slices<'a>(
        &'a self,
        positions: &'a [(SliceId, Cursor)],
    ) -> BoxFuture<'a, Result<BTreeSet<SliceId>, SourceError>> {
        Box::pin(self.unchanged_slices_impl(positions))
    }

    fn read_snapshot<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
        Box::pin(self.read_snapshot_impl(slice))
    }

    fn read_snapshot_part<'a>(
        &'a self,
        slice: &'a SliceId,
        position: Option<&'a str>,
    ) -> BoxFuture<'a, Result<RawSnapshotPart, SourceError>> {
        Box::pin(self.read_snapshot_part_impl(slice, position))
    }

    fn tail_committed<'a>(
        &'a self,
        after_watermark: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
        Box::pin(self.tail_committed_impl(after_watermark, limit))
    }
}

async fn prune_up_to_on_tx(
    tx: &tokio_postgres::Transaction<'_>,
    target_cursor: u64,
    publish_outbox: bool,
) -> Result<u64, SourceError> {
    if publish_outbox {
        // Publish any committable rows behind current xmin before inspecting last_published_seq.
        tx.query_one("SELECT warpsync_publish_outbox()", &[])
            .await
            .map_err(PgSyncError::from)?;
    }

    // Serialize concurrent pruners on the singleton metadata row.
    let meta_row = tx
        .query_one(
            "SELECT retention_floor, last_published_seq \
             FROM sync_outbox_meta \
             WHERE id = 1 \
             FOR UPDATE",
            &[],
        )
        .await
        .map_err(PgSyncError::from)?;

    let _current_floor = i64_to_u64(meta_row.get(0), "retention_floor")?;
    let last_published = i64_to_u64(meta_row.get(1), "last_published_seq")?;
    let effective_floor = target_cursor.min(last_published);
    let floor_i64 = u64_to_i64(effective_floor, "effective_floor")?;

    tx.execute(
        "DELETE FROM sync_outbox WHERE published_seq IS NOT NULL AND published_seq <= $1",
        &[&floor_i64],
    )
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

    Ok(effective_floor)
}

async fn prune_older_than_on_tx(
    tx: &tokio_postgres::Transaction<'_>,
    max_age_secs: i64,
) -> Result<Option<u64>, SourceError> {
    tx.query_one("SELECT warpsync_publish_outbox()", &[])
        .await
        .map_err(PgSyncError::from)?;
    let secs = max_age_secs as f64;
    let row = tx
        .query_one(
            "SELECT MAX(published_seq) \
             FROM sync_outbox \
             WHERE published_seq IS NOT NULL \
               AND created_at < now() - make_interval(secs => $1::double precision)",
            &[&secs],
        )
        .await
        .map_err(PgSyncError::from)?;
    let maybe_max_seq: Option<i64> = row.get(0);
    match maybe_max_seq {
        Some(max_seq) => {
            let target_cursor = i64_to_u64(max_seq, "target_cursor")?;
            let effective_floor = prune_up_to_on_tx(tx, target_cursor, false).await?;
            Ok(Some(effective_floor))
        }
        None => Ok(None),
    }
}

async fn prune_settled_requests_on<C: tokio_postgres::GenericClient>(
    client: &C,
    max_age_secs: i64,
) -> Result<u64, SourceError> {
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

async fn prune_revocations_on<C: tokio_postgres::GenericClient>(
    client: &C,
    max_age_secs: i64,
) -> Result<u64, SourceError> {
    let secs = max_age_secs as f64;
    let deleted = client
        .execute(
            "DELETE FROM sync_revocations \
             WHERE created_at < now() - make_interval(secs => $1::double precision)",
            &[&secs],
        )
        .await
        .map_err(PgSyncError::from)?;
    Ok(deleted)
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
        let Some(pseq_i64): Option<i64> = row.get(2) else {
            continue;
        };
        let Some(xid_i64): Option<i64> = row.get(3) else {
            continue;
        };
        let cursor = i64_to_u64(pseq_i64, "published_seq")?;
        let xid = i64_to_u64(xid_i64, "xid")?;
        let slice_str: String = row.get(4);
        let Json(ops) = row
            .try_get::<_, Json<Vec<RowOp>>>(5)
            .map_err(PgSyncError::from)?;
        let request_id: Option<String> = row.get(6);
        txs.push(CommittedTx {
            slice: SliceId::new(slice_str),
            cursor,
            tx_id: xid,
            request_id: request_id.map(RequestId::new),
            ops,
        });
    }
    Ok(txs)
}

use crate::error::{i64_to_u64, PgSyncError};
use std::collections::BTreeMap;
use warpsync_protocol::{RequestId, RowOp, SliceId};

const WRITE_TX_SQL: &str = r#"
WITH ins AS (
    INSERT INTO sync_outbox (xid, slice, write_seq, ops, request_id)
    VALUES (pg_current_xact_id()::text::bigint, $1, nextval('sync_outbox_write_seq'), $2, $3)
    ON CONFLICT (xid, slice) DO UPDATE
    SET ops = sync_outbox.ops || EXCLUDED.ops,
        write_seq = nextval('sync_outbox_write_seq'),
        request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id)
    RETURNING xid
),
settled AS (
    INSERT INTO sync_settled_requests (slice, request_id, xid)
    SELECT $1, $3, xid FROM ins WHERE $3 IS NOT NULL
    ON CONFLICT (slice, request_id) DO NOTHING
)
SELECT xid FROM ins
"#;

/// Appends `ops` for `slice` into `sync_outbox` inside the caller's active Postgres transaction.
///
/// Uses `pg_current_xact_id()::text::bigint` as the monotonic cursor so commit visibility is
/// directly governed by `pg_snapshot_xmin(pg_current_snapshot())`. When `request_id` is present,
/// also records `(slice, request_id, xid)` in `sync_settled_requests` in the same writable CTE
/// round-trip so optimistic overlays reconcile cleanly across `ResyncRequired` snapshots even after
/// `sync_outbox` is pruned.
pub async fn write_tx(
    tx: &tokio_postgres::Transaction<'_>,
    slice: &SliceId,
    request_id: Option<&RequestId>,
    ops: &[RowOp],
) -> Result<u64, PgSyncError> {
    let ops_json = serde_json::to_value(ops)?;
    let req_id = request_id.map(|r| r.0.as_str());
    let row = tx
        .query_one(WRITE_TX_SQL, &[&slice.0, &ops_json, &req_id])
        .await?;
    let xid: i64 = row.get(0);
    i64_to_u64(xid, "xid")
}

/// Per-transaction buffer accumulating `RowOp`s grouped by `SliceId` during an application command.
///
/// Call [`TxOutboxBuffer::flush`] before committing the Postgres transaction to persist all
/// buffered slice operations atomically under the same Postgres `xid`.
#[derive(Debug, Default, Clone)]
pub struct TxOutboxBuffer {
    request_id: Option<RequestId>,
    entries: BTreeMap<SliceId, Vec<RowOp>>,
}

impl TxOutboxBuffer {
    /// Creates an empty buffer with no client `request_id`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty buffer tagged with `request_id` for optimistic reconciliation.
    pub fn with_request_id(request_id: RequestId) -> Self {
        Self {
            request_id: Some(request_id),
            entries: BTreeMap::new(),
        }
    }

    /// Sets or replaces the `request_id` attached to flushed outbox rows.
    pub fn set_request_id(&mut self, request_id: RequestId) {
        self.request_id = Some(request_id);
    }

    /// Appends a single `RowOp` to `slice`.
    pub fn push(&mut self, slice: SliceId, op: RowOp) {
        self.entries.entry(slice).or_default().push(op);
    }

    /// Appends multiple `RowOp`s to `slice`.
    pub fn extend(&mut self, slice: SliceId, ops: impl IntoIterator<Item = RowOp>) {
        let entry = self.entries.entry(slice).or_default();
        entry.extend(ops);
        if entry.is_empty() {
            // Avoid keeping an empty slice bucket if the iterator was empty.
            self.entries.retain(|_, v| !v.is_empty());
        }
    }

    /// Returns true if no operations are buffered.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of distinct slices buffered.
    pub fn slice_count(&self) -> usize {
        self.entries.len()
    }

    /// Total number of `RowOp`s buffered across all slices.
    pub fn op_count(&self) -> usize {
        self.entries.values().map(Vec::len).sum()
    }

    /// Flushes all buffered slice operations into `tx` and clears the buffer on success.
    ///
    /// Returns `Ok(None)` when the buffer is empty, or `Ok(Some(xid))` with the transaction's
    /// Postgres `xid` when at least one slice was written.
    pub async fn flush(
        &mut self,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> Result<Option<u64>, PgSyncError> {
        if self.entries.is_empty() {
            return Ok(None);
        }
        let mut xid = None;
        for (slice, ops) in &self.entries {
            if ops.is_empty() {
                continue;
            }
            xid = Some(write_tx(tx, slice, self.request_id.as_ref(), ops).await?);
        }
        self.entries.clear();
        Ok(xid)
    }
}

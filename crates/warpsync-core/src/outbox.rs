use crate::apply::apply_ops;
use std::collections::{BTreeMap, BTreeSet};
use warpsync_protocol::{
    ChangeSource, CommittedTx, Cursor, RequestId, RowKey, RowMap, RowOp, SliceId, SliceSnapshot,
    SourceError, TxId,
};

#[derive(Debug, Clone)]
struct OutboxRow {
    seq: Cursor,
    xid: TxId,
    slice: SliceId,
    request_id: Option<RequestId>,
    ops: Vec<RowOp>,
}

/// Handle representing an open transaction that has been assigned `(seq, xid)`
/// and may commit or abort out of order relative to other concurrent transactions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxHandle {
    pub seq: Cursor,
    pub xid: TxId,
    pub slice: SliceId,
    pub request_id: Option<RequestId>,
}

/// Reference in-memory implementation of the Postgres `sync_outbox` + `pg_snapshot_xmin`
/// semantics. Models concurrent overlapping transactions that can commit out of `seq` order,
/// retention pruning (`CursorExpired`), and consistent snapshots.
#[derive(Debug, Default)]
pub struct InMemoryOutbox {
    next_seq: Cursor,
    next_xid: TxId,
    /// Currently open (uncommitted) transaction IDs.
    in_flight: BTreeSet<TxId>,
    /// Committed rows with `xid >= xmin` waiting for older in-flight transactions to finish.
    held_back: BTreeMap<Cursor, OutboxRow>,
    /// Committed outbox rows strictly below `xmin`, ordered monotonically by `seq`.
    outbox: BTreeMap<Cursor, OutboxRow>,
    /// Lowest retained sequence number (anything strictly below is pruned).
    retention_floor: Cursor,
    /// Authoritative database state at the `xmin` frontier (matches every row released to `outbox`).
    authoritative: BTreeMap<SliceId, BTreeMap<RowKey, RowMap>>,
    /// Highest released `seq` per slice (preserved even after pruning).
    slice_head: BTreeMap<SliceId, Cursor>,
    /// Request IDs committed at or below `xmin` per slice (for snapshot optimistic reconciliation).
    settled_requests: BTreeMap<SliceId, BTreeSet<RequestId>>,
}

impl InMemoryOutbox {
    pub fn new() -> Self {
        Self {
            next_seq: 1,
            next_xid: 1,
            in_flight: BTreeSet::new(),
            held_back: BTreeMap::new(),
            outbox: BTreeMap::new(),
            retention_floor: 0,
            authoritative: BTreeMap::new(),
            slice_head: BTreeMap::new(),
            settled_requests: BTreeMap::new(),
        }
    }

    /// Postgres `pg_snapshot_xmin(pg_current_snapshot())`: the oldest transaction ID still
    /// in flight, or `next_xid` if no transactions are currently open.
    pub fn xmin(&self) -> TxId {
        self.in_flight.first().copied().unwrap_or(self.next_xid)
    }

    /// Number of transactions currently open (uncommitted).
    pub fn in_flight_count(&self) -> usize {
        self.in_flight.len()
    }

    /// Begins a concurrent transaction, reserving its `(seq, xid)` before commit.
    pub fn begin_tx(&mut self, slice: SliceId, request_id: Option<RequestId>) -> TxHandle {
        let seq = self.next_seq;
        self.next_seq += 1;
        let xid = self.next_xid;
        self.next_xid += 1;
        self.in_flight.insert(xid);
        TxHandle {
            seq,
            xid,
            slice,
            request_id,
        }
    }

    /// Commits a previously opened transaction. If an older transaction is still open,
    /// this row stays held behind the `xmin` barrier until all older xids commit or abort.
    pub fn commit_tx(&mut self, handle: TxHandle, ops: Vec<RowOp>) {
        assert!(
            self.in_flight.remove(&handle.xid),
            "transaction {} was not in flight",
            handle.xid
        );
        self.held_back.insert(
            handle.seq,
            OutboxRow {
                seq: handle.seq,
                xid: handle.xid,
                slice: handle.slice,
                request_id: handle.request_id,
                ops,
            },
        );
        self.release_below_xmin();
    }

    /// Aborts an open transaction without writing to authoritative state or the outbox,
    /// releasing any newer committed transactions that were waiting on its `xmin` barrier.
    pub fn abort_tx(&mut self, handle: TxHandle) {
        self.in_flight.remove(&handle.xid);
        self.release_below_xmin();
    }

    /// Convenience helper for a non-overlapping immediate commit.
    pub fn commit_immediate(
        &mut self,
        slice: SliceId,
        request_id: Option<RequestId>,
        ops: Vec<RowOp>,
    ) -> Cursor {
        let handle = self.begin_tx(slice, request_id);
        let seq = handle.seq;
        self.commit_tx(handle, ops);
        seq
    }

    /// Releases all committed transactions with `xid < xmin` in strict `seq` order.
    fn release_below_xmin(&mut self) {
        let xmin = self.xmin();
        let ready_seqs: Vec<Cursor> = self
            .held_back
            .iter()
            .filter(|(_, row)| row.xid < xmin)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in ready_seqs {
            if let Some(row) = self.held_back.remove(&seq) {
                let slice_rows = self.authoritative.entry(row.slice.clone()).or_default();
                apply_ops(slice_rows, &row.ops);
                self.slice_head.insert(row.slice.clone(), row.seq);
                if let Some(ref rid) = row.request_id {
                    self.settled_requests
                        .entry(row.slice.clone())
                        .or_default()
                        .insert(rid.clone());
                }
                self.outbox.insert(row.seq, row);
            }
        }
    }

    /// Prunes outbox rows strictly older than `min_retained_seq`, simulating retention cleanup.
    /// Any client cursor strictly below `min_retained_seq` will receive `CursorExpired`.
    pub fn prune_before(&mut self, min_retained_seq: Cursor) {
        if min_retained_seq <= self.retention_floor {
            return;
        }
        self.retention_floor = min_retained_seq;
        self.outbox.retain(|seq, _| *seq >= min_retained_seq);
    }

    /// Authoritative committed state for `slice` (for test assertions).
    pub fn authoritative_slice(&self, slice: &SliceId) -> BTreeMap<RowKey, RowMap> {
        self.authoritative.get(slice).cloned().unwrap_or_default()
    }

    /// Authoritative merged state across a set of granted slices (for test assertions).
    pub fn authoritative_view(&self, slices: &[SliceId]) -> BTreeMap<RowKey, RowMap> {
        let mut merged = BTreeMap::new();
        for slice in slices {
            if let Some(rows) = self.authoritative.get(slice) {
                for (k, v) in rows {
                    merged.insert(k.clone(), v.clone());
                }
            }
        }
        merged
    }
}

impl ChangeSource for InMemoryOutbox {
    fn read_changes(
        &self,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError> {
        if after_cursor < self.retention_floor {
            return Err(SourceError::CursorExpired {
                slice: slice.clone(),
                cursor: after_cursor,
                min_retained: self.retention_floor,
            });
        }
        let mut out = Vec::new();
        for (_, row) in self.outbox.range((after_cursor + 1)..) {
            if &row.slice == slice {
                out.push(CommittedTx {
                    slice: row.slice.clone(),
                    cursor: row.seq,
                    tx_id: row.xid,
                    request_id: row.request_id.clone(),
                    ops: row.ops.clone(),
                });
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn read_snapshot(&self, slice: &SliceId) -> Result<SliceSnapshot, SourceError> {
        let state = self.authoritative.get(slice).cloned().unwrap_or_default();
        let cursor = self
            .slice_head
            .get(slice)
            .copied()
            .unwrap_or(0)
            .max(self.retention_floor);
        let settled_request_ids = self
            .settled_requests
            .get(slice)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();

        let mut tables: BTreeMap<String, Vec<(String, RowMap)>> = BTreeMap::new();
        for (key, row) in state {
            tables.entry(key.table).or_default().push((key.id, row));
        }
        Ok(SliceSnapshot {
            slice: slice.clone(),
            cursor,
            tables,
            settled_request_ids,
        })
    }

    fn tail_committed(
        &self,
        after_watermark: Cursor,
        limit: usize,
    ) -> Result<(Cursor, Vec<CommittedTx>), SourceError> {
        if after_watermark < self.retention_floor {
            return Err(SourceError::CursorExpired {
                slice: SliceId::new("*"),
                cursor: after_watermark,
                min_retained: self.retention_floor,
            });
        }
        let mut next_watermark = after_watermark;
        let mut txs = Vec::new();
        for (seq, row) in self.outbox.range((after_watermark + 1)..) {
            next_watermark = *seq;
            txs.push(CommittedTx {
                slice: row.slice.clone(),
                cursor: row.seq,
                tx_id: row.xid,
                request_id: row.request_id.clone(),
                ops: row.ops.clone(),
            });
            if txs.len() >= limit {
                break;
            }
        }
        Ok((next_watermark, txs))
    }
}

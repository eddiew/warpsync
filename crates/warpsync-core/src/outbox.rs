use crate::apply::apply_ops;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use warpsync_protocol::{
    ChangeSource, CommittedTx, Cursor, NextPart, RawSnapshotPart, RequestId, RowKey, RowMap, RowOp,
    SliceId, SliceSnapshot, SourceError, TxId,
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
    /// Rows in one snapshot part, or `None` to read snapshots whole.
    snapshot_part_rows: Option<usize>,
}

/// Where a snapshot part ended.
#[derive(Debug, Serialize, Deserialize)]
struct SnapshotPlace {
    cursor: Cursor,
    after: RowKey,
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
            snapshot_part_rows: None,
        }
    }

    /// Splits snapshots into parts of `rows` rows.
    pub fn with_snapshot_part_rows(mut self, rows: usize) -> Self {
        self.snapshot_part_rows = Some(rows.max(1));
        self
    }

    /// The cursor a snapshot of `slice` read now would have.
    fn snapshot_cursor(&self, slice: &SliceId) -> Cursor {
        let head = self.slice_head.get(slice).copied().unwrap_or(0);
        head.max(self.retention_floor)
    }

    /// Requests of `slice` committed at or before `cursor`, which must still be retained.
    fn settled_at(&self, slice: &SliceId, cursor: Cursor) -> Vec<RequestId> {
        let later: BTreeSet<&RequestId> = self
            .outbox
            .range((cursor + 1)..)
            .filter(|(_, row)| &row.slice == slice)
            .filter_map(|(_, row)| row.request_id.as_ref())
            .collect();
        let settled = self.settled_requests.get(slice).into_iter().flatten();
        settled.filter(|rid| !later.contains(rid)).cloned().collect()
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
        let cursor = self.snapshot_cursor(slice);
        let settled_request_ids = self.settled_at(slice, cursor);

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

    fn read_snapshot_part(
        &self,
        slice: &SliceId,
        position: Option<&str>,
    ) -> Result<RawSnapshotPart, SourceError> {
        let Some(part_rows) = self.snapshot_part_rows else {
            return RawSnapshotPart::whole(self.read_snapshot(slice)?);
        };
        let storage_error = |err: serde_json::Error| SourceError::Storage(err.to_string());
        let place = position
            .and_then(|position| serde_json::from_str::<SnapshotPlace>(position).ok())
            .filter(|place| place.cursor >= self.retention_floor);
        let resumed = place.is_some();
        let (cursor, start) = match place {
            Some(place) => (place.cursor, Bound::Excluded(place.after)),
            None => (self.snapshot_cursor(slice), Bound::Unbounded),
        };

        let mut rows = self
            .authoritative
            .get(slice)
            .into_iter()
            .flat_map(|rows| rows.range((start.clone(), Bound::Unbounded)))
            .peekable();
        let mut tables: Vec<(String, Vec<(String, String)>)> = Vec::new();
        let mut last = None;
        for (key, row) in rows.by_ref().take(part_rows) {
            let row = (key.id.clone(), serde_json::to_string(row).map_err(storage_error)?);
            match tables.last_mut() {
                Some((table, table_rows)) if *table == key.table => table_rows.push(row),
                _ => tables.push((key.table.clone(), vec![row])),
            }
            last = Some(key);
        }
        let next = match last.filter(|_| rows.peek().is_some()) {
            Some(after) => NextPart::At(
                serde_json::to_string(&SnapshotPlace {
                    cursor,
                    after: after.clone(),
                })
                .map_err(storage_error)?,
            ),
            None => NextPart::Done {
                settled_request_ids: self.settled_at(slice, cursor),
            },
        };
        Ok(RawSnapshotPart {
            cursor,
            resumed,
            tables,
            next,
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

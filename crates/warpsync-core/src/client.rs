use crate::apply::apply_ops;
use std::collections::{BTreeMap, BTreeSet};
use warpsync_protocol::{
    CommittedTx, Cursor, RequestId, RowKey, RowMap, RowOp, ServerFrame, SliceId, SliceSubscription,
    SnapshotPosition,
};

/// A locally queued optimistic mutation waiting for server confirmation or rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMutation {
    pub request_id: RequestId,
    pub slice: SliceId,
    pub ops: Vec<RowOp>,
}

#[derive(Debug, Default)]
struct StagingSnapshot {
    cursor: Cursor,
    rows: BTreeMap<RowKey, RowMap>,
}

/// The parts of an interrupted snapshot, which the next subscribe continues.
#[derive(Debug)]
struct SavedSnapshot {
    cursor: Cursor,
    position: SnapshotPosition,
    rows: BTreeMap<RowKey, RowMap>,
}

/// Client-side WarpSync state machine:
/// - Tracks per-slice base replicas and monotonic cursors.
/// - Stages multi-frame snapshots and swaps them atomically on `SnapshotEnd`.
/// - Maintains a tightly coupled, Zero-style optimistic overlay (`pending`) that clears
///   atomically when the matching `request_id` arrives in a server `Tx` frame.
#[derive(Debug, Default)]
pub struct ClientEngine {
    /// Active slices granted to this client.
    active_slices: BTreeSet<SliceId>,
    /// Authoritative base replica per slice.
    slices: BTreeMap<SliceId, BTreeMap<RowKey, RowMap>>,
    /// Per-slice monotonic cursor (only present after initial snapshot completes).
    cursors: BTreeMap<SliceId, Cursor>,
    /// In-progress multi-chunk snapshots awaiting `SnapshotEnd`.
    staging: BTreeMap<SliceId, StagingSnapshot>,
    /// Snapshot parts received so far, kept across reconnects.
    saved: BTreeMap<SliceId, SavedSnapshot>,
    /// Slices that received `ResyncRequired` and need a fresh snapshot.
    needs_resync: BTreeSet<SliceId>,
    /// Tightly coupled optimistic overlay queue (Zero-style).
    pending: Vec<PendingMutation>,
}

impl ClientEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds subscription requests for all currently desired slices, passing known cursors
    /// so reconnects resume incrementally (or request a snapshot if cold / `needs_resync`).
    pub fn build_subscriptions(&self, desired_slices: &[SliceId]) -> Vec<SliceSubscription> {
        desired_slices
            .iter()
            .map(|slice| {
                let cursor = if self.needs_resync.contains(slice) {
                    None
                } else {
                    self.cursors.get(slice).copied()
                };
                let position = self.saved.get(slice).map(|saved| saved.position.clone());
                SliceSubscription::new(slice.clone(), cursor)
                    .with_snapshot_position(position.filter(|_| cursor.is_none()))
            })
            .collect()
    }

    /// Enqueues a Zero-style optimistic mutation; immediately visible in `view()`.
    pub fn mutate_optimistic(
        &mut self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
    ) {
        self.pending.push(PendingMutation {
            request_id,
            slice,
            ops,
        });
    }

    /// Permanently rolls back a rejected optimistic mutation (e.g. 4xx business error).
    pub fn reject_mutation(&mut self, request_id: &RequestId) {
        self.pending.retain(|m| &m.request_id != request_id);
    }

    /// Number of currently unconfirmed local optimistic mutations.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn active_slices(&self) -> Vec<SliceId> {
        self.active_slices.iter().cloned().collect()
    }

    pub fn cursor(&self, slice: &SliceId) -> Option<Cursor> {
        self.cursors.get(slice).copied()
    }

    /// Processes a single incoming `ServerFrame` from the WebSocket transport.
    pub fn apply_frame(&mut self, frame: ServerFrame) {
        match frame {
            ServerFrame::Ready { slices_granted, .. } => {
                let granted: BTreeSet<SliceId> = slices_granted.into_iter().collect();
                // Any previously active slice no longer in `granted` is revoked locally.
                let revoked: Vec<SliceId> = self
                    .active_slices
                    .difference(&granted)
                    .cloned()
                    .collect();
                for slice in revoked {
                    self.drop_slice(&slice);
                }
                self.pending.retain(|m| granted.contains(&m.slice));
                self.active_slices = granted;
            }
            ServerFrame::SnapshotBegin {
                slice,
                cursor,
                resumed,
            } => {
                if !self.active_slices.contains(&slice) {
                    return;
                }
                if !resumed {
                    self.saved.remove(&slice);
                }
                self.staging.insert(
                    slice,
                    StagingSnapshot {
                        cursor,
                        rows: BTreeMap::new(),
                    },
                );
            }
            ServerFrame::SnapshotChunk { slice, table, rows } => {
                if let Some(stage) = self.staging.get_mut(&slice) {
                    for (id, row) in rows {
                        stage.rows.insert(RowKey::new(table.clone(), id), row);
                    }
                }
            }
            ServerFrame::SnapshotPart { slice, position } => {
                if let Some(stage) = self.staging.get_mut(&slice) {
                    let saved = self.saved.entry(slice).or_insert_with(|| SavedSnapshot {
                        cursor: stage.cursor,
                        position: SnapshotPosition::new(),
                        rows: BTreeMap::new(),
                    });
                    saved.position = position;
                    saved.rows.append(&mut stage.rows);
                }
            }
            ServerFrame::SnapshotEnd {
                slice,
                cursor,
                settled_request_ids,
            } => {
                if !self.active_slices.contains(&slice) {
                    self.staging.remove(&slice);
                    return;
                }
                if let Some(stage) = self.staging.remove(&slice) {
                    if stage.cursor == cursor {
                        let mut rows = match self.saved.remove(&slice) {
                            Some(saved) if saved.cursor == cursor => saved.rows,
                            _ => BTreeMap::new(),
                        };
                        rows.extend(stage.rows);
                        self.slices.insert(slice.clone(), rows);
                        self.cursors.insert(slice.clone(), cursor);
                        self.needs_resync.remove(&slice);
                        if !settled_request_ids.is_empty() {
                            let settled: BTreeSet<RequestId> =
                                settled_request_ids.into_iter().collect();
                            self.pending
                                .retain(|m| m.slice != slice || !settled.contains(&m.request_id));
                        }
                    }
                }
            }
            ServerFrame::Tx(tx) => self.apply_tx(tx),
            ServerFrame::SliceRevoked { slice } => {
                self.active_slices.remove(&slice);
                self.drop_slice(&slice);
            }
            ServerFrame::ResyncRequired { slice } => {
                self.needs_resync.insert(slice.clone());
                self.cursors.remove(&slice);
                self.staging.remove(&slice);
                self.saved.remove(&slice);
            }
            ServerFrame::CaughtUp { slice, cursor } => self.advance_cursor(&slice, cursor),
            ServerFrame::ChannelJoined { .. }
            | ServerFrame::ChannelRevoked { .. }
            | ServerFrame::ChannelError { .. }
            | ServerFrame::ChannelSyncDigests { .. }
            | ServerFrame::Error { .. } => {}
        }
    }

    /// Nothing in `slice` changed up to `cursor`, so a later resume can start from there.
    /// A slice still waiting on its snapshot has no cursor to advance.
    fn advance_cursor(&mut self, slice: &SliceId, cursor: Cursor) {
        if let Some(current) = self.cursors.get_mut(slice) {
            *current = cursor.max(*current);
        }
    }

    fn apply_tx(&mut self, tx: CommittedTx) {
        if !self.active_slices.contains(&tx.slice) {
            return;
        }
        // Ignore deltas arriving before the initial snapshot finishes or while resyncing.
        let Some(&current_cursor) = self.cursors.get(&tx.slice) else {
            return;
        };
        // Strictly idempotent on duplicates and stale frames.
        if tx.cursor <= current_cursor {
            return;
        }

        // Atomic update: apply authoritative ops, advance cursor, and clear matching request_id.
        let slice_rows = self.slices.entry(tx.slice.clone()).or_default();
        apply_ops(slice_rows, &tx.ops);
        self.cursors.insert(tx.slice, tx.cursor);
        if let Some(ref rid) = tx.request_id {
            self.pending.retain(|m| &m.request_id != rid);
        }
    }

    fn drop_slice(&mut self, slice: &SliceId) {
        self.slices.remove(slice);
        self.cursors.remove(slice);
        self.staging.remove(slice);
        self.saved.remove(slice);
        self.needs_resync.remove(slice);
        self.pending.retain(|m| &m.slice != slice);
    }

    /// Base authoritative state across all active slices (without optimistic overlays).
    pub fn base_view(&self) -> BTreeMap<RowKey, RowMap> {
        let mut merged = BTreeMap::new();
        for slice in &self.active_slices {
            if let Some(rows) = self.slices.get(slice) {
                for (k, v) in rows {
                    merged.insert(k.clone(), v.clone());
                }
            }
        }
        merged
    }

    /// Effective UI view: base authoritative state with all pending optimistic mutations
    /// layered (rebased) on top in submission order.
    pub fn view(&self) -> BTreeMap<RowKey, RowMap> {
        let mut merged = self.base_view();
        for mutation in &self.pending {
            if self.active_slices.contains(&mutation.slice) {
                apply_ops(&mut merged, &mutation.ops);
            }
        }
        merged
    }
}

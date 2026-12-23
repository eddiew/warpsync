use std::collections::{BTreeMap, BTreeSet, VecDeque};
use warpsync_protocol::{
    ChangeSource, CommittedTx, Cursor, NextPart, RowMap, ServerFrame, SliceId, SliceSubscription,
    SnapshotPosition, SourceError,
};

#[derive(Debug, Clone)]
struct ClientSession {
    granted: BTreeSet<SliceId>,
    subscribed: BTreeSet<SliceId>,
    /// Snapshots sent in part. Each [`SyncHub::pump`] sends the next one, and the last one makes
    /// the slice subscribed.
    streaming: BTreeMap<SliceId, SnapshotPosition>,
}

/// Server-side WarpSync fan-out hub.
///
/// Runs one global `xmin`-gated tail over `ChangeSource`, keeps a bounded in-memory ring buffer
/// per hot slice, serves snapshots on cold subscribe, and fans out live deltas to connected clients.
pub struct SyncHub<S: ChangeSource> {
    source: S,
    watermark: Cursor,
    ring_capacity: usize,
    /// Per-slice bounded ring buffer of recently tailed transactions.
    rings: BTreeMap<SliceId, VecDeque<CommittedTx>>,
    /// Connected clients keyed by `client_id`.
    clients: BTreeMap<String, ClientSession>,
    /// Outbound frames queued per client (transport layer drains these to WebSockets).
    outbound: BTreeMap<String, VecDeque<ServerFrame>>,
}

impl<S: ChangeSource> SyncHub<S> {
    pub fn new(source: S, ring_capacity: usize) -> Self {
        Self {
            source,
            watermark: 0,
            ring_capacity: ring_capacity.max(1),
            rings: BTreeMap::new(),
            clients: BTreeMap::new(),
            outbound: BTreeMap::new(),
        }
    }

    pub fn source(&self) -> &S {
        &self.source
    }

    pub fn source_mut(&mut self) -> &mut S {
        &mut self.source
    }

    /// Registers or reconnects a client with its JWT-granted slices.
    pub fn connect_client(
        &mut self,
        client_id: impl Into<String>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
    ) {
        let id = client_id.into();
        let granted_set: BTreeSet<SliceId> = granted.iter().cloned().collect();
        self.clients.insert(
            id.clone(),
            ClientSession {
                granted: granted_set,
                subscribed: BTreeSet::new(),
                streaming: BTreeMap::new(),
            },
        );
        self.push_frame(
            &id,
            ServerFrame::Ready {
                slices_granted: granted,
                expires_at_ms,
            },
        );
    }

    /// Disconnects a client (drops its active subscriptions and queued outbound frames).
    pub fn disconnect_client(&mut self, client_id: &str) {
        self.clients.remove(client_id);
        self.outbound.remove(client_id);
    }

    /// Subscribes a connected client to one or more slices, catching up via ring buffer,
    /// `ChangeSource::read_changes`, or a full snapshot.
    pub fn subscribe(&mut self, client_id: &str, subs: Vec<SliceSubscription>) {
        // Ensure our tail is up to date before serving subscriptions.
        let _ = self.pump(10_000);

        for sub in subs {
            let allowed = self
                .clients
                .get(client_id)
                .map(|c| c.granted.contains(&sub.slice))
                .unwrap_or(false);
            if !allowed {
                self.push_frame(
                    client_id,
                    ServerFrame::Error {
                        code: "forbidden_slice".into(),
                        message: format!("slice {:?} not granted", sub.slice),
                    },
                );
                continue;
            }

            let Some(cursor) = sub.cursor else {
                self.start_snapshot(client_id, &sub.slice, sub.snapshot_position);
                continue;
            };
            self.catch_up(client_id, &sub.slice, cursor);
        }
    }

    /// Sends what `slice` changed after `cursor`, then subscribes the client to it.
    fn catch_up(&mut self, client_id: &str, slice: &SliceId, cursor: Cursor) {
        let changes = match self.try_ring_catchup(slice, cursor) {
            Some(txs) => Ok(txs),
            None => self.source.read_changes(slice, cursor, 10_000),
        };
        match changes {
            Ok(txs) => {
                for tx in txs {
                    self.push_frame(client_id, ServerFrame::Tx(tx));
                }
                if let Some(session) = self.clients.get_mut(client_id) {
                    session.streaming.remove(slice);
                    session.subscribed.insert(slice.clone());
                }
                self.push_caught_up(client_id, slice, self.watermark);
            }
            Err(SourceError::CursorExpired { .. }) => self.resync(client_id, slice),
            Err(err) => self.push_frame(
                client_id,
                ServerFrame::Error {
                    code: "storage_error".into(),
                    message: err.to_string(),
                },
            ),
        }
    }

    /// Replaces the client's rows of `slice` with a new snapshot.
    fn resync(&mut self, client_id: &str, slice: &SliceId) {
        self.push_frame(
            client_id,
            ServerFrame::ResyncRequired {
                slice: slice.clone(),
            },
        );
        self.start_snapshot(client_id, slice, None);
    }

    /// Revokes a client's access to `slice` immediately.
    pub fn revoke_slice(&mut self, client_id: &str, slice: &SliceId) {
        if let Some(session) = self.clients.get_mut(client_id) {
            session.granted.remove(slice);
            session.subscribed.remove(slice);
            session.streaming.remove(slice);
            self.push_frame(
                client_id,
                ServerFrame::SliceRevoked {
                    slice: slice.clone(),
                },
            );
        }
    }

    /// Revokes access to `slice` across all connected clients that currently hold it.
    pub fn revoke_slice_all(&mut self, slice: &SliceId) {
        let targets: Vec<String> = self
            .clients
            .iter()
            .filter(|(_, session)| {
                session.granted.contains(slice) || session.subscribed.contains(slice)
            })
            .map(|(cid, _)| cid.clone())
            .collect();
        for cid in targets {
            self.revoke_slice(&cid, slice);
        }
    }

    /// Tails newly committed transactions from `ChangeSource` past `xmin`, updates ring buffers,
    /// and fans out `ServerFrame::Tx` to all subscribed clients.
    ///
    /// If the outbox retention floor overtook this hub's watermark (`CursorExpired`), the hub
    /// advances to `min_retained`, clears stale ring buffers, and triggers `ResyncRequired` +
    /// snapshot on every currently subscribed slice so no client ever silently skips a commit.
    pub fn pump(&mut self, limit: usize) -> Result<usize, SourceError> {
        let (next_wm, txs) = match self.source.tail_committed(self.watermark, limit) {
            Ok(result) => result,
            Err(SourceError::CursorExpired { min_retained, .. }) => {
                self.watermark = min_retained;
                self.rings.clear();
                let resync_targets: Vec<(String, SliceId)> = self
                    .clients
                    .iter()
                    .flat_map(|(cid, session)| {
                        session
                            .subscribed
                            .iter()
                            .map(move |slice| (cid.clone(), slice.clone()))
                    })
                    .collect();
                for (cid, slice) in resync_targets {
                    self.resync(&cid, &slice);
                }
                return self.pump(limit);
            }
            Err(err) => return Err(err),
        };
        self.watermark = next_wm;
        let count = txs.len();
        for tx in txs {
            let ring = self.rings.entry(tx.slice.clone()).or_default();
            if ring.len() == self.ring_capacity {
                ring.pop_front();
            }
            ring.push_back(tx.clone());

            let recipients: Vec<String> = self
                .clients
                .iter()
                .filter(|(_, session)| session.subscribed.contains(&tx.slice))
                .map(|(id, _)| id.clone())
                .collect();
            for client_id in recipients {
                self.push_frame(&client_id, ServerFrame::Tx(tx.clone()));
            }
        }
        self.continue_snapshots();
        Ok(count)
    }

    /// Drains all outbound frames currently queued for `client_id`.
    pub fn drain_outbound(&mut self, client_id: &str) -> Vec<ServerFrame> {
        self.outbound
            .get_mut(client_id)
            .map(|q| q.drain(..).collect())
            .unwrap_or_default()
    }

    /// Pops a single outbound frame for `client_id` (useful for step-by-step simulation).
    pub fn pop_outbound(&mut self, client_id: &str) -> Option<ServerFrame> {
        self.outbound.get_mut(client_id).and_then(|q| q.pop_front())
    }

    fn start_snapshot(
        &mut self,
        client_id: &str,
        slice: &SliceId,
        position: Option<SnapshotPosition>,
    ) {
        if let Some(session) = self.clients.get_mut(client_id) {
            session.subscribed.remove(slice);
        }
        self.send_snapshot_part(client_id, slice, position.as_deref(), true);
    }

    /// Sends the next part of every snapshot under way.
    fn continue_snapshots(&mut self) {
        let under_way: Vec<(String, SliceId, SnapshotPosition)> = self
            .clients
            .iter()
            .flat_map(|(id, session)| {
                let streaming = session.streaming.iter();
                streaming.map(|(slice, position)| (id.clone(), slice.clone(), position.clone()))
            })
            .collect();
        for (client_id, slice, position) in under_way {
            self.send_snapshot_part(&client_id, &slice, Some(&position), false);
        }
    }

    fn send_snapshot_part(
        &mut self,
        client_id: &str,
        slice: &SliceId,
        position: Option<&str>,
        first: bool,
    ) {
        let read = self.source.read_snapshot_part(slice, position);
        let decoded = read.and_then(|part| {
            let tables = decode_tables(&part.tables)?;
            Ok((part, tables))
        });
        let (part, tables) = match decoded {
            Ok(decoded) => decoded,
            Err(err) => {
                self.push_frame(
                    client_id,
                    ServerFrame::Error {
                        code: "snapshot_failed".into(),
                        message: err.to_string(),
                    },
                );
                return;
            }
        };
        if first || !part.resumed {
            self.push_frame(
                client_id,
                ServerFrame::SnapshotBegin {
                    slice: slice.clone(),
                    cursor: part.cursor,
                    resumed: part.resumed,
                },
            );
        }
        for (table, rows) in tables {
            self.push_frame(
                client_id,
                ServerFrame::SnapshotChunk {
                    slice: slice.clone(),
                    table,
                    rows,
                },
            );
        }
        match part.next {
            NextPart::At(position) => {
                self.push_frame(
                    client_id,
                    ServerFrame::SnapshotPart {
                        slice: slice.clone(),
                        position: position.clone(),
                    },
                );
                if let Some(session) = self.clients.get_mut(client_id) {
                    session.streaming.insert(slice.clone(), position);
                }
            }
            NextPart::Done {
                settled_request_ids,
            } => {
                self.push_frame(
                    client_id,
                    ServerFrame::SnapshotEnd {
                        slice: slice.clone(),
                        cursor: part.cursor,
                        settled_request_ids,
                    },
                );
                self.catch_up(client_id, slice, part.cursor);
            }
        }
    }

    /// Attempts to serve catch-up deltas straight from the in-memory ring buffer (zero DB queries).
    /// Only succeeds when we know for sure the ring covers everything strictly after `cursor`.
    fn try_ring_catchup(&self, slice: &SliceId, cursor: Cursor) -> Option<Vec<CommittedTx>> {
        let ring = self.rings.get(slice)?;
        let oldest = ring.front()?;
        // Safe to serve from RAM iff `cursor >= oldest.cursor` (meaning no gap before `ring.front()`).
        if cursor < oldest.cursor {
            return None;
        }
        let txs = ring
            .iter()
            .filter(|tx| tx.cursor > cursor)
            .cloned()
            .collect();
        Some(txs)
    }

    /// Marks the end of a subscription's backlog: later frames for `slice` are live.
    fn push_caught_up(&mut self, client_id: &str, slice: &SliceId, cursor: Cursor) {
        self.push_frame(
            client_id,
            ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor,
            },
        );
    }

    fn push_frame(&mut self, client_id: &str, frame: ServerFrame) {
        self.outbound
            .entry(client_id.to_string())
            .or_default()
            .push_back(frame);
    }
}

type TypedTables = Vec<(String, Vec<(String, RowMap)>)>;

fn decode_tables(tables: &[(String, Vec<(String, String)>)]) -> Result<TypedTables, SourceError> {
    let decode_row = |(id, row): &(String, String)| Ok((id.clone(), serde_json::from_str(row)?));
    tables
        .iter()
        .map(|(table, rows)| Ok((table.clone(), rows.iter().map(decode_row).collect::<Result<_, _>>()?)))
        .collect::<Result<_, serde_json::Error>>()
        .map_err(|err| SourceError::Storage(err.to_string()))
}

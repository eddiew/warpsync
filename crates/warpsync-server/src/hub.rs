use crate::history::{HistoryTx, TxHistory};
use axum::extract::ws::Utf8Bytes;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use warpsync_protocol::{
    deserialize_server_frame, AsyncChangeSource, CommittedTx, Cursor, NextPart, RawSnapshotPart,
    RequestId, ServerFrame, SliceId, SliceSubscription, SnapshotPosition, SourceError,
    PROTOCOL_VERSION,
};

/// How long a snapshot or backlog waits for a client that isn't reading.
const CLIENT_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// The protocol version that added `ServerFrame::CaughtUp`.
const CAUGHT_UP_PROTOCOL_VERSION: u32 = 2;
/// The protocol version that added `ServerFrame::SnapshotPart`.
const SNAPSHOT_PART_PROTOCOL_VERSION: u32 = 3;
/// A snapshot chunk ends at this many bytes, or at `snapshot_chunk_size` rows. Small chunks let a
/// slow connection show progress and leave room for pongs in between.
const SNAPSHOT_CHUNK_BYTES: usize = 256 * 1024;
/// Snapshot frames queued for one client. The queue has room for many more, which a slow client
/// would fill with megabytes of rows.
const SNAPSHOT_WINDOW_FRAMES: usize = 16;

/// Tuning parameters for [`AsyncSyncHub`].
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Maximum number of recent committed transactions cached per slice in RAM.
    pub ring_capacity: usize,
    /// Maximum bytes of recent transactions cached in RAM across all slices. The slices written
    /// longest ago are dropped first.
    pub ring_max_bytes: usize,
    /// Maximum number of rows emitted in each `ServerFrame::SnapshotChunk`.
    pub snapshot_chunk_size: usize,
    /// Bounded outbound channel capacity per connected client.
    /// Slow consumers that fill this channel are disconnected cleanly.
    pub client_queue_capacity: usize,
    /// Fallback poll interval when no post-commit wakeup signal arrives.
    pub fallback_poll_interval: Duration,
    /// Maximum transactions fetched per `tail_committed` / `read_changes` batch.
    pub tail_batch_limit: usize,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            ring_capacity: 1024,
            ring_max_bytes: 32 * 1024 * 1024,
            snapshot_chunk_size: 500,
            client_queue_capacity: 256,
            fallback_poll_interval: Duration::from_secs(2),
            tail_batch_limit: 1000,
        }
    }
}

/// Point-in-time snapshot of live [`AsyncSyncHub`] gauges and cumulative counters.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HubMetricsSnapshot {
    pub connected_clients: usize,
    pub active_subscriptions: usize,
    pub watermark: u64,
    pub ring_entries: usize,
    pub ring_bytes: usize,
    pub txs_pumped_total: u64,
    pub frames_sent_total: u64,
    pub slow_consumers_evicted_total: u64,
    pub snapshots_served_total: u64,
    pub resyncs_triggered_total: u64,
    pub revocations_total: u64,
}

#[derive(Default)]
struct HubCounters {
    txs_pumped_total: AtomicU64,
    frames_sent_total: AtomicU64,
    slow_consumers_evicted_total: AtomicU64,
    snapshots_served_total: AtomicU64,
    resyncs_triggered_total: AtomicU64,
    revocations_total: AtomicU64,
    revocation_epoch: AtomicU64,
}

/// Outbound frame delivered to raw WebSocket connections.
///
/// Broadcast frames (`ServerFrame::Tx`, `ServerFrame::SliceRevoked`) are serialized once into a
/// shared [`Utf8Bytes`] and fanned out zero-copy across all subscribed clients. Binary channel frames
/// (`OutboundFrame::Binary`) are likewise shared zero-copy via `bytes::Bytes`.
#[derive(Debug, Clone)]
pub enum OutboundFrame {
    Frame(ServerFrame),
    RawJson(Utf8Bytes),
    /// Part of a snapshot, which holds a place in [`SNAPSHOT_WINDOW_FRAMES`] until it is written.
    Snapshot(Utf8Bytes, Arc<OwnedSemaphorePermit>),
    Binary(Bytes),
}

/// Handle returned by [`AsyncSyncHub::connect_client`] owning the client's outbound frame stream.
pub struct ClientConnection {
    pub client_id: String,
    pub connection_id: u64,
    pub rx: mpsc::Receiver<ServerFrame>,
}

/// Handle returned by [`AsyncSyncHub::connect_client_raw`] owning a client's zero-copy outbound
/// frame stream for WebSocket writers.
pub struct RawClientConnection {
    pub client_id: String,
    pub connection_id: u64,
    pub tx: mpsc::WeakSender<OutboundFrame>,
    pub rx: mpsc::Receiver<OutboundFrame>,
}

/// Borrowed wire-compatible mirror of `ServerFrame` variants used for zero-clone broadcast
/// and raw snapshot serialization.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum BorrowedServerFrame<'a> {
    SnapshotBegin {
        slice: &'a SliceId,
        cursor: Cursor,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        resumed: bool,
    },
    SnapshotPart {
        slice: &'a SliceId,
        position: &'a str,
    },
    SnapshotEnd {
        slice: &'a SliceId,
        cursor: Cursor,
        #[serde(skip_serializing_if = "<[_]>::is_empty")]
        settled_request_ids: &'a [RequestId],
    },
    Tx(&'a CommittedTx),
    SliceRevoked { slice: &'a SliceId },
}

/// Why a frame could not be queued for a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendFailure {
    /// The client reads too slowly and its queue is full.
    Full,
    /// The connection is gone.
    Closed,
}

impl<T> From<mpsc::error::TrySendError<T>> for SendFailure {
    fn from(err: mpsc::error::TrySendError<T>) -> Self {
        match err {
            mpsc::error::TrySendError::Full(_) => SendFailure::Full,
            mpsc::error::TrySendError::Closed(_) => SendFailure::Closed,
        }
    }
}

#[derive(Clone)]
enum ClientSender {
    Raw(mpsc::Sender<OutboundFrame>),
    Typed(mpsc::Sender<ServerFrame>),
}

impl ClientSender {
    fn try_send_frame(&self, frame: ServerFrame) -> Result<(), SendFailure> {
        match self {
            ClientSender::Raw(tx) => tx.try_send(OutboundFrame::Frame(frame)).map_err(SendFailure::from),
            ClientSender::Typed(tx) => tx.try_send(frame).map_err(SendFailure::from),
        }
    }

    fn try_send_json(&self, json: &Utf8Bytes) -> Result<(), SendFailure> {
        match self {
            ClientSender::Raw(tx) => tx.try_send(OutboundFrame::RawJson(json.clone())).map_err(SendFailure::from),
            ClientSender::Typed(tx) => tx.try_send(decode_own_frame(json)).map_err(SendFailure::from),
        }
    }

    fn try_send_binary(&self, frame: Bytes) -> Result<(), SendFailure> {
        match self {
            ClientSender::Raw(tx) => tx
                .try_send(OutboundFrame::Binary(frame))
                .map_err(SendFailure::from),
            ClientSender::Typed(_) => Err(SendFailure::Closed),
        }
    }

    async fn send_frame(&self, frame: ServerFrame) -> Result<(), SendFailure> {
        let sent = match self {
            ClientSender::Raw(tx) => tx.send(OutboundFrame::Frame(frame)).await.is_ok(),
            ClientSender::Typed(tx) => tx.send(frame).await.is_ok(),
        };
        sent.then_some(()).ok_or(SendFailure::Closed)
    }

    async fn send_json(&self, json: Utf8Bytes) -> Result<(), SendFailure> {
        let sent = match self {
            ClientSender::Raw(tx) => tx.send(OutboundFrame::RawJson(json)).await.is_ok(),
            ClientSender::Typed(tx) => tx.send(decode_own_frame(&json)).await.is_ok(),
        };
        sent.then_some(()).ok_or(SendFailure::Closed)
    }

    /// Sends a snapshot frame once the client has read enough of the ones before it.
    async fn send_snapshot_json(
        &self,
        json: Utf8Bytes,
        window: &Arc<Semaphore>,
    ) -> Result<(), SendFailure> {
        match self {
            ClientSender::Raw(tx) => {
                let place = Arc::clone(window).acquire_owned();
                // The window is never closed, but the client may leave while its queue is full.
                let place = tokio::select! {
                    place = place => place.map_err(|_| SendFailure::Closed)?,
                    () = tx.closed() => return Err(SendFailure::Closed),
                };
                let frame = OutboundFrame::Snapshot(json, Arc::new(place));
                tx.send(frame).await.map_err(|_| SendFailure::Closed)
            }
            ClientSender::Typed(_) => self.send_json(json).await,
        }
    }

    fn free_slots(&self) -> usize {
        match self {
            ClientSender::Raw(tx) => tx.capacity(),
            ClientSender::Typed(tx) => tx.capacity(),
        }
    }

    /// Waits until the client has read enough for one more frame to fit.
    async fn wait_for_free_slot(&self) -> Result<(), SendFailure> {
        let free = match self {
            ClientSender::Raw(tx) => tx.reserve().await.is_ok(),
            ClientSender::Typed(tx) => tx.reserve().await.is_ok(),
        };
        free.then_some(()).ok_or(SendFailure::Closed)
    }
}

/// Serializes a transaction as the frame every subscriber receives.
fn encode_tx(tx: &CommittedTx) -> HistoryTx {
    HistoryTx {
        cursor: tx.cursor,
        json: encode_frame(&BorrowedServerFrame::Tx(tx)),
    }
}

/// Decodes a frame this hub serialized itself, for in-process clients that want typed frames.
fn decode_own_frame(json: &str) -> ServerFrame {
    deserialize_server_frame(json).expect("the hub's own frames always decode")
}

fn encode_frame(frame: &BorrowedServerFrame<'_>) -> Utf8Bytes {
    let mut json =
        serde_json::to_string(frame).expect("server frame serialization cannot fail");
    // The history may keep this for hours, so don't hold on to spare capacity.
    json.shrink_to_fit();
    json.into()
}

struct ClientHandle {
    id: Arc<str>,
    connection_id: u64,
    subject: Option<Arc<str>>,
    granted: HashSet<SliceId>,
    subscribed: HashSet<SliceId>,
    tx: ClientSender,
    protocol_version: u32,
}

struct HubState {
    next_connection_id: u64,
    watermark: Cursor,
    history: TxHistory,
    clients: HashMap<Arc<str>, ClientHandle>,
    slice_subscribers: HashMap<SliceId, HashSet<Arc<str>>>,
    subject_clients: HashMap<Arc<str>, HashSet<Arc<str>>>,
}

impl HubState {
    fn new(history: TxHistory) -> Self {
        Self {
            next_connection_id: 1,
            watermark: 0,
            history,
            clients: HashMap::new(),
            slice_subscribers: HashMap::new(),
            subject_clients: HashMap::new(),
        }
    }

    fn remove_client(&mut self, client_id: &str) -> Option<ClientHandle> {
        let removed = self.clients.remove(client_id)?;
        for slice in &removed.subscribed {
            if let Some(subs) = self.slice_subscribers.get_mut(slice) {
                subs.remove(client_id);
                if subs.is_empty() {
                    self.slice_subscribers.remove(slice);
                }
            }
        }
        if let Some(ref subject) = removed.subject {
            if let Some(cids) = self.subject_clients.get_mut(subject) {
                cids.remove(client_id);
                if cids.is_empty() {
                    self.subject_clients.remove(subject);
                }
            }
        }
        Some(removed)
    }

    /// Removes `client_id`, sends `SliceRevoked` for each subscribed slice that fits alongside a
    /// terminal `ServerFrame::Error`, and drops the outbound sender so the WebSocket closes.
    fn revoke_session(
        &mut self,
        counters: &HubCounters,
        client_id: &str,
        error_code: &str,
        error_message: &str,
    ) -> bool {
        let Some(handle) = self.remove_client(client_id) else {
            return false;
        };
        let mut subscribed: Vec<SliceId> = handle.subscribed.into_iter().collect();
        subscribed.sort();
        for slice in subscribed {
            if handle.tx.free_slots() <= 1 {
                break;
            }
            if handle
                .tx
                .try_send_frame(ServerFrame::SliceRevoked { slice })
                .is_ok()
            {
                counters.frames_sent_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        if handle
            .tx
            .try_send_frame(ServerFrame::Error {
                code: error_code.to_string(),
                message: error_message.to_string(),
            })
            .is_ok()
        {
            counters.frames_sent_total.fetch_add(1, Ordering::Relaxed);
        }
        counters.revocations_total.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn add_subscription(&mut self, client_id: &str, slice: &SliceId) {
        let Some(handle) = self.clients.get_mut(client_id) else {
            return;
        };
        let client_key = Arc::clone(&handle.id);
        if handle.subscribed.insert(slice.clone()) {
            self.slice_subscribers
                .entry(slice.clone())
                .or_default()
                .insert(client_key);
        }
    }

    fn remove_subscription(&mut self, client_id: &str, slice: &SliceId) {
        if let Some(handle) = self.clients.get_mut(client_id) {
            if handle.subscribed.remove(slice) {
                if let Some(subs) = self.slice_subscribers.get_mut(slice) {
                    subs.remove(client_id);
                    if subs.is_empty() {
                        self.slice_subscribers.remove(slice);
                    }
                }
            }
        }
    }

    /// Completes a subscribe: registers `slice` for live fan-out, sends the `backlog`, then
    /// tells the client it is caught up to the hub's watermark.
    ///
    /// The caller holds the state lock, so no live `Tx` can land between the backlog and
    /// `CaughtUp`.
    fn finish_subscribe(
        &mut self,
        counters: &HubCounters,
        client_id: &str,
        slice: &SliceId,
        backlog: &[HistoryTx],
    ) {
        self.add_subscription(client_id, slice);
        for tx in backlog {
            if !self.try_send_json(counters, client_id, &tx.json) {
                return;
            }
        }
        self.send_caught_up(counters, client_id, slice, self.watermark);
    }

    /// Sends `CaughtUp` to clients that know the frame. Returns whether the client is still alive.
    fn send_caught_up(
        &mut self,
        counters: &HubCounters,
        client_id: &str,
        slice: &SliceId,
        cursor: Cursor,
    ) -> bool {
        let understands = self
            .clients
            .get(client_id)
            .is_some_and(|handle| handle.protocol_version >= CAUGHT_UP_PROTOCOL_VERSION);
        if understands {
            self.try_send(
                counters,
                client_id,
                ServerFrame::CaughtUp {
                    slice: slice.clone(),
                    cursor,
                },
            )
        } else {
            self.clients.contains_key(client_id)
        }
    }

    /// Sends `frame` to `client_id` without blocking. If the client's bounded channel is full or
    /// closed, removes the client immediately so a slow consumer never causes unbounded buffering.
    fn try_send(&mut self, counters: &HubCounters, client_id: &str, frame: ServerFrame) -> bool {
        let Some(handle) = self.clients.get(client_id) else {
            return false;
        };
        let result = handle.tx.try_send_frame(frame);
        self.settle_send(counters, client_id, result)
    }

    /// [`Self::try_send`] for a frame that is already serialized.
    fn try_send_json(&mut self, counters: &HubCounters, client_id: &str, json: &Utf8Bytes) -> bool {
        let Some(handle) = self.clients.get(client_id) else {
            return false;
        };
        let result = handle.tx.try_send_json(json);
        self.settle_send(counters, client_id, result)
    }

    /// Counts a finished send, or removes the client it failed for. Returns whether it was sent.
    fn settle_send(
        &mut self,
        counters: &HubCounters,
        client_id: &str,
        result: Result<(), SendFailure>,
    ) -> bool {
        let Err(failure) = result else {
            counters.frames_sent_total.fetch_add(1, Ordering::Relaxed);
            return true;
        };
        if failure == SendFailure::Full {
            tracing::warn!(
                client_id = %client_id,
                "disconnecting slow consumer whose outbound queue filled"
            );
            counters
                .slow_consumers_evicted_total
                .fetch_add(1, Ordering::Relaxed);
        }
        self.remove_client(client_id);
        false
    }

    /// Sends one pre-encoded transaction to every subscriber of its slice and records it in the
    /// history. Serialization happens before taking the state write lock.
    fn publish(&mut self, counters: &HubCounters, slice: SliceId, encoded: HistoryTx) {
        let mut failed: Vec<(Arc<str>, SendFailure)> = Vec::new();
        let mut sent = 0;
        for client_id in self.slice_subscribers.get(&slice).into_iter().flatten() {
            let Some(handle) = self.clients.get(client_id) else {
                continue;
            };
            match handle.tx.try_send_json(&encoded.json) {
                Ok(()) => sent += 1,
                Err(failure) => failed.push((Arc::clone(client_id), failure)),
            }
        }
        counters.frames_sent_total.fetch_add(sent, Ordering::Relaxed);
        for (client_id, failure) in failed {
            self.settle_send(counters, &client_id, Err(failure));
        }
        self.history.push(slice, encoded);
    }

    /// Whether the connection being served is still open and may read `slice`.
    fn is_granted(&self, client: &Subscriber<'_>, slice: &SliceId) -> bool {
        self.clients.get(client.client_id).is_some_and(|handle| {
            handle.connection_id == client.connection_id && handle.granted.contains(slice)
        })
    }

    /// Queues an already serialized snapshot. Returns whether all of it was queued.
    fn enqueue_snapshot(
        &mut self,
        counters: &HubCounters,
        client_id: &str,
        frames: &[Utf8Bytes],
    ) -> bool {
        let queued = frames
            .iter()
            .all(|frame| self.try_send_json(counters, client_id, frame));
        if queued {
            counters
                .snapshots_served_total
                .fetch_add(1, Ordering::Relaxed);
        }
        queued
    }
}

/// The connection a subscribe is serving. A reconnect under the same client id is a different one.
struct Subscriber<'a> {
    client_id: &'a str,
    connection_id: u64,
    protocol_version: u32,
    tx: ClientSender,
}

/// Reads a slice's snapshot part by part, each continuing where the previous one ended.
///
/// If the source can't continue, it starts over: a part that isn't `resumed` replaces the ones
/// before it.
struct SnapshotReader<'a> {
    source: &'a dyn AsyncChangeSource,
    slice: &'a SliceId,
    next: ReadNext,
}

enum ReadNext {
    /// The first part, from the position the client stored, if any.
    First(Option<SnapshotPosition>),
    Following(SnapshotPosition),
    Nothing,
}

impl<'a> SnapshotReader<'a> {
    fn new(
        source: &'a dyn AsyncChangeSource,
        slice: &'a SliceId,
        stored_position: Option<SnapshotPosition>,
    ) -> Self {
        Self {
            source,
            slice,
            next: ReadNext::First(stored_position),
        }
    }

    /// Returns `None` after the last part.
    async fn read(&mut self) -> Result<Option<SnapshotPart>, SourceError> {
        let (position, first) = match &self.next {
            ReadNext::First(position) => (position.as_deref(), true),
            ReadNext::Following(position) => (Some(position.as_str()), false),
            ReadNext::Nothing => return Ok(None),
        };
        let part = self.source.read_snapshot_part(self.slice, position).await?;
        self.next = match &part.next {
            NextPart::At(position) => ReadNext::Following(position.clone()),
            NextPart::Done { .. } => ReadNext::Nothing,
        };
        Ok(Some(SnapshotPart {
            begins: first || !part.resumed,
            part,
        }))
    }
}

struct SnapshotPart {
    part: RawSnapshotPart,
    /// Whether `SnapshotBegin` precedes it.
    begins: bool,
}

/// Why a client gets a snapshot.
enum SnapshotStart {
    /// It has no cursor. An interrupted snapshot continues from the position it stored.
    Requested(Option<SnapshotPosition>),
    /// The source no longer retains its cursor, so its rows must be replaced.
    CursorExpired,
}

/// How a catch-up ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatchUpOutcome {
    /// The client is subscribed, or it left or failed and needs nothing more.
    Finished,
    /// The source no longer retains the client's cursor, so it needs a snapshot.
    CursorExpired,
}

/// Async WarpSync fan-out hub coordinating one global tailer, bounded per-slice ring buffers,
/// chunked snapshot delivery, slow-consumer eviction, and immediate slice revocation.
pub struct AsyncSyncHub {
    source: Arc<dyn AsyncChangeSource>,
    config: HubConfig,
    wakeup: Arc<Notify>,
    pump_lock: Mutex<()>,
    pump_start_epoch: AtomicU64,
    pump_done_epoch: AtomicU64,
    state: RwLock<HubState>,
    counters: HubCounters,
}

impl AsyncSyncHub {
    /// Creates a new [`AsyncSyncHub`] over `source`.
    pub fn new(source: Arc<dyn AsyncChangeSource>, config: HubConfig) -> Self {
        let history = TxHistory::new(config.ring_capacity, config.ring_max_bytes);
        Self {
            source,
            config: HubConfig {
                ring_capacity: config.ring_capacity.max(1),
                ring_max_bytes: config.ring_max_bytes,
                snapshot_chunk_size: config.snapshot_chunk_size.max(1),
                client_queue_capacity: config.client_queue_capacity.max(1),
                fallback_poll_interval: config.fallback_poll_interval,
                tail_batch_limit: config.tail_batch_limit.max(1),
            },
            wakeup: Arc::new(Notify::new()),
            pump_lock: Mutex::new(()),
            pump_start_epoch: AtomicU64::new(0),
            pump_done_epoch: AtomicU64::new(0),
            state: RwLock::new(HubState::new(history)),
            counters: HubCounters::default(),
        }
    }

    /// Sends a structured [`ServerFrame`] to `client_id` only if its active `connection_id` matches.
    pub fn send_frame_to_connection(
        &self,
        client_id: &str,
        connection_id: u64,
        frame: ServerFrame,
    ) -> bool {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        let matches = state
            .clients
            .get(client_id)
            .is_some_and(|h| h.connection_id == connection_id);
        if !matches {
            return false;
        }
        state.try_send(&self.counters, client_id, frame)
    }

    /// Sends a zero-copy binary WebSocket frame to `client_id` only if its active `connection_id`
    /// matches.
    pub fn send_binary_to_connection(
        &self,
        client_id: &str,
        connection_id: u64,
        frame: Bytes,
    ) -> bool {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        let result = match state.clients.get(client_id) {
            Some(handle) if handle.connection_id == connection_id => handle.tx.try_send_binary(frame),
            _ => return false,
        };
        state.settle_send(&self.counters, client_id, result)
    }

    /// Atomically sends a structured [`ServerFrame`] to `client_id` only if `revocation_epoch`
    /// still equals `expected_epoch` under the hub write lock and its active `connection_id`
    /// matches. Returns `None` if a concurrent revocation changed the epoch, `Some(true)` if
    /// queued, or `Some(false)` if the connection is gone or its outbound queue is full.
    pub fn send_frame_to_connection_if_epoch(
        &self,
        client_id: &str,
        connection_id: u64,
        frame: ServerFrame,
        expected_epoch: u64,
    ) -> Option<bool> {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        if self.counters.revocation_epoch.load(Ordering::Acquire) != expected_epoch {
            return None;
        }
        let matches = state
            .clients
            .get(client_id)
            .is_some_and(|h| h.connection_id == connection_id);
        if !matches {
            return Some(false);
        }
        Some(state.try_send(&self.counters, client_id, frame))
    }

    /// Atomically sends a zero-copy binary WebSocket frame to `client_id` only if
    /// `revocation_epoch` still equals `expected_epoch` under the hub write lock and its active
    /// `connection_id` matches. Returns `None` if a concurrent revocation changed the epoch,
    /// `Some(true)` if queued, or `Some(false)` if the connection is gone or its outbound queue
    /// is full.
    pub fn send_binary_to_connection_if_epoch(
        &self,
        client_id: &str,
        connection_id: u64,
        frame: Bytes,
        expected_epoch: u64,
    ) -> Option<bool> {
        let mut state = self.state.write().unwrap_or_else(|p| p.into_inner());
        if self.counters.revocation_epoch.load(Ordering::Acquire) != expected_epoch {
            return None;
        }
        let result = match state.clients.get(client_id) {
            Some(handle) if handle.connection_id == connection_id => {
                handle.tx.try_send_binary(frame)
            }
            _ => return Some(false),
        };
        Some(state.settle_send(&self.counters, client_id, result))
    }

    /// Seeds the hub's starting watermark (e.g. from `sync_outbox_meta.last_published_seq`) so a
    /// freshly booted node skips replaying historical outbox rows into RAM.
    pub fn set_initial_watermark(&self, watermark: Cursor) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        state.watermark = state.watermark.max(watermark);
        let watermark = state.watermark;
        state.history.restart_after(watermark);
    }

    /// Returns the underlying `AsyncChangeSource`.
    pub fn source(&self) -> &Arc<dyn AsyncChangeSource> {
        &self.source
    }

    /// Returns the active [`HubConfig`].
    pub fn config(&self) -> &HubConfig {
        &self.config
    }

    /// Returns the wakeup notifier used to nudge the background tailer immediately after commits.
    pub fn wakeup_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.wakeup)
    }

    /// Signals the background tailer to pump newly committed transactions immediately.
    pub fn notify_wakeup(&self) {
        self.wakeup.notify_one();
    }

    /// Number of currently connected clients.
    pub fn connected_client_count(&self) -> usize {
        self.state.read().expect("hub state lock poisoned").clients.len()
    }

    /// Returns a point-in-time snapshot of live hub gauges and cumulative counters.
    pub fn metrics(&self) -> HubMetricsSnapshot {
        let state = self.state.read().expect("hub state lock poisoned");
        HubMetricsSnapshot {
            connected_clients: state.clients.len(),
            active_subscriptions: state.slice_subscribers.values().map(HashSet::len).sum(),
            watermark: state.watermark,
            ring_entries: state.history.entries(),
            ring_bytes: state.history.bytes(),
            txs_pumped_total: self.counters.txs_pumped_total.load(Ordering::Relaxed),
            frames_sent_total: self.counters.frames_sent_total.load(Ordering::Relaxed),
            slow_consumers_evicted_total: self
                .counters
                .slow_consumers_evicted_total
                .load(Ordering::Relaxed),
            snapshots_served_total: self
                .counters
                .snapshots_served_total
                .load(Ordering::Relaxed),
            resyncs_triggered_total: self
                .counters
                .resyncs_triggered_total
                .load(Ordering::Relaxed),
            revocations_total: self.counters.revocations_total.load(Ordering::Relaxed),
        }
    }

    /// Spawns the background tailer task. Exits cleanly when `shutdown` becomes `true` or is closed.
    pub fn spawn_tailer(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }

                // Register interest in `wakeup` BEFORE pumping so any wakeup arriving while
                // `pump_once_batch()` is in flight immediately wakes the `select!` below instead
                // of being lost until `fallback_poll_interval`.
                let notified = self.wakeup.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();

                match self.pump_once_batch().await {
                    Ok((_, true)) => {
                        // Full batch returned: drain backlog immediately before sleeping.
                        continue;
                    }
                    Ok((_, false)) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "warpsync tailer pump failed");
                    }
                }

                tokio::select! {
                    res = shutdown.changed() => {
                        if res.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = notified => {}
                    _ = tokio::time::sleep(self.config.fallback_poll_interval) => {}
                }
            }
        })
    }

    fn connect_client_inner(
        &self,
        client_id: &str,
        subject: Option<Arc<str>>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
        sender: ClientSender,
        protocol_version: u32,
    ) -> u64 {
        let granted_set: HashSet<SliceId> = granted.iter().cloned().collect();
        let mut state = self.state.write().expect("hub state lock poisoned");
        let conn_id = state.next_connection_id;
        state.next_connection_id = state.next_connection_id.wrapping_add(1).max(1);

        // Clean up any previous session's slice subscriptions and subject index before replacing.
        state.remove_client(client_id);

        let client_key: Arc<str> = Arc::from(client_id);
        if let Some(ref sub) = subject {
            state
                .subject_clients
                .entry(Arc::clone(sub))
                .or_default()
                .insert(Arc::clone(&client_key));
        }
        state.clients.insert(
            Arc::clone(&client_key),
            ClientHandle {
                id: client_key,
                connection_id: conn_id,
                subject,
                granted: granted_set,
                subscribed: HashSet::new(),
                tx: sender,
                protocol_version,
            },
        );
        state.try_send(
            &self.counters,
            client_id,
            ServerFrame::Ready {
                slices_granted: granted,
                expires_at_ms,
            },
        );
        conn_id
    }

    /// Registers (or replaces) a client session and immediately enqueues `ServerFrame::Ready`.
    pub fn connect_client(
        &self,
        client_id: impl Into<String>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
    ) -> ClientConnection {
        let client_id = client_id.into();
        let (tx, rx) = mpsc::channel(self.config.client_queue_capacity);
        let connection_id = self.connect_client_inner(
            &client_id,
            None,
            granted,
            expires_at_ms,
            ClientSender::Typed(tx),
            PROTOCOL_VERSION,
        );

        ClientConnection {
            client_id,
            connection_id,
            rx,
        }
    }

    /// Registers (or replaces) a client session associated with an authenticated `subject` and
    /// immediately enqueues `ServerFrame::Ready`.
    pub fn connect_client_with_subject(
        &self,
        client_id: impl Into<String>,
        subject: impl Into<String>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
    ) -> ClientConnection {
        let client_id = client_id.into();
        let subject: Arc<str> = Arc::from(subject.into());
        let (tx, rx) = mpsc::channel(self.config.client_queue_capacity);
        let connection_id = self.connect_client_inner(
            &client_id,
            Some(subject),
            granted,
            expires_at_ms,
            ClientSender::Typed(tx),
            PROTOCOL_VERSION,
        );

        ClientConnection {
            client_id,
            connection_id,
            rx,
        }
    }

    /// Registers (or replaces) a raw WebSocket client session receiving zero-copy [`OutboundFrame`]s.
    /// Clients on an older `protocol_version` are not sent frames it lacks.
    pub fn connect_client_raw(
        &self,
        client_id: impl Into<String>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
        protocol_version: u32,
    ) -> RawClientConnection {
        let client_id = client_id.into();
        let (tx, rx) = mpsc::channel(self.config.client_queue_capacity);
        let weak_tx = tx.downgrade();
        let connection_id = self.connect_client_inner(
            &client_id,
            None,
            granted,
            expires_at_ms,
            ClientSender::Raw(tx),
            protocol_version,
        );

        RawClientConnection {
            client_id,
            connection_id,
            tx: weak_tx,
            rx,
        }
    }

    /// Registers (or replaces) a raw WebSocket client session associated with an authenticated
    /// `subject`, receiving zero-copy [`OutboundFrame`]s.
    pub fn connect_client_raw_with_subject(
        &self,
        client_id: impl Into<String>,
        subject: impl Into<String>,
        granted: Vec<SliceId>,
        expires_at_ms: u64,
        protocol_version: u32,
    ) -> RawClientConnection {
        let client_id = client_id.into();
        let subject: Arc<str> = Arc::from(subject.into());
        let (tx, rx) = mpsc::channel(self.config.client_queue_capacity);
        let weak_tx = tx.downgrade();
        let connection_id = self.connect_client_inner(
            &client_id,
            Some(subject),
            granted,
            expires_at_ms,
            ClientSender::Raw(tx),
            protocol_version,
        );

        RawClientConnection {
            client_id,
            connection_id,
            tx: weak_tx,
            rx,
        }
    }

    /// Unconditionally disconnects `client_id` and drops its outbound sender.
    pub fn disconnect_client(&self, client_id: &str) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        state.remove_client(client_id);
    }

    /// Disconnects all currently connected clients (e.g. during graceful server shutdown).
    pub fn disconnect_all(&self) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        state.clients.clear();
        state.slice_subscribers.clear();
        state.subject_clients.clear();
    }

    /// Gracefully drains connected clients over `duration` in staggered waves so rolling deploys
    /// do not trigger a thundering-herd reconnect storm against surviving HA nodes.
    ///
    /// When `duration` is zero (default in single-node mode), disconnects everyone immediately.
    pub async fn drain_clients(&self, duration: Duration) {
        if duration.is_zero() {
            self.disconnect_all();
            return;
        }

        let targets: Vec<(Arc<str>, u64)> = {
            let state = self.state.read().expect("hub state lock poisoned");
            state
                .clients
                .iter()
                .map(|(cid, h)| (Arc::clone(cid), h.connection_id))
                .collect()
        };

        if targets.is_empty() {
            return;
        }

        // Split into up to 20 evenly spaced waves across `duration` (at least 10 ms per wave).
        let max_waves = ((duration.as_millis() / 10).max(1) as usize).min(20);
        let waves = max_waves.min(targets.len()).max(1);
        let wave_interval = duration / (waves as u32);
        let chunk_size = targets.len().div_ceil(waves);

        for (idx, wave) in targets.chunks(chunk_size).enumerate() {
            if idx > 0 {
                tokio::time::sleep(wave_interval).await;
            }
            {
                let mut state = self.state.write().expect("hub state lock poisoned");
                for (cid, conn_id) in wave {
                    let matches = state
                        .clients
                        .get(cid)
                        .map(|h| h.connection_id == *conn_id)
                        .unwrap_or(false);
                    if matches {
                        state.remove_client(cid);
                    }
                }
                if state.clients.is_empty() {
                    return;
                }
            }
        }

        // Disconnect any stragglers that connected while draining.
        self.disconnect_all();
    }

    /// Disconnects `client_id` only if its active `connection_id` matches.
    ///
    /// Prevents a slow teardown of an old WebSocket from accidentally kicking a freshly
    /// reconnected session using the same `client_id`.
    pub fn disconnect_client_connection(&self, client_id: &str, connection_id: u64) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        let matches = state
            .clients
            .get(client_id)
            .map(|h| h.connection_id == connection_id)
            .unwrap_or(false);
        if matches {
            state.remove_client(client_id);
        }
    }

    /// Evicts a slow consumer only if its active `connection_id` matches, incrementing
    /// `slow_consumers_evicted_total` so reliable channel modules share the same backpressure
    /// policy as SQL slice broadcasts.
    pub fn evict_slow_client_connection(&self, client_id: &str, connection_id: u64) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        let matches = state
            .clients
            .get(client_id)
            .map(|h| h.connection_id == connection_id)
            .unwrap_or(false);
        if matches {
            state.remove_client(client_id);
            self.counters
                .slow_consumers_evicted_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Unsubscribes `client_id` from the given slices.
    pub fn unsubscribe(&self, client_id: &str, slices: &[SliceId]) {
        let mut state = self.state.write().expect("hub state lock poisoned");
        if state.clients.contains_key(client_id) {
            for slice in slices {
                state.remove_subscription(client_id, slice);
            }
        }
    }

    /// Returns `true` if `client_id` is currently connected and has been granted `slice`.
    pub fn is_slice_granted(&self, client_id: &str, slice: &SliceId) -> bool {
        let state = self.state.read().expect("hub state lock poisoned");
        state
            .clients
            .get(client_id)
            .map(|h| h.granted.contains(slice))
            .unwrap_or(false)
    }

    /// Checks in a single read-lock acquisition whether `client_id` already has every slice in
    /// `slices` granted.
    ///
    /// Returns `None` when every slice is already granted (zero heap allocations on the common
    /// fast path), or `Some(mask)` where `mask[i]` is `true` iff `slices[i].slice` is currently
    /// granted to `client_id`.
    pub fn all_slices_granted(
        &self,
        client_id: &str,
        slices: &[SliceSubscription],
    ) -> Option<Vec<bool>> {
        let state = self.state.read().expect("hub state lock poisoned");
        let Some(handle) = state.clients.get(client_id) else {
            return if slices.is_empty() {
                None
            } else {
                Some(vec![false; slices.len()])
            };
        };

        for (idx, sub) in slices.iter().enumerate() {
            if !handle.granted.contains(&sub.slice) {
                let mut mask = Vec::with_capacity(slices.len());
                mask.resize(idx, true);
                mask.push(false);
                for rest in &slices[idx + 1..] {
                    mask.push(handle.granted.contains(&rest.slice));
                }
                return Some(mask);
            }
        }
        None
    }

    /// Enqueues a single [`ServerFrame`] onto `client_id`'s ordered outbound hub stream.
    pub fn send_frame(&self, client_id: &str, frame: ServerFrame) -> bool {
        let mut state = self.state.write().expect("hub state lock poisoned");
        state.try_send(&self.counters, client_id, frame)
    }

    /// Grants additional slices to an already-connected `client_id` (e.g. authorized dynamically
    /// via `slice_auth_sql`) and emits an updated `ServerFrame::Ready` frame so the client
    /// activates those slices before subsequent snapshot or delta frames arrive.
    pub fn grant_slices(
        &self,
        client_id: &str,
        slices: &[SliceId],
        expires_at_ms: u64,
    ) -> bool {
        if slices.is_empty() {
            return true;
        }
        let mut state = self.state.write().expect("hub state lock poisoned");
        let Some(handle) = state.clients.get_mut(client_id) else {
            return false;
        };
        let mut added = false;
        for slice in slices {
            if handle.granted.insert(slice.clone()) {
                added = true;
            }
        }
        if added {
            let mut slices_granted: Vec<SliceId> = handle.granted.iter().cloned().collect();
            slices_granted.sort();
            state.try_send(
                &self.counters,
                client_id,
                ServerFrame::Ready {
                    slices_granted,
                    expires_at_ms,
                },
            );
        }
        true
    }

    /// Atomically grants `slices` to `client_id` only if `revocation_epoch` still equals
    /// `expected_epoch` under the hub write lock. Returns `Some(true)` if granted (or empty),
    /// `Some(false)` if the client is gone, or `None` if a concurrent revocation changed the epoch.
    pub fn grant_slices_if_epoch(
        &self,
        client_id: &str,
        slices: &[SliceId],
        expires_at_ms: u64,
        expected_epoch: u64,
    ) -> Option<bool> {
        let mut state = self.state.write().expect("hub state lock poisoned");
        if self.counters.revocation_epoch.load(Ordering::Acquire) != expected_epoch {
            return None;
        }
        if slices.is_empty() {
            return Some(true);
        }
        let Some(handle) = state.clients.get_mut(client_id) else {
            return Some(false);
        };
        let mut added = false;
        for slice in slices {
            if handle.granted.insert(slice.clone()) {
                added = true;
            }
        }
        if added {
            let mut slices_granted: Vec<SliceId> = handle.granted.iter().cloned().collect();
            slices_granted.sort();
            state.try_send(
                &self.counters,
                client_id,
                ServerFrame::Ready {
                    slices_granted,
                    expires_at_ms,
                },
            );
        }
        Some(true)
    }

    /// Monotonic counter incremented on every revocation call, used by callers that perform async
    /// authorization before granting slices to detect concurrent revocations.
    pub fn revocation_epoch(&self) -> u64 {
        self.counters.revocation_epoch.load(Ordering::Acquire)
    }

    /// Immediately revokes `slice` for a single `client_id` and emits `ServerFrame::SliceRevoked`.
    pub fn revoke_slice(&self, client_id: &str, slice: &SliceId) -> bool {
        let mut state = self.state.write().expect("hub state lock poisoned");
        self.counters
            .revocation_epoch
            .fetch_add(1, Ordering::Release);
        let Some(handle) = state.clients.get_mut(client_id) else {
            return false;
        };
        handle.granted.remove(slice);
        state.remove_subscription(client_id, slice);
        state.try_send(
            &self.counters,
            client_id,
            ServerFrame::SliceRevoked {
                slice: slice.clone(),
            },
        );
        self.counters
            .revocations_total
            .fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Immediately revokes `slice` across all connected clients that have it granted or subscribed.
    /// Returns the number of clients notified.
    pub fn revoke_slice_all(&self, slice: &SliceId) -> usize {
        let mut state = self.state.write().expect("hub state lock poisoned");
        self.counters
            .revocation_epoch
            .fetch_add(1, Ordering::Release);
        let targets: Vec<Arc<str>> = state
            .clients
            .iter()
            .filter(|(_, h)| h.granted.contains(slice) || h.subscribed.contains(slice))
            .map(|(cid, _)| Arc::clone(cid))
            .collect();

        if targets.is_empty() {
            return 0;
        }

        let json = encode_frame(&BorrowedServerFrame::SliceRevoked { slice });
        for cid in &targets {
            if let Some(handle) = state.clients.get_mut(cid) {
                handle.granted.remove(slice);
            }
            state.remove_subscription(cid, slice);
            state.try_send_json(&self.counters, cid, &json);
        }

        self.counters
            .revocations_total
            .fetch_add(targets.len() as u64, Ordering::Relaxed);
        targets.len()
    }

    /// Immediately revokes `slice` across every live connection authenticated as `subject` that
    /// currently has `slice` granted or subscribed, leaving all other subjects untouched.
    /// Returns the number of connections notified.
    pub fn revoke_slice_for_subject(&self, subject: &str, slice: &SliceId) -> usize {
        let mut state = self.state.write().expect("hub state lock poisoned");
        self.counters
            .revocation_epoch
            .fetch_add(1, Ordering::Release);
        let targets: Vec<Arc<str>> = state
            .subject_clients
            .get(subject)
            .into_iter()
            .flatten()
            .filter(|cid| {
                state
                    .clients
                    .get(*cid)
                    .is_some_and(|h| h.granted.contains(slice) || h.subscribed.contains(slice))
            })
            .cloned()
            .collect();

        if targets.is_empty() {
            return 0;
        }

        let json = encode_frame(&BorrowedServerFrame::SliceRevoked { slice });
        for cid in &targets {
            if let Some(handle) = state.clients.get_mut(cid) {
                handle.granted.remove(slice);
            }
            state.remove_subscription(cid, slice);
            state.try_send_json(&self.counters, cid, &json);
        }

        self.counters
            .revocations_total
            .fetch_add(targets.len() as u64, Ordering::Relaxed);
        targets.len()
    }

    /// Revokes all subscribed slices on every live connection for `subject`, sends a terminal
    /// `ServerFrame::Error { code: "session_revoked", .. }`, and immediately closes each
    /// connection, leaving all other subjects untouched. Returns the number of connections closed.
    pub fn revoke_subject(&self, subject: &str) -> usize {
        let mut state = self.state.write().expect("hub state lock poisoned");
        self.counters
            .revocation_epoch
            .fetch_add(1, Ordering::Release);
        let targets: Vec<Arc<str>> = state
            .subject_clients
            .get(subject)
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        let mut revoked = 0usize;
        for cid in targets {
            if state.revoke_session(
                &self.counters,
                &cid,
                "session_revoked",
                "session revoked",
            ) {
                revoked += 1;
            }
        }
        revoked
    }

    /// Revokes all subscribed slices on `client_id`, sends a terminal
    /// `ServerFrame::Error { code: "session_revoked", .. }`, and immediately closes that
    /// connection. Returns `true` if `client_id` was connected.
    pub fn revoke_client(&self, client_id: &str) -> bool {
        let mut state = self.state.write().expect("hub state lock poisoned");
        self.counters
            .revocation_epoch
            .fetch_add(1, Ordering::Release);
        state.revoke_session(
            &self.counters,
            client_id,
            "session_revoked",
            "session revoked",
        )
    }

    /// Subscribes `client_id` to one or more slices, serving catch-up via ring buffer,
    /// `read_changes`, or a chunked snapshot (`ResyncRequired` on expired cursor).
    ///
    /// Subscriptions are stably sorted by `priority` ascending (`0` = highest priority first) so
    /// high-priority slices stream and complete before lower-priority background slices.
    pub async fn subscribe(&self, client_id: &str, mut subs: Vec<SliceSubscription>) {
        subs.sort_by_key(|sub| sub.priority);

        // One drain for the whole request brings the watermark up to date with everything
        // committed before it arrived.
        if subs.iter().any(|sub| sub.cursor.is_some()) {
            self.ensure_fresh_drain_coalesced().await;
        }
        let (unchanged_through, unchanged) = self.find_unchanged_slices(&subs).await;

        for sub in subs {
            let client = {
                let mut state = self.state.write().expect("hub state lock poisoned");
                let Some(handle) = state.clients.get(client_id) else {
                    return;
                };
                if !handle.granted.contains(&sub.slice) {
                    state.try_send(
                        &self.counters,
                        client_id,
                        ServerFrame::Error {
                            code: "forbidden_slice".into(),
                            message: format!("slice {:?} not granted", sub.slice),
                        },
                    );
                    continue;
                }
                Subscriber {
                    client_id,
                    connection_id: handle.connection_id,
                    protocol_version: handle.protocol_version,
                    tx: handle.tx.clone(),
                }
            };

            let Some(cursor) = sub.cursor else {
                self.subscribe_with_snapshot(
                    &client,
                    &sub.slice,
                    SnapshotStart::Requested(sub.snapshot_position),
                )
                .await;
                continue;
            };
            let cursor = if unchanged.contains(&sub.slice) {
                cursor.max(unchanged_through)
            } else {
                cursor
            };
            let outcome = self.catchup_and_attach(&client, &sub.slice, cursor).await;
            if outcome == CatchUpOutcome::CursorExpired {
                self.subscribe_with_snapshot(&client, &sub.slice, SnapshotStart::CursorExpired)
                    .await;
            }
        }
    }

    /// Asks the source, in one query, which resumed slices have no changes after their cursor.
    /// Slices the in-memory history can answer for are left out.
    ///
    /// Returns those slices and the watermark up to which that is known. The watermark is read
    /// before the query, so a transaction committed in between is caught up as usual.
    async fn find_unchanged_slices(
        &self,
        subs: &[SliceSubscription],
    ) -> (Cursor, BTreeSet<SliceId>) {
        let (watermark, positions) = {
            let state = self.state.read().expect("hub state lock poisoned");
            let positions: Vec<(SliceId, Cursor)> = subs
                .iter()
                .filter_map(|sub| Some((&sub.slice, sub.cursor?)))
                .filter(|(slice, cursor)| !state.history.covers(slice, *cursor))
                .map(|(slice, cursor)| (slice.clone(), cursor))
                .collect();
            (state.watermark, positions)
        };
        // A single slice costs one query either way.
        if positions.len() < 2 {
            return (watermark, BTreeSet::new());
        }
        let unchanged = match self.source.unchanged_slices(&positions).await {
            Ok(unchanged) => unchanged,
            Err(err) => {
                tracing::warn!(error = %err, "batched catch-up check failed; checking each slice");
                BTreeSet::new()
            }
        };
        (watermark, unchanged)
    }

    /// Streams the snapshot at the pace the client reads, before `slice` is added to its
    /// subscriptions, so no live `Tx` can land in between. Then catches the client up from the
    /// snapshot's cursor.
    async fn subscribe_with_snapshot(
        &self,
        client: &Subscriber<'_>,
        slice: &SliceId,
        start: SnapshotStart,
    ) {
        let (stored_position, resync) = match start {
            SnapshotStart::Requested(position) => (position, false),
            SnapshotStart::CursorExpired => (None, true),
        };
        let mut reader = SnapshotReader::new(self.source.as_ref(), slice, stored_position);
        let window = Arc::new(Semaphore::new(SNAPSHOT_WINDOW_FRAMES));
        let mut snapshot_cursor = None;
        loop {
            let part = match reader.read().await {
                Ok(Some(part)) => part,
                Ok(None) => break,
                Err(err) => {
                    self.send_frame(
                        client.client_id,
                        ServerFrame::Error {
                            code: "snapshot_failed".into(),
                            message: err.to_string(),
                        },
                    );
                    return;
                }
            };

            if resync && snapshot_cursor.is_none() {
                let frame = ServerFrame::ResyncRequired {
                    slice: slice.clone(),
                };
                if !self.stream_frame(client, client.tx.send_frame(frame)).await {
                    return;
                }
                self.counters
                    .resyncs_triggered_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            snapshot_cursor = Some(part.part.cursor);
            // The slice may have been revoked while the last part was sent.
            if !self
                .state
                .read()
                .expect("hub state lock poisoned")
                .is_granted(client, slice)
            {
                return;
            }
            let mark_parts = client.protocol_version >= SNAPSHOT_PART_PROTOCOL_VERSION;
            for frame in snapshot_frames(slice, &part, self.config.snapshot_chunk_size, mark_parts) {
                let sending = client.tx.send_snapshot_json(frame, &window);
                if !self.stream_frame(client, sending).await {
                    return;
                }
            }
        }
        let Some(snapshot_cursor) = snapshot_cursor else {
            return;
        };

        self.counters
            .snapshots_served_total
            .fetch_add(1, Ordering::Relaxed);

        // Catch up any transactions committed after the snapshot without holding `pump_lock`
        // across database I/O, then atomically attach `slice` to `subscribed` and emit `CaughtUp`.
        self.ensure_fresh_drain_coalesced().await;
        let outcome = self
            .catchup_and_attach(client, slice, snapshot_cursor)
            .await;
        if outcome == CatchUpOutcome::CursorExpired {
            // Changes were pruned while the snapshot streamed. Another snapshot could lose the
            // same race, so let the client decide when to retry.
            self.send_frame(
                client.client_id,
                ServerFrame::Error {
                    code: "storage_error".into(),
                    message: format!("changes to slice {slice:?} were pruned during its snapshot"),
                },
            );
        }
    }

    /// Ensures at least one full `drain_locked()` started strictly after this call arrived,
    /// coalescing bursts of concurrent reconnects so N simultaneous subscribers share O(1) drains
    /// instead of executing N sequential database polls.
    async fn ensure_fresh_drain_coalesced(&self) {
        let observed_start = self.pump_start_epoch.load(Ordering::Acquire);
        let _guard = self.pump_lock.lock().await;
        if self.pump_done_epoch.load(Ordering::Acquire) > observed_start {
            return;
        }
        let next_epoch = self.pump_start_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        if self.drain_locked().await.is_ok() {
            self.pump_done_epoch.store(next_epoch, Ordering::Release);
        }
    }

    /// Catches up `client_id` on `slice` to the live hub watermark without holding `pump_lock`
    /// across database queries, then registers `slice` in `subscribed` and emits
    /// `ServerFrame::CaughtUp` under one state lock.
    ///
    /// Backlogs larger than the client's queue are streamed as the client reads them, so missing
    /// many transactions never looks like being a slow consumer.
    async fn catchup_and_attach(
        &self,
        client: &Subscriber<'_>,
        slice: &SliceId,
        mut cursor: Cursor,
    ) -> CatchUpOutcome {
        loop {
            // The history always covers a cursor at the watermark, so the source is only read
            // while the client is behind it.
            let (recent, watermark) = {
                let mut state = self.state.write().expect("hub state lock poisoned");
                if !state.is_granted(client, slice) {
                    return CatchUpOutcome::Finished;
                }
                let recent = state.history.since(slice, cursor);
                // Attach only if the backlog and `CaughtUp` both fit in the queue.
                if let Some(backlog) = &recent {
                    if backlog.len() < client.tx.free_slots() {
                        state.finish_subscribe(&self.counters, client.client_id, slice, backlog);
                        return CatchUpOutcome::Finished;
                    }
                }
                (recent, state.watermark)
            };

            let backlog = match recent {
                Some(backlog) => backlog,
                None => {
                    let limit = self.config.tail_batch_limit;
                    match self
                        .source
                        .read_changes_published(slice, cursor, limit)
                        .await
                    {
                        Ok(page) => {
                            if page.len() < limit {
                                // The last page holds everything up to the watermark.
                                cursor = cursor.max(watermark);
                            }
                            page.iter().map(encode_tx).collect()
                        }
                        Err(SourceError::CursorExpired { .. }) => {
                            return CatchUpOutcome::CursorExpired;
                        }
                        Err(err) => {
                            self.send_frame(
                                client.client_id,
                                ServerFrame::Error {
                                    code: "storage_error".into(),
                                    message: err.to_string(),
                                },
                            );
                            return CatchUpOutcome::Finished;
                        }
                    }
                }
            };

            for tx in backlog {
                cursor = cursor.max(tx.cursor);
                if !self.stream_frame(client, client.tx.send_json(tx.json)).await {
                    return CatchUpOutcome::Finished;
                }
            }
            if !self.wait_for_client(client, client.tx.wait_for_free_slot()).await {
                return CatchUpOutcome::Finished;
            }
        }
    }

    /// Sends one frame of a snapshot or backlog at the pace the client reads. Returns whether it
    /// was sent.
    async fn stream_frame(
        &self,
        client: &Subscriber<'_>,
        sending: impl Future<Output = Result<(), SendFailure>>,
    ) -> bool {
        let sent = self.wait_for_client(client, sending).await;
        if sent {
            self.counters
                .frames_sent_total
                .fetch_add(1, Ordering::Relaxed);
        }
        sent
    }

    /// Waits for `ready` as long as the client keeps reading. Disconnects the client and returns
    /// `false` if it left or stopped reading.
    async fn wait_for_client(
        &self,
        client: &Subscriber<'_>,
        ready: impl Future<Output = Result<(), SendFailure>>,
    ) -> bool {
        match tokio::time::timeout(CLIENT_READ_TIMEOUT, ready).await {
            Ok(Ok(())) => return true,
            Ok(Err(_)) => {}
            Err(_timeout) => {
                self.counters
                    .slow_consumers_evicted_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        self.disconnect_client_connection(client.client_id, client.connection_id);
        false
    }

    /// Tails newly committed transactions once, updates ring buffers, and fans out `ServerFrame::Tx`
    /// to all subscribed clients.
    ///
    /// If the retention floor overtook the hub's watermark (`CursorExpired`), advances the
    /// watermark, clears the stale history, and emits `ResyncRequired` + fresh chunked snapshots to all
    /// currently subscribed clients.
    pub async fn pump_once(&self) -> Result<usize, SourceError> {
        let (count, _has_more) = self.pump_once_batch().await?;
        Ok(count)
    }

    async fn pump_once_batch(&self) -> Result<(usize, bool), SourceError> {
        let _guard = self.pump_lock.lock().await;
        let next_epoch = self.pump_start_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        let res = self.pump_once_locked().await;
        if let Ok((_, false)) = res {
            self.pump_done_epoch.store(next_epoch, Ordering::Release);
        }
        res
    }

    async fn drain_locked(&self) -> Result<usize, SourceError> {
        let mut total = 0;
        loop {
            let (count, has_more) = self.pump_once_locked().await?;
            total += count;
            if !has_more {
                break;
            }
        }
        Ok(total)
    }

    async fn pump_once_locked(&self) -> Result<(usize, bool), SourceError> {
        let mut retried_after_expiry = false;

        loop {
            let watermark = self.state.read().expect("hub state lock poisoned").watermark;
            match self
                .source
                .tail_committed(watermark, self.config.tail_batch_limit)
                .await
            {
                Ok((next_wm, txs)) => {
                    let count = txs.len();
                    let mut distinct_cursors = 0usize;
                    let mut last_cursor: Option<Cursor> = None;
                    for tx in &txs {
                        if last_cursor != Some(tx.cursor) {
                            distinct_cursors += 1;
                            last_cursor = Some(tx.cursor);
                        }
                    }
                    let has_more = distinct_cursors >= self.config.tail_batch_limit;

                    if count > 0 {
                        self.counters
                            .txs_pumped_total
                            .fetch_add(count as u64, Ordering::Relaxed);
                    }
                    // Pre-serialize all transactions before acquiring the state write lock so
                    // JSON encoding never stalls concurrent readers, subscribes, or disconnects.
                    let encoded_txs: Vec<(SliceId, HistoryTx)> = txs
                        .into_iter()
                        .map(|tx| {
                            let encoded = encode_tx(&tx);
                            (tx.slice, encoded)
                        })
                        .collect();

                    let mut state = self.state.write().expect("hub state lock poisoned");
                    state.watermark = state.watermark.max(next_wm);

                    for (slice, encoded) in encoded_txs {
                        state.publish(&self.counters, slice, encoded);
                    }
                    return Ok((count, has_more));
                }
                Err(SourceError::CursorExpired { min_retained, .. }) => {
                    if retried_after_expiry {
                        return Err(SourceError::CursorExpired {
                            slice: SliceId::new("*"),
                            cursor: watermark,
                            min_retained,
                        });
                    }
                    retried_after_expiry = true;

                    let slices: Vec<SliceId> = {
                        let mut state = self.state.write().expect("hub state lock poisoned");
                        let watermark = state.watermark.max(min_retained);
                        state.watermark = watermark;
                        state.history.restart_after(watermark);
                        state.slice_subscribers.keys().cloned().collect()
                    };
                    for slice in slices {
                        self.resync_subscribers(&slice).await;
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Replaces the data of every client subscribed to `slice` with a snapshot that is read and
    /// serialized once. The caller holds `pump_lock`, so no live `Tx` lands in between.
    ///
    /// A snapshot too large for a client's queue isn't read to its end. Its subscribers are
    /// disconnected instead, and each streams it at its own pace when it reconnects.
    async fn resync_subscribers(&self, slice: &SliceId) {
        let snapshot = self.read_queueable_snapshot(slice).await;

        let mut state = self.state.write().expect("hub state lock poisoned");
        let client_ids: Vec<Arc<str>> = state
            .slice_subscribers
            .get(slice)
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        for client_id in &client_ids {
            if matches!(snapshot, Ok(None)) {
                state.remove_client(client_id);
                continue;
            }
            let resync = ServerFrame::ResyncRequired {
                slice: slice.clone(),
            };
            if !state.try_send(&self.counters, client_id, resync) {
                continue;
            }
            self.counters
                .resyncs_triggered_total
                .fetch_add(1, Ordering::Relaxed);
            match &snapshot {
                Ok(None) => {}
                Ok(Some((cursor, frames))) => {
                    // The snapshot was read after the watermark moved, so the client is caught up
                    // as soon as it has applied it.
                    if state.enqueue_snapshot(&self.counters, client_id, frames) {
                        state.send_caught_up(&self.counters, client_id, slice, *cursor);
                    }
                }
                Err(err) => {
                    let error = ServerFrame::Error {
                        code: "snapshot_failed".into(),
                        message: err.to_string(),
                    };
                    state.try_send(&self.counters, client_id, error);
                }
            }
        }
    }

    /// Reads `slice`'s snapshot into frames, or returns `None` if they don't fit in a client's
    /// queue along with the frames around them.
    async fn read_queueable_snapshot(
        &self,
        slice: &SliceId,
    ) -> Result<Option<(Cursor, Vec<Utf8Bytes>)>, SourceError> {
        let room = self.config.client_queue_capacity.saturating_sub(2);
        let mut reader = SnapshotReader::new(self.source.as_ref(), slice, None);
        let mut frames = Vec::new();
        let mut cursor = 0;
        while let Some(part) = reader.read().await? {
            let chunk_rows = self.config.snapshot_chunk_size;
            frames.extend(snapshot_frames(slice, &part, chunk_rows, false));
            if frames.len() > room {
                return Ok(None);
            }
            cursor = part.part.cursor;
        }
        Ok(Some((cursor, frames)))
    }
}

/// Builds a wire-compatible `ServerFrame::SnapshotChunk` JSON string directly into a pre-sized
/// buffer by splicing each row's pre-serialized JSON object verbatim with zero parsing or
/// re-escaping.
fn format_raw_snapshot_chunk_json(
    slice_json: &str,
    table_json: &str,
    chunk: &[(String, String)],
) -> String {
    let rows_bytes: usize = chunk
        .iter()
        .map(|(id, raw_row)| id.len() + raw_row.len() + 8)
        .sum();
    let capacity = 48 + slice_json.len() + table_json.len() + rows_bytes;
    let mut buf = String::with_capacity(capacity);
    buf.push_str("{\"type\":\"snapshot_chunk\",\"slice\":");
    buf.push_str(slice_json);
    buf.push_str(",\"table\":");
    buf.push_str(table_json);
    buf.push_str(",\"rows\":[");
    for (idx, (id, raw_row_json)) in chunk.iter().enumerate() {
        if idx > 0 {
            buf.push(',');
        }
        buf.push('[');
        let id_json = serde_json::to_string(id).expect("row id serialization cannot fail");
        buf.push_str(&id_json);
        buf.push(',');
        buf.push_str(raw_row_json);
        buf.push(']');
    }
    buf.push_str("]}");
    buf
}

/// Serializes a snapshot part into the frames a client receives. `mark_parts` tells a client that
/// can store parts where each ends.
fn snapshot_frames<'a>(
    slice: &'a SliceId,
    snapshot: &'a SnapshotPart,
    chunk_rows: usize,
    mark_parts: bool,
) -> impl Iterator<Item = Utf8Bytes> + 'a {
    let SnapshotPart { part, begins } = snapshot;
    let begin = begins.then(|| {
        encode_frame(&BorrowedServerFrame::SnapshotBegin {
            slice,
            cursor: part.cursor,
            resumed: part.resumed,
        })
    });
    let end = match &part.next {
        NextPart::At(position) => mark_parts
            .then(|| encode_frame(&BorrowedServerFrame::SnapshotPart { slice, position })),
        NextPart::Done {
            settled_request_ids,
        } => Some(encode_frame(&BorrowedServerFrame::SnapshotEnd {
            slice,
            cursor: part.cursor,
            settled_request_ids,
        })),
    };
    let slice_json: Arc<str> = serde_json::to_string(slice)
        .expect("slice serialization cannot fail")
        .into();
    let chunks = part.tables.iter().flat_map(move |(table, rows)| {
        let slice_json = Arc::clone(&slice_json);
        let table_json = serde_json::to_string(table).expect("table serialization cannot fail");
        split_rows(rows, chunk_rows, SNAPSHOT_CHUNK_BYTES)
            .map(move |chunk| format_raw_snapshot_chunk_json(&slice_json, &table_json, chunk).into())
    });
    begin.into_iter().chain(chunks).chain(end)
}

/// Splits `rows` into chunks of at most `max_rows`, each ending once it holds `max_bytes`.
fn split_rows(
    mut rows: &[(String, String)],
    max_rows: usize,
    max_bytes: usize,
) -> impl Iterator<Item = &[(String, String)]> {
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let full_at = rows.iter().take(max_rows).position(|(id, row)| {
            bytes += id.len() + row.len();
            bytes >= max_bytes
        });
        let len = full_at.map_or(rows.len().min(max_rows), |last| last + 1);
        let (chunk, rest) = rows.split_at(len);
        rows = rest;
        (!chunk.is_empty()).then_some(chunk)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapter::SyncSourceAdapter;
    use serde_json::json;
    use std::time::Instant;
    use warpsync_core::InMemoryOutbox;
    use warpsync_protocol::{BoxFuture, RequestId, RowMap, RowOp, SliceSnapshot};

    fn make_row(id: &str) -> RowMap {
        let mut m = RowMap::new();
        m.insert("id".into(), json!(id));
        m
    }

    #[test]
    fn borrowed_server_frame_matches_server_frame_json_exactly() {
        let slice = SliceId::new("workspace:ws1");
        let tx_with_req = CommittedTx {
            slice: slice.clone(),
            cursor: 42,
            tx_id: 99,
            request_id: Some(RequestId::new("req-1")),
            ops: vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: make_row("t1"),
            }],
        };
        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::Tx(&tx_with_req)).unwrap(),
            serde_json::to_string(&ServerFrame::Tx(tx_with_req)).unwrap()
        );

        let tx_no_req = CommittedTx {
            slice: slice.clone(),
            cursor: 43,
            tx_id: 100,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "tasks".into(),
                id: "t1".into(),
            }],
        };
        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::Tx(&tx_no_req)).unwrap(),
            serde_json::to_string(&ServerFrame::Tx(tx_no_req)).unwrap()
        );

        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::SliceRevoked { slice: &slice }).unwrap(),
            serde_json::to_string(&ServerFrame::SliceRevoked {
                slice: slice.clone()
            })
            .unwrap()
        );

        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::SnapshotPart {
                slice: &slice,
                position: "p\"1",
            })
            .unwrap(),
            serde_json::to_string(&ServerFrame::SnapshotPart {
                slice: slice.clone(),
                position: "p\"1".into(),
            })
            .unwrap()
        );

        for resumed in [false, true] {
            assert_eq!(
                serde_json::to_string(&BorrowedServerFrame::SnapshotBegin {
                    slice: &slice,
                    cursor: 77,
                    resumed,
                })
                .unwrap(),
                serde_json::to_string(&ServerFrame::SnapshotBegin {
                    slice: slice.clone(),
                    cursor: 77,
                    resumed,
                })
                .unwrap()
            );
        }

        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::SnapshotEnd {
                slice: &slice,
                cursor: 77,
                settled_request_ids: &[],
            })
            .unwrap(),
            serde_json::to_string(&ServerFrame::SnapshotEnd {
                slice: slice.clone(),
                cursor: 77,
                settled_request_ids: vec![],
            })
            .unwrap()
        );

        let settled = vec![RequestId::new("r1"), RequestId::new("r2")];
        assert_eq!(
            serde_json::to_string(&BorrowedServerFrame::SnapshotEnd {
                slice: &slice,
                cursor: 77,
                settled_request_ids: &settled,
            })
            .unwrap(),
            serde_json::to_string(&ServerFrame::SnapshotEnd {
                slice,
                cursor: 77,
                settled_request_ids: settled,
            })
            .unwrap()
        );
    }

    #[test]
    fn raw_snapshot_chunk_json_matches_server_frame_and_deserializes_cleanly() {
        let slice = SliceId::new("workspace:ws-\"quoted\"\\1");
        let table = "tasks".to_string();

        let mut row1 = RowMap::new();
        row1.insert("id".into(), json!("id-1"));
        row1.insert("title".into(), json!("Hello \"world\" \\ café"));
        row1.insert("done".into(), json!(false));
        row1.insert("meta".into(), json!({"nested": [1, null, true]}));

        let mut row2 = RowMap::new();
        row2.insert("id".into(), json!("id\"2\\x"));
        row2.insert("title".into(), json!("Second\nline"));
        row2.insert("done".into(), json!(true));

        let expected = ServerFrame::SnapshotChunk {
            slice: slice.clone(),
            table: table.clone(),
            rows: vec![
                ("id-1".into(), row1.clone()),
                ("id\"2\\x".into(), row2.clone()),
            ],
        };

        let slice_json = serde_json::to_string(&slice).unwrap();
        let table_json = serde_json::to_string(&table).unwrap();
        let raw_chunk = vec![
            ("id-1".into(), serde_json::to_string(&row1).unwrap()),
            ("id\"2\\x".into(), serde_json::to_string(&row2).unwrap()),
        ];

        let spliced = format_raw_snapshot_chunk_json(&slice_json, &table_json, &raw_chunk);
        let std_serialized = serde_json::to_string(&expected).unwrap();
        assert_eq!(spliced, std_serialized);

        let decoded = warpsync_protocol::deserialize_server_frame(&spliced).unwrap();
        assert_eq!(decoded, expected);
    }

    #[tokio::test]
    async fn raw_client_cold_snapshot_streams_as_raw_json_frames() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                snapshot_chunk_size: 2,
                ..HubConfig::default()
            },
        ));
        let slice = SliceId::new("workspace:raw-snap");

        for i in 1..=5 {
            adapter.write().commit_immediate(
                slice.clone(),
                Some(RequestId::new(format!("req-{i}"))),
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
        }

        let mut conn = hub.connect_client_raw("raw-c1", vec![slice.clone()], u64::MAX, PROTOCOL_VERSION);
        assert!(matches!(
            conn.rx.recv().await,
            Some(OutboundFrame::Frame(ServerFrame::Ready { .. }))
        ));

        hub.subscribe(
            "raw-c1",
            vec![SliceSubscription::new(slice.clone(), None)],
        )
        .await;

        let begin = match conn.rx.recv().await {
            Some(OutboundFrame::Snapshot(raw, _)) => {
                warpsync_protocol::deserialize_server_frame(&raw).unwrap()
            }
            other => panic!("expected SnapshotBegin, got {other:?}"),
        };
        assert_eq!(
            begin,
            ServerFrame::SnapshotBegin {
                slice: slice.clone(),
                cursor: 5,
                resumed: false,
            }
        );

        let mut total_rows = 0usize;
        let mut chunk_count = 0usize;
        let end_frame = loop {
            match conn.rx.recv().await {
                Some(OutboundFrame::Snapshot(raw, _)) => {
                    match warpsync_protocol::deserialize_server_frame(&raw).unwrap() {
                        ServerFrame::SnapshotChunk {
                            slice: s,
                            table,
                            rows,
                        } => {
                            assert_eq!(s, slice);
                            assert_eq!(table, "tasks");
                            chunk_count += 1;
                            total_rows += rows.len();
                        }
                        end @ ServerFrame::SnapshotEnd { .. } => break end,
                        other => panic!("unexpected snapshot frame: {other:?}"),
                    }
                }
                other => panic!("expected OutboundFrame::Snapshot, got {other:?}"),
            }
        };
        assert_eq!(chunk_count, 3);
        assert_eq!(total_rows, 5);
        match end_frame {
            ServerFrame::SnapshotEnd {
                slice: s,
                cursor,
                settled_request_ids,
            } => {
                assert_eq!(s, slice);
                assert_eq!(cursor, 5);
                assert_eq!(settled_request_ids.len(), 5);
            }
            other => panic!("expected SnapshotEnd, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn slow_consumer_is_disconnected_without_blocking_other_clients() {
        let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                client_queue_capacity: 2,
                ..HubConfig::default()
            },
        ));
        let slice = SliceId::new("workspace:ws1");

        // Slow client never drains `slow_conn.rx` (Ready already takes 1 of 2 slots).
        let mut slow_conn = hub.connect_client("slow", vec![slice.clone()], u64::MAX);
        let mut fast_conn = hub.connect_client("fast", vec![slice.clone()], u64::MAX);

        // Drain Ready on fast client.
        assert!(matches!(fast_conn.rx.recv().await, Some(ServerFrame::Ready { .. })));

        // Subscribe both.
        hub.subscribe(
            "fast",
            vec![SliceSubscription::new(slice.clone(), Some(0))],
        )
        .await;
        hub.subscribe(
            "slow",
            vec![SliceSubscription::new(slice.clone(), Some(0))],
        )
        .await;
        // Both were already up to date, so each subscribe ends with `CaughtUp` straight away.
        assert_eq!(
            fast_conn.rx.recv().await,
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 0
            })
        );

        // Commit 5 transactions one by one while `fast` drains each tx and `slow` never drains.
        for i in 1..=5 {
            adapter.write().commit_immediate(
                slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
            let pumped = hub.pump_once().await.unwrap();
            assert_eq!(pumped, 1);

            match fast_conn.rx.recv().await {
                Some(ServerFrame::Tx(tx)) => assert_eq!(tx.cursor, i),
                other => panic!("expected Tx({i}), got {other:?}"),
            }
        }

        // Slow client was disconnected: only 1 client remains and its channel closes after buffered items.
        assert_eq!(hub.connected_client_count(), 1);
        let m = hub.metrics();
        assert_eq!(m.connected_clients, 1);
        assert_eq!(m.active_subscriptions, 1);
        assert_eq!(m.txs_pumped_total, 5);
        assert_eq!(m.slow_consumers_evicted_total, 1);
        assert_eq!(m.ring_entries, 5);
        assert_eq!(m.watermark, 5);
        assert!(m.frames_sent_total >= 7);
        let mut drained = 0;
        while slow_conn.rx.recv().await.is_some() {
            drained += 1;
        }
        assert!(drained <= 2);
    }

    #[tokio::test]
    async fn pump_once_recovers_from_cursor_expired_and_resyncs_subscribed_clients() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                snapshot_chunk_size: 2,
                ..HubConfig::default()
            },
        ));
        let slice = SliceId::new("workspace:ws1");

        let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
        assert!(matches!(conn.rx.recv().await, Some(ServerFrame::Ready { .. })));

        hub.subscribe(
            "c1",
            vec![SliceSubscription::new(slice.clone(), Some(0))],
        )
        .await;

        // Commit 3 transactions and prune past hub's watermark (0) BEFORE hub pumps.
        for i in 1..=3 {
            adapter.write().commit_immediate(
                slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
        }
        adapter.write().prune_before(2);

        // The subscribe itself found nothing to send.
        assert_eq!(
            conn.rx.recv().await,
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 0
            })
        );

        hub.pump_once().await.unwrap();

        assert_eq!(
            conn.rx.recv().await,
            Some(ServerFrame::ResyncRequired {
                slice: slice.clone()
            })
        );
        assert!(matches!(
            conn.rx.recv().await,
            Some(ServerFrame::SnapshotBegin { cursor: 3, .. })
        ));
        let mut rows_seen = 0;
        loop {
            match conn.rx.recv().await {
                Some(ServerFrame::SnapshotChunk { rows, .. }) => rows_seen += rows.len(),
                Some(ServerFrame::SnapshotEnd { cursor: 3, .. }) => break,
                other => panic!("unexpected frame during live resync: {other:?}"),
            }
        }
        assert_eq!(rows_seen, 3);
        // A forced resync ends with `CaughtUp` too, at the snapshot's cursor.
        assert_eq!(
            conn.rx.recv().await,
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 3
            })
        );
        let m = hub.metrics();
        assert_eq!(m.resyncs_triggered_total, 1);
        assert_eq!(m.snapshots_served_total, 1);

        // Unsubscribe stops future live delivery.
        hub.unsubscribe("c1", std::slice::from_ref(&slice));
        // Drain any remaining txs already queued from the post-resync tail retry.
        while conn.rx.try_recv().is_ok() {}

        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t4".into(),
                row: make_row("t4"),
            }],
        );
        hub.pump_once().await.unwrap();
        assert!(conn.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn slice_subscribers_index_stays_clean_across_lifecycle() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                client_queue_capacity: 2,
                ..HubConfig::default()
            },
        ));
        let s1 = SliceId::new("workspace:s1");
        let s2 = SliceId::new("workspace:s2");

        let assert_index_consistent = |hub: &AsyncSyncHub| {
            let state = hub.state.read().unwrap();
            // Every indexed (slice, cid) must match an active client subscribed to `slice`,
            // and no empty sets may linger in `slice_subscribers`.
            let mut expected: HashMap<SliceId, HashSet<Arc<str>>> = HashMap::new();
            for (cid, handle) in &state.clients {
                for slice in &handle.subscribed {
                    expected
                        .entry(slice.clone())
                        .or_default()
                        .insert(Arc::clone(cid));
                }
            }
            for subs in state.slice_subscribers.values() {
                assert!(!subs.is_empty(), "empty subscriber set leaked in index");
            }
            assert_eq!(state.slice_subscribers, expected);
        };

        // 1. Connect + subscribe multiple clients across s1 and s2.
        let mut c1 = hub.connect_client_raw("c1", vec![s1.clone(), s2.clone()], u64::MAX, PROTOCOL_VERSION);
        let mut c2 = hub.connect_client_raw("c2", vec![s1.clone(), s2.clone()], u64::MAX, PROTOCOL_VERSION);
        let _c3_slow = hub.connect_client_raw("c3", vec![s1.clone()], u64::MAX, PROTOCOL_VERSION);
        let _ = c1.rx.recv().await;
        let _ = c2.rx.recv().await;

        hub.subscribe(
            "c1",
            vec![
                SliceSubscription::new(s1.clone(), Some(0)),
                SliceSubscription::new(s2.clone(), Some(0)),
            ],
        )
        .await;
        hub.subscribe(
            "c2",
            vec![
                SliceSubscription::new(s1.clone(), Some(0)),
                SliceSubscription::new(s2.clone(), Some(0)),
            ],
        )
        .await;
        hub.subscribe(
            "c3",
            vec![SliceSubscription::new(s1.clone(), Some(0))],
        )
        .await;
        // Drain the `CaughtUp` for each of c1's and c2's two slices; c3 stays undrained.
        for conn in [&mut c1, &mut c2] {
            for _ in 0..2 {
                assert!(matches!(
                    conn.rx.recv().await,
                    Some(OutboundFrame::Frame(ServerFrame::CaughtUp { .. }))
                ));
            }
        }
        assert_index_consistent(&hub);
        assert_eq!(hub.metrics().active_subscriptions, 5);

        // 2. Replacing an existing client_id (`c1`) must clean its old subscriptions from the index.
        let old_c1_conn_id = c1.connection_id;
        let mut c1_new = hub.connect_client_raw("c1", vec![s1.clone(), s2.clone()], u64::MAX, PROTOCOL_VERSION);
        let _ = c1_new.rx.recv().await;
        assert_index_consistent(&hub);
        assert_eq!(hub.metrics().active_subscriptions, 3);

        // Old connection teardown must NOT kick the replacement session.
        hub.disconnect_client_connection("c1", old_c1_conn_id);
        assert_eq!(hub.connected_client_count(), 3);
        assert_index_consistent(&hub);

        // Re-subscribe c1_new to s1.
        hub.subscribe(
            "c1",
            vec![SliceSubscription::new(s1.clone(), Some(0))],
        )
        .await;
        assert!(matches!(
            c1_new.rx.recv().await,
            Some(OutboundFrame::Frame(ServerFrame::CaughtUp { .. }))
        ));
        assert_index_consistent(&hub);

        // 3. Slow consumer eviction (`c3` never drained Ready or CaughtUp, capacity=2 -> the
        //    next tx evicts it).
        for i in 1..=2 {
            adapter.write().commit_immediate(
                s1.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
            hub.pump_once().await.unwrap();
            let _ = c1_new.rx.recv().await;
            let _ = c2.rx.recv().await;
        }
        assert_index_consistent(&hub);
        assert_eq!(hub.connected_client_count(), 2);

        // 4. Unsubscribe c2 from s2 -> s2 entry must be pruned completely.
        hub.unsubscribe("c2", std::slice::from_ref(&s2));
        assert_index_consistent(&hub);
        assert!(!hub.state.read().unwrap().slice_subscribers.contains_key(&s2));

        // 5. Revoke s1 for c1, then revoke_slice_all for s1.
        assert!(hub.revoke_slice("c1", &s1));
        assert_index_consistent(&hub);
        assert_eq!(hub.revoke_slice_all(&s1), 1);
        assert_index_consistent(&hub);
        assert!(hub.state.read().unwrap().slice_subscribers.is_empty());

        // 6. Disconnect individual & disconnect_all.
        let _c4 = hub.connect_client_raw("c4", vec![s2.clone()], u64::MAX, PROTOCOL_VERSION);
        hub.subscribe(
            "c4",
            vec![SliceSubscription::new(s2.clone(), Some(0))],
        )
        .await;
        assert_index_consistent(&hub);
        hub.disconnect_client("c4");
        assert_index_consistent(&hub);

        let _c5 = hub.connect_client_raw("c5", vec![s2.clone()], u64::MAX, PROTOCOL_VERSION);
        hub.subscribe(
            "c5",
            vec![SliceSubscription::new(s2.clone(), Some(0))],
        )
        .await;
        assert_index_consistent(&hub);
        hub.disconnect_all();
        assert_index_consistent(&hub);
        assert!(hub.state.read().unwrap().slice_subscribers.is_empty());
    }

    #[tokio::test]
    async fn zero_copy_fanout_1000_clients() {
        const SUBSCRIBERS: usize = 1_000;
        const OTHER_CLIENTS: usize = 200;
        const TX_COUNT: usize = 10;

        let adapter = SyncSourceAdapter::in_memory();
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                client_queue_capacity: 64,
                ..HubConfig::default()
            },
        ));
        let hot_slice = SliceId::new("workspace:hot");
        let cold_slice = SliceId::new("workspace:cold");

        let mut hot_conns = Vec::with_capacity(SUBSCRIBERS);
        for i in 0..SUBSCRIBERS {
            let cid = format!("hot-{i:04}");
            let mut conn = hub.connect_client_raw(cid.clone(), vec![hot_slice.clone()], u64::MAX, PROTOCOL_VERSION);
            assert!(matches!(
                conn.rx.recv().await,
                Some(OutboundFrame::Frame(ServerFrame::Ready { .. }))
            ));
            hub.subscribe(
                &cid,
                vec![SliceSubscription::new(hot_slice.clone(), Some(0))],
            )
            .await;
            assert!(matches!(
                conn.rx.recv().await,
                Some(OutboundFrame::Frame(ServerFrame::CaughtUp { .. }))
            ));
            hot_conns.push(conn);
        }

        let mut cold_conns = Vec::with_capacity(OTHER_CLIENTS);
        for i in 0..OTHER_CLIENTS {
            let cid = format!("cold-{i:04}");
            let mut conn = hub.connect_client_raw(cid.clone(), vec![cold_slice.clone()], u64::MAX, PROTOCOL_VERSION);
            assert!(matches!(
                conn.rx.recv().await,
                Some(OutboundFrame::Frame(ServerFrame::Ready { .. }))
            ));
            hub.subscribe(
                &cid,
                vec![SliceSubscription::new(cold_slice.clone(), Some(0))],
            )
            .await;
            assert!(matches!(
                conn.rx.recv().await,
                Some(OutboundFrame::Frame(ServerFrame::CaughtUp { .. }))
            ));
            cold_conns.push(conn);
        }

        let t0 = Instant::now();
        for tx_idx in 1..=TX_COUNT {
            adapter.write().commit_immediate(
                hot_slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("task-{tx_idx}"),
                    row: make_row(&format!("task-{tx_idx}")),
                }],
            );
            let pumped = hub.pump_once().await.unwrap();
            assert_eq!(pumped, 1);
        }
        let fanout_elapsed = t0.elapsed();

        // Verify every single one of the 1,000 hot subscribers got the SAME allocation
        // for every transaction, and valid JSON decoding to `ServerFrame::Tx`.
        for tx_idx in 1..=TX_COUNT {
            let mut shared: Option<Utf8Bytes> = None;
            for conn in &mut hot_conns {
                match conn.rx.try_recv() {
                    Ok(OutboundFrame::RawJson(raw)) => {
                        if let Some(ref first) = shared {
                            assert_eq!(
                                first.as_ptr(),
                                raw.as_ptr(),
                                "expected all 1,000 clients to share one allocation"
                            );
                        } else {
                            let parsed: ServerFrame = serde_json::from_str(&raw).unwrap();
                            match parsed {
                                ServerFrame::Tx(tx) => assert_eq!(tx.cursor, tx_idx as u64),
                                other => panic!("expected ServerFrame::Tx, got {other:?}"),
                            }
                            shared = Some(raw);
                        }
                    }
                    other => panic!("expected OutboundFrame::RawJson, got {other:?}"),
                }
            }
        }

        // Verify none of the 200 cold-slice clients received any hot-slice frames.
        for conn in &mut cold_conns {
            assert!(conn.rx.try_recv().is_err());
        }

        eprintln!(
            "zero-copy fan-out: {} txs x {} clients ({} frames) in {:.2} ms",
            TX_COUNT,
            SUBSCRIBERS,
            TX_COUNT * SUBSCRIBERS,
            fanout_elapsed.as_secs_f64() * 1_000.0
        );
    }

    struct CountingGateSource {
        inner: SyncSourceAdapter<InMemoryOutbox>,
        tail_calls: Arc<std::sync::atomic::AtomicUsize>,
        pause_on_call: Arc<std::sync::atomic::AtomicUsize>,
        entered_pause: Arc<Notify>,
        release_pause: Arc<Notify>,
    }

    impl AsyncChangeSource for CountingGateSource {
        fn read_changes<'a>(
            &'a self,
            slice: &'a SliceId,
            after_cursor: Cursor,
            limit: usize,
        ) -> warpsync_protocol::BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
            self.inner.read_changes(slice, after_cursor, limit)
        }

        fn read_snapshot<'a>(
            &'a self,
            slice: &'a SliceId,
        ) -> warpsync_protocol::BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
            self.inner.read_snapshot(slice)
        }

        fn tail_committed<'a>(
            &'a self,
            after_watermark: Cursor,
            limit: usize,
        ) -> warpsync_protocol::BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
            let call_num = self.tail_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let pause_target = self.pause_on_call.load(Ordering::SeqCst);
            let res = warpsync_protocol::ChangeSource::tail_committed(
                &*self.inner.read(),
                after_watermark,
                limit,
            );
            let entered = Arc::clone(&self.entered_pause);
            let release = Arc::clone(&self.release_pause);
            Box::pin(async move {
                if pause_target == call_num {
                    entered.notify_one();
                    release.notified().await;
                }
                res
            })
        }
    }

    #[tokio::test]
    async fn tailer_and_drain_skip_redundant_empty_poll_and_catch_concurrent_wakeup() {
        let adapter = SyncSourceAdapter::in_memory();
        let tail_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pause_on_call = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let entered_pause = Arc::new(Notify::new());
        let release_pause = Arc::new(Notify::new());

        let source = Arc::new(CountingGateSource {
            inner: adapter.clone(),
            tail_calls: Arc::clone(&tail_calls),
            pause_on_call: Arc::clone(&pause_on_call),
            entered_pause: Arc::clone(&entered_pause),
            release_pause: Arc::clone(&release_pause),
        });

        let hub = Arc::new(AsyncSyncHub::new(
            source,
            HubConfig {
                fallback_poll_interval: Duration::from_secs(60),
                tail_batch_limit: 4,
                ..HubConfig::default()
            },
        ));
        let slice = SliceId::new("workspace:ws1");

        // 1. Verify `drain_locked` (invoked by `subscribe`) skips redundant trailing empty poll.
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: make_row("t1"),
            }],
        );
        let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
        assert!(matches!(conn.rx.recv().await, Some(ServerFrame::Ready { .. })));
        hub.subscribe(
            "c1",
            vec![SliceSubscription::new(slice.clone(), Some(0))],
        )
        .await;
        assert!(matches!(
            conn.rx.recv().await,
            Some(ServerFrame::Tx(tx)) if tx.cursor == 1
        ));
        // The backlog is followed by `CaughtUp` at the hub's watermark.
        assert_eq!(
            conn.rx.recv().await,
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 1
            })
        );
        assert_eq!(
            tail_calls.load(Ordering::SeqCst),
            1,
            "drain_locked should not issue a redundant trailing empty poll"
        );

        // 2. Spawn tailer and let its initial startup poll settle.
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tailer = Arc::clone(&hub).spawn_tailer(shutdown_rx);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let baseline = tail_calls.load(Ordering::SeqCst);
        assert_eq!(baseline, 2);

        // Single commit + wakeup -> exactly 1 tail_committed call (no trailing empty poll).
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t2".into(),
                row: make_row("t2"),
            }],
        );
        hub.notify_wakeup();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), conn.rx.recv()).await,
            Ok(Some(ServerFrame::Tx(tx))) if tx.cursor == 2
        ));
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            tail_calls.load(Ordering::SeqCst),
            baseline + 1,
            "single tx wakeup must perform exactly 1 tail_committed call"
        );

        // 5 commits (> tail_batch_limit=4) -> exactly 2 calls (4 + 1), NOT 3.
        let before_burst = tail_calls.load(Ordering::SeqCst);
        for i in 3..=7 {
            adapter.write().commit_immediate(
                slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
        }
        hub.notify_wakeup();
        for expected_cursor in 3..=7 {
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), conn.rx.recv()).await,
                Ok(Some(ServerFrame::Tx(tx))) if tx.cursor == expected_cursor
            ));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            tail_calls.load(Ordering::SeqCst),
            before_burst + 2,
            "5-tx burst with batch limit 4 must perform exactly 2 tail_committed calls"
        );

        // 3. Concurrent wakeup arriving WHILE `tail_committed` is in flight must NEVER be lost.
        let next_call = tail_calls.load(Ordering::SeqCst) + 1;
        pause_on_call.store(next_call, Ordering::SeqCst);

        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t8".into(),
                row: make_row("t8"),
            }],
        );
        hub.notify_wakeup();

        // Wait until tailer has already snapshotted tx8 and is paused mid-pump.
        tokio::time::timeout(Duration::from_secs(1), entered_pause.notified())
            .await
            .expect("tailer entered paused tail_committed call");

        // Commit tx9 and fire wakeup BEFORE the in-flight pump finishes.
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t9".into(),
                row: make_row("t9"),
            }],
        );
        hub.notify_wakeup();
        release_pause.notify_one();

        // Both tx8 and tx9 must arrive immediately (well under the 60s fallback poll interval).
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(500), conn.rx.recv()).await,
            Ok(Some(ServerFrame::Tx(tx))) if tx.cursor == 8
        ));
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(500), conn.rx.recv()).await,
            Ok(Some(ServerFrame::Tx(tx))) if tx.cursor == 9
        ));

        let _ = shutdown_tx.send(true);
        tailer.await.unwrap();
    }

    #[test]
    fn all_slices_granted_single_lock_fast_path_and_mask() {
        let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
        let hub = AsyncSyncHub::new(Arc::new(adapter), HubConfig::default());
        let ws1 = SliceId::new("workspace:ws1");
        let ws2 = SliceId::new("workspace:ws2");
        let ws3 = SliceId::new("workspace:ws3");

        let _conn = hub.connect_client("c1", vec![ws1.clone(), ws2.clone()], u64::MAX);

        // Empty slice list -> None (all granted).
        assert_eq!(hub.all_slices_granted("c1", &[]), None);
        assert_eq!(hub.all_slices_granted("unknown", &[]), None);

        // All granted -> None (zero-alloc fast path).
        let all_ok = vec![
            SliceSubscription::new(ws1.clone(), None),
            SliceSubscription::new(ws2.clone(), Some(5)),
        ];
        assert_eq!(hub.all_slices_granted("c1", &all_ok), None);

        // Partial grant -> Some(mask) matching exact positions.
        let mixed = vec![
            SliceSubscription::new(ws1.clone(), None),
            SliceSubscription::new(ws3.clone(), None),
            SliceSubscription::new(ws2.clone(), None),
            SliceSubscription::new(ws3.clone(), Some(1)),
        ];
        assert_eq!(
            hub.all_slices_granted("c1", &mixed),
            Some(vec![true, false, true, false])
        );

        // Unknown client -> all false mask.
        assert_eq!(
            hub.all_slices_granted("unknown", &all_ok),
            Some(vec![false, false])
        );
    }

    #[tokio::test]
    async fn slow_read_changes_in_subscribe_does_not_block_live_pump_or_other_clients() {
        use std::sync::atomic::AtomicBool;

        struct SlowReadChangesSource {
            inner: SyncSourceAdapter<InMemoryOutbox>,
            entered_read: Arc<Notify>,
            release_read: Arc<Notify>,
            blocked_once: AtomicBool,
        }

        impl AsyncChangeSource for SlowReadChangesSource {
            fn read_changes<'a>(
                &'a self,
                slice: &'a SliceId,
                after_cursor: Cursor,
                limit: usize,
            ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
                Box::pin(async move {
                    if !self.blocked_once.swap(true, Ordering::SeqCst) {
                        self.entered_read.notify_one();
                        self.release_read.notified().await;
                    }
                    self.inner.read_changes(slice, after_cursor, limit).await
                })
            }

            fn read_snapshot<'a>(
                &'a self,
                slice: &'a SliceId,
            ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
                self.inner.read_snapshot(slice)
            }

            fn tail_committed<'a>(
                &'a self,
                after_watermark: Cursor,
                limit: usize,
            ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
                self.inner.tail_committed(after_watermark, limit)
            }
        }

        let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
        let entered_read = Arc::new(Notify::new());
        let release_read = Arc::new(Notify::new());
        let source = Arc::new(SlowReadChangesSource {
            inner: adapter.clone(),
            entered_read: Arc::clone(&entered_read),
            release_read: Arc::clone(&release_read),
            blocked_once: AtomicBool::new(false),
        });

        let hub = Arc::new(AsyncSyncHub::new(
            source,
            HubConfig {
                ring_capacity: 2,
                ..HubConfig::default()
            },
        ));
        let slice = SliceId::new("workspace:ws1");

        // Commit 4 txs and pump so ring_capacity=2 evicts cursors 1..2 (forcing DB read_changes
        // for a client reconnecting at cursor 1).
        for i in 1..=4 {
            adapter.write().commit_immediate(
                slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row(&format!("t{i}")),
                }],
            );
        }
        hub.pump_once().await.unwrap();

        let mut live_conn = hub.connect_client("live", vec![slice.clone()], u64::MAX);
        assert!(matches!(live_conn.rx.recv().await, Some(ServerFrame::Ready { .. })));
        hub.subscribe("live", vec![SliceSubscription::new(slice.clone(), Some(4))])
            .await;
        assert_eq!(
            live_conn.rx.recv().await,
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 4,
            })
        );

        let mut slow_reconn = hub.connect_client("reconn", vec![slice.clone()], u64::MAX);
        assert!(matches!(
            slow_reconn.rx.recv().await,
            Some(ServerFrame::Ready { .. })
        ));

        let hub_clone = Arc::clone(&hub);
        let slice_clone = slice.clone();
        let reconn_task = tokio::spawn(async move {
            hub_clone
                .subscribe("reconn", vec![SliceSubscription::new(slice_clone, Some(1))])
                .await;
        });

        // Wait until `reconn` is blocked inside `read_changes_published`.
        tokio::time::timeout(Duration::from_secs(1), entered_read.notified())
            .await
            .expect("expected reconn to enter read_changes");

        // While `reconn` is still waiting on Postgres, commit tx 5 and pump live!
        // If `pump_lock` were held across `read_changes`, this would deadlock/time out.
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t5".into(),
                row: make_row("t5"),
            }],
        );
        let pumped = tokio::time::timeout(Duration::from_secs(1), hub.pump_once())
            .await
            .expect("pump_once must not be blocked by concurrent subscribe read_changes")
            .unwrap();
        assert_eq!(pumped, 1);
        assert!(matches!(
            live_conn.rx.recv().await,
            Some(ServerFrame::Tx(tx)) if tx.cursor == 5
        ));

        // Release `reconn`'s DB read: it must receive 2, 3, 4, AND 5 in strict order without gaps,
        // followed by `CaughtUp` at cursor 5.
        release_read.notify_one();
        reconn_task.await.unwrap();

        for expected in 2..=5 {
            match tokio::time::timeout(Duration::from_secs(1), slow_reconn.rx.recv()).await {
                Ok(Some(ServerFrame::Tx(tx))) => assert_eq!(tx.cursor, expected),
                other => panic!("expected Tx({expected}), got {other:?}"),
            }
        }
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), slow_reconn.rx.recv())
                .await
                .unwrap(),
            Some(ServerFrame::CaughtUp {
                slice: slice.clone(),
                cursor: 5,
            })
        );
    }

    /// Counts the queries a subscribe costs, and answers `unchanged_slices` like Postgres does.
    struct CountingSource {
        inner: SyncSourceAdapter<InMemoryOutbox>,
        per_slice_reads: std::sync::atomic::AtomicUsize,
        batched_checks: std::sync::atomic::AtomicUsize,
    }

    impl CountingSource {
        fn new(inner: SyncSourceAdapter<InMemoryOutbox>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                per_slice_reads: Default::default(),
                batched_checks: Default::default(),
            })
        }

        fn queries(&self) -> (usize, usize) {
            (
                self.per_slice_reads.load(Ordering::SeqCst),
                self.batched_checks.load(Ordering::SeqCst),
            )
        }
    }

    impl AsyncChangeSource for CountingSource {
        fn read_changes<'a>(
            &'a self,
            slice: &'a SliceId,
            after_cursor: Cursor,
            limit: usize,
        ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
            self.per_slice_reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read_changes(slice, after_cursor, limit)
        }

        fn unchanged_slices<'a>(
            &'a self,
            positions: &'a [(SliceId, Cursor)],
        ) -> BoxFuture<'a, Result<BTreeSet<SliceId>, SourceError>> {
            self.batched_checks.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let mut unchanged = BTreeSet::new();
                for (slice, cursor) in positions {
                    let changes = self.inner.read_changes(slice, *cursor, 1).await;
                    if changes.is_ok_and(|txs| txs.is_empty()) {
                        unchanged.insert(slice.clone());
                    }
                }
                Ok(unchanged)
            })
        }

        fn read_snapshot<'a>(
            &'a self,
            slice: &'a SliceId,
        ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>> {
            self.inner.read_snapshot(slice)
        }

        fn tail_committed<'a>(
            &'a self,
            after_watermark: Cursor,
            limit: usize,
        ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>> {
            self.inner.tail_committed(after_watermark, limit)
        }
    }

    fn commit_row(adapter: &SyncSourceAdapter<InMemoryOutbox>, slice: &SliceId, id: &str) {
        adapter.write().commit_immediate(
            slice.clone(),
            None,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: id.into(),
                row: make_row(id),
            }],
        );
    }

    /// Subscribes `client_id` while reading its frames, up to and including `CaughtUp`.
    async fn subscribe_and_read(
        hub: &AsyncSyncHub,
        conn: &mut ClientConnection,
        slice: &SliceId,
        cursor: Cursor,
    ) -> Vec<Cursor> {
        let subscribing = hub.subscribe(
            &conn.client_id,
            vec![SliceSubscription::new(slice.clone(), Some(cursor))],
        );
        let reading = async {
            let mut cursors = Vec::new();
            loop {
                match conn.rx.recv().await {
                    Some(ServerFrame::Tx(tx)) => cursors.push(tx.cursor),
                    Some(ServerFrame::CaughtUp { .. }) => return cursors,
                    Some(ServerFrame::Ready { .. }) => {}
                    other => panic!("unexpected frame during catch-up: {other:?}"),
                }
            }
        };
        tokio::join!(subscribing, reading).1
    }

    #[tokio::test]
    async fn a_backlog_larger_than_the_client_queue_does_not_disconnect_the_client() {
        const BACKLOG: u64 = 600;
        let slice = SliceId::new("workspace:ws1");
        // Once from memory, and once from the source because only one transaction is remembered.
        for ring_capacity in [1024, 1] {
            let adapter = SyncSourceAdapter::in_memory();
            let hub = AsyncSyncHub::new(
                Arc::new(adapter.clone()),
                HubConfig {
                    ring_capacity,
                    client_queue_capacity: 16,
                    ..HubConfig::default()
                },
            );
            for i in 1..=BACKLOG {
                commit_row(&adapter, &slice, &format!("t{i}"));
            }
            let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
            let got = tokio::time::timeout(
                Duration::from_secs(5),
                subscribe_and_read(&hub, &mut conn, &slice, 0),
            )
            .await
            .expect("catch-up must finish");
            assert_eq!(got, (1..=BACKLOG).collect::<Vec<_>>());

            commit_row(&adapter, &slice, "live");
            hub.pump_once().await.unwrap();
            assert!(matches!(
                conn.rx.recv().await,
                Some(ServerFrame::Tx(tx)) if tx.cursor == BACKLOG + 1
            ));
            assert_eq!(hub.metrics().slow_consumers_evicted_total, 0);
        }
    }

    #[tokio::test]
    async fn resuming_many_slices_costs_one_query_and_none_when_memory_knows() {
        const SLICES: usize = 40;
        let adapter = SyncSourceAdapter::in_memory();
        let slices: Vec<SliceId> = (0..SLICES)
            .map(|i| SliceId::new(format!("workspace:ws{i}")))
            .collect();
        for slice in &slices {
            commit_row(&adapter, slice, "old");
        }
        let old_watermark = SLICES as Cursor;
        // One slice changes while the client is away, then the server restarts.
        commit_row(&adapter, &slices[3], "missed");
        let source = CountingSource::new(adapter.clone());
        let hub = AsyncSyncHub::new(source.clone(), HubConfig::default());
        hub.set_initial_watermark(old_watermark + 1);

        let resume = |cursor: Cursor| {
            slices
                .iter()
                .map(|slice| SliceSubscription::new(slice.clone(), Some(cursor)))
                .collect::<Vec<_>>()
        };
        let mut conn = hub.connect_client("c1", slices.clone(), u64::MAX);
        hub.subscribe("c1", resume(old_watermark)).await;
        assert_eq!(source.queries(), (1, 1), "one batch, then the slice that changed");

        let mut caught_up = 0;
        let mut missed = Vec::new();
        while let Ok(frame) = conn.rx.try_recv() {
            match frame {
                ServerFrame::CaughtUp { cursor, .. } => {
                    assert_eq!(cursor, old_watermark + 1);
                    caught_up += 1;
                }
                ServerFrame::Tx(tx) => missed.push(tx.slice),
                ServerFrame::Ready { .. } => {}
                other => panic!("unexpected frame: {other:?}"),
            }
        }
        assert_eq!(caught_up, SLICES);
        assert_eq!(missed, vec![slices[3].clone()]);

        // Reconnecting from the `CaughtUp` cursor needs no query at all.
        let _conn = hub.connect_client("c1", slices.clone(), u64::MAX);
        hub.subscribe("c1", resume(old_watermark + 1)).await;
        assert_eq!(source.queries(), (1, 1));
        assert_eq!(hub.metrics().active_subscriptions, SLICES);
    }

    #[tokio::test]
    async fn history_stays_inside_its_byte_budget_without_subscribers() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig {
                ring_max_bytes: 20_000,
                ..HubConfig::default()
            },
        );
        for i in 0..2_000 {
            commit_row(&adapter, &SliceId::new(format!("workspace:ws{i}")), "t");
        }
        while hub.pump_once().await.unwrap() > 0 {}
        let metrics = hub.metrics();
        assert_eq!(metrics.watermark, 2_000);
        assert!(metrics.ring_bytes <= 20_000);
        assert!((50..200).contains(&metrics.ring_entries), "{}", metrics.ring_entries);

        // A slice whose transaction was dropped still catches up, from the source.
        let slice = SliceId::new("workspace:ws0");
        let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
        assert_eq!(subscribe_and_read(&hub, &mut conn, &slice, 0).await, vec![1]);
    }

    #[tokio::test]
    async fn protocol_1_clients_are_served_without_caught_up() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = AsyncSyncHub::new(Arc::new(adapter.clone()), HubConfig::default());
        let slice = SliceId::new("workspace:ws1");
        commit_row(&adapter, &slice, "t1");

        let mut conn = hub.connect_client_raw("old", vec![slice.clone()], u64::MAX, 1);
        hub.subscribe("old", vec![SliceSubscription::new(slice.clone(), None)])
            .await;
        commit_row(&adapter, &slice, "t2");
        hub.pump_once().await.unwrap();

        let mut kinds = Vec::new();
        while let Ok(frame) = conn.rx.try_recv() {
            let frame = match frame {
                OutboundFrame::Frame(frame) => frame,
                OutboundFrame::RawJson(json) | OutboundFrame::Snapshot(json, _) => {
                    deserialize_server_frame(&json).unwrap()
                }
                OutboundFrame::Binary(_) => panic!("unexpected binary frame"),
            };
            kinds.push(match frame {
                ServerFrame::Ready { .. } => "ready",
                ServerFrame::SnapshotBegin { .. } => "begin",
                ServerFrame::SnapshotChunk { .. } => "chunk",
                ServerFrame::SnapshotEnd { .. } => "end",
                ServerFrame::Tx(_) => "tx",
                other => panic!("protocol 1 has no {other:?}"),
            });
        }
        assert_eq!(kinds, ["ready", "begin", "chunk", "end", "tx"]);
    }

    /// A hub over `rows` tasks in `slice`, whose snapshot parts hold two rows each.
    fn hub_with_parts(
        slice: &SliceId,
        rows: usize,
        config: HubConfig,
    ) -> (SyncSourceAdapter<InMemoryOutbox>, AsyncSyncHub) {
        let adapter = SyncSourceAdapter::new(InMemoryOutbox::new().with_snapshot_part_rows(2));
        for i in 1..=rows {
            commit_row(&adapter, slice, &format!("t{i}"));
        }
        let hub = AsyncSyncHub::new(Arc::new(adapter.clone()), config);
        (adapter, hub)
    }

    fn queued_frames(conn: &mut RawClientConnection) -> Vec<ServerFrame> {
        std::iter::from_fn(|| conn.rx.try_recv().ok())
            .map(|frame| match frame {
                OutboundFrame::Frame(frame) => frame,
                OutboundFrame::RawJson(json) | OutboundFrame::Snapshot(json, _) => {
                    deserialize_server_frame(&json).unwrap()
                }
                OutboundFrame::Binary(_) => panic!("unexpected binary frame"),
            })
            .collect()
    }

    /// The row ids of a snapshot, with `|` where a part ended.
    fn snapshot_outline(frames: &[ServerFrame]) -> Vec<String> {
        let mut outline = Vec::new();
        for frame in frames {
            match frame {
                ServerFrame::SnapshotBegin { resumed, .. } => {
                    outline.push(if *resumed { "resumed" } else { "begin" }.into());
                }
                ServerFrame::SnapshotChunk { rows, .. } => {
                    outline.extend(rows.iter().map(|(id, _)| id.clone()));
                }
                ServerFrame::SnapshotPart { .. } => outline.push("|".into()),
                ServerFrame::SnapshotEnd { .. } => outline.push("end".into()),
                ServerFrame::Ready { .. } | ServerFrame::CaughtUp { .. } => {}
                other => panic!("unexpected frame during a snapshot: {other:?}"),
            }
        }
        outline
    }

    #[tokio::test]
    async fn a_large_snapshot_comes_in_parts_and_continues_from_the_last_one_stored() {
        let slice = SliceId::new("workspace:ws1");
        let (_, hub) = hub_with_parts(&slice, 5, HubConfig::default());

        let mut conn = hub.connect_client_raw("c1", vec![slice.clone()], u64::MAX, 3);
        hub.subscribe("c1", vec![SliceSubscription::new(slice.clone(), None)])
            .await;
        let frames = queued_frames(&mut conn);
        assert_eq!(
            snapshot_outline(&frames),
            ["begin", "t1", "t2", "|", "t3", "t4", "|", "t5", "end"]
        );
        let position = frames
            .iter()
            .find_map(|frame| match frame {
                ServerFrame::SnapshotPart { position, .. } => Some(position.clone()),
                _ => None,
            })
            .unwrap();

        let mut conn = hub.connect_client_raw("c1", vec![slice.clone()], u64::MAX, 3);
        let resuming =
            SliceSubscription::new(slice.clone(), None).with_snapshot_position(Some(position));
        hub.subscribe("c1", vec![resuming]).await;
        let frames = queued_frames(&mut conn);
        assert_eq!(snapshot_outline(&frames), ["resumed", "t3", "t4", "|", "t5", "end"]);
        assert!(matches!(frames.last(), Some(ServerFrame::CaughtUp { .. })));
    }

    #[tokio::test]
    async fn protocol_2_clients_get_the_parts_as_one_snapshot() {
        let slice = SliceId::new("workspace:ws1");
        let (_, hub) = hub_with_parts(&slice, 5, HubConfig::default());
        let mut conn = hub.connect_client_raw("old", vec![slice.clone()], u64::MAX, 2);
        hub.subscribe("old", vec![SliceSubscription::new(slice.clone(), None)])
            .await;
        assert_eq!(
            snapshot_outline(&queued_frames(&mut conn)),
            ["begin", "t1", "t2", "t3", "t4", "t5", "end"]
        );
    }

    #[tokio::test]
    async fn a_slow_client_holds_only_a_window_of_the_snapshot_in_memory() {
        let slice = SliceId::new("workspace:ws1");
        let (_, hub) = hub_with_parts(&slice, 200, HubConfig::default());
        let mut conn = hub.connect_client_raw("c1", vec![slice.clone()], u64::MAX, 2);
        let subscribing = hub.subscribe("c1", vec![SliceSubscription::new(slice.clone(), None)]);
        let reading = async {
            let mut frames = 0;
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
                assert!(conn.rx.len() <= SNAPSHOT_WINDOW_FRAMES + 2, "{}", conn.rx.len());
                frames += 1;
                let frame = conn.rx.recv().await.unwrap();
                if matches!(frame, OutboundFrame::Frame(ServerFrame::CaughtUp { .. })) {
                    return frames;
                }
            }
        };
        // Ready, Begin, 100 chunks, End and CaughtUp.
        assert_eq!(tokio::join!(subscribing, reading).1, 104);
    }

    #[tokio::test]
    async fn a_revoked_slice_gets_no_further_snapshot_parts() {
        let slice = SliceId::new("workspace:ws1");
        let config = HubConfig {
            client_queue_capacity: 3,
            ..HubConfig::default()
        };
        let (_, hub) = hub_with_parts(&slice, 100, config);
        let mut conn = hub.connect_client_raw("c1", vec![slice.clone()], u64::MAX, 3);
        let subscribing = hub.subscribe("c1", vec![SliceSubscription::new(slice.clone(), None)]);
        let reading = async {
            for _ in 0..6 {
                conn.rx.recv().await.unwrap();
            }
            hub.revoke_slice("c1", &slice);
            // At most the part under way and the queue still arrive.
            let mut rest = 0;
            while let Ok(Some(_)) =
                tokio::time::timeout(Duration::from_millis(50), conn.rx.recv()).await
            {
                rest += 1;
            }
            rest
        };
        let rest = tokio::join!(subscribing, reading).1;
        assert!(rest <= 6, "{rest} frames after the revocation");
    }

    #[tokio::test]
    async fn a_resync_too_large_to_queue_disconnects_so_the_client_can_stream_it() {
        let slice = SliceId::new("workspace:ws1");
        let config = HubConfig {
            client_queue_capacity: 8,
            ..HubConfig::default()
        };
        let (adapter, hub) = hub_with_parts(&slice, 100, config);
        let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
        hub.set_initial_watermark(0);
        let (_, _) = tokio::join!(
            hub.subscribe("c1", vec![SliceSubscription::new(slice.clone(), Some(100))]),
            async {
                while !matches!(conn.rx.recv().await, Some(ServerFrame::CaughtUp { .. })) {}
            }
        );
        for i in 101..=110 {
            commit_row(&adapter, &slice, &format!("t{i}"));
        }
        adapter.write().prune_before(108);
        hub.pump_once().await.unwrap();
        assert_eq!(hub.connected_client_count(), 0);

        // Reconnecting with the old cursor streams the whole snapshot.
        let mut conn = hub.connect_client("c1", vec![slice.clone()], u64::MAX);
        let reading = async {
            let mut rows = 0;
            loop {
                match conn.rx.recv().await.expect("the client stays connected") {
                    ServerFrame::SnapshotChunk { rows: chunk, .. } => rows += chunk.len(),
                    ServerFrame::CaughtUp { .. } => return rows,
                    _ => {}
                }
            }
        };
        let resume = vec![SliceSubscription::new(slice.clone(), Some(100))];
        assert_eq!(tokio::join!(hub.subscribe("c1", resume), reading).1, 110);
    }

    #[test]
    fn snapshot_chunks_end_at_the_row_or_byte_limit() {
        let rows = |sizes: &[usize]| -> Vec<(String, String)> {
            sizes.iter().map(|&n| (String::new(), "x".repeat(n))).collect()
        };
        let split = |sizes: &[usize]| -> Vec<usize> {
            split_rows(&rows(sizes), 3, 100).map(<[_]>::len).collect()
        };
        assert_eq!(split(&[]), Vec::<usize>::new());
        assert_eq!(split(&[1, 1, 1, 1]), [3, 1]);
        assert_eq!(split(&[60, 60, 1, 500, 1]), [2, 2, 1]);
    }

    #[tokio::test]
    async fn subject_clients_index_stays_clean_across_lifecycle_and_revocations() {
        let adapter = SyncSourceAdapter::in_memory();
        let hub = Arc::new(AsyncSyncHub::new(
            Arc::new(adapter.clone()),
            HubConfig::default(),
        ));
        let s1 = SliceId::new("workspace:s1");
        let s2 = SliceId::new("workspace:s2");

        let assert_subject_index_consistent = |hub: &AsyncSyncHub| {
            let state = hub.state.read().unwrap();
            let mut expected: HashMap<Arc<str>, HashSet<Arc<str>>> = HashMap::new();
            for (cid, handle) in &state.clients {
                if let Some(ref subject) = handle.subject {
                    expected
                        .entry(Arc::clone(subject))
                        .or_default()
                        .insert(Arc::clone(cid));
                }
            }
            for cids in state.subject_clients.values() {
                assert!(!cids.is_empty(), "empty client set leaked in subject_clients");
            }
            assert_eq!(state.subject_clients, expected);
        };

        // Two concurrent connections for alice, one for bob.
        let mut a1 = hub.connect_client_with_subject(
            "a1",
            "alice",
            vec![s1.clone(), s2.clone()],
            u64::MAX,
        );
        let mut a2 = hub.connect_client_with_subject(
            "a2",
            "alice",
            vec![s1.clone(), s2.clone()],
            u64::MAX,
        );
        let mut b1 = hub.connect_client_with_subject(
            "b1",
            "bob",
            vec![s1.clone(), s2.clone()],
            u64::MAX,
        );
        for conn in [&mut a1, &mut a2, &mut b1] {
            assert!(matches!(conn.rx.recv().await, Some(ServerFrame::Ready { .. })));
        }
        assert_subject_index_consistent(&hub);

        // Reconnect `a2` under a different subject (`charlie`), then back to `alice`.
        let old_a2_conn_id = a2.connection_id;
        let mut a2_charlie = hub.connect_client_with_subject(
            "a2",
            "charlie",
            vec![s1.clone()],
            u64::MAX,
        );
        assert!(matches!(
            a2_charlie.rx.recv().await,
            Some(ServerFrame::Ready { .. })
        ));
        assert_subject_index_consistent(&hub);
        // Old connection teardown must not disturb the replacement session.
        hub.disconnect_client_connection("a2", old_a2_conn_id);
        assert_eq!(hub.connected_client_count(), 3);
        assert_subject_index_consistent(&hub);

        let mut a2 = hub.connect_client_with_subject(
            "a2",
            "alice",
            vec![s1.clone(), s2.clone()],
            u64::MAX,
        );
        assert!(matches!(a2.rx.recv().await, Some(ServerFrame::Ready { .. })));
        assert_subject_index_consistent(&hub);
        assert!(!hub.state.read().unwrap().subject_clients.contains_key("charlie"));

        // Subscribe all three to s1 and s2.
        for cid in ["a1", "a2", "b1"] {
            hub.subscribe(
                cid,
                vec![
                    SliceSubscription::new(s1.clone(), Some(0)),
                    SliceSubscription::new(s2.clone(), Some(0)),
                ],
            )
            .await;
        }
        for conn in [&mut a1, &mut a2, &mut b1] {
            for _ in 0..2 {
                assert!(matches!(
                    conn.rx.recv().await,
                    Some(ServerFrame::CaughtUp { .. })
                ));
            }
        }

        // 1. revoke_slice_for_subject("alice", &s1) revokes ONLY a1 and a2 on s1, leaving b1 untouched.
        assert_eq!(hub.revoke_slice_for_subject("alice", &s1), 2);
        assert_eq!(a1.rx.recv().await, Some(ServerFrame::SliceRevoked { slice: s1.clone() }));
        assert_eq!(a2.rx.recv().await, Some(ServerFrame::SliceRevoked { slice: s1.clone() }));
        assert!(!hub.is_slice_granted("a1", &s1));
        assert!(!hub.is_slice_granted("a2", &s1));
        assert!(hub.is_slice_granted("b1", &s1));
        assert_subject_index_consistent(&hub);

        // Live Tx on s1 goes only to bob.
        commit_row(&adapter, &s1, "t1");
        hub.pump_once().await.unwrap();
        assert!(matches!(b1.rx.recv().await, Some(ServerFrame::Tx(_))));
        assert!(a1.rx.try_recv().is_err());
        assert!(a2.rx.try_recv().is_err());

        // 2. revoke_subject("alice") revokes remaining subscribed slice (s2), sends terminal
        //    session_revoked Error, and closes both alice connections while leaving bob intact.
        assert_eq!(hub.revoke_subject("alice"), 2);
        for conn in [&mut a1, &mut a2] {
            assert_eq!(
                conn.rx.recv().await,
                Some(ServerFrame::SliceRevoked { slice: s2.clone() })
            );
            assert!(matches!(
                conn.rx.recv().await,
                Some(ServerFrame::Error { ref code, .. }) if code == "session_revoked"
            ));
            assert!(conn.rx.recv().await.is_none(), "alice channel must close");
        }
        assert_eq!(hub.connected_client_count(), 1);
        assert_subject_index_consistent(&hub);

        // Bob stays connected and still receives live updates on s1.
        commit_row(&adapter, &s1, "t2");
        hub.pump_once().await.unwrap();
        assert!(matches!(b1.rx.recv().await, Some(ServerFrame::Tx(_))));

        // 3. revoke_client("b1") closes bob cleanly with session_revoked.
        assert!(hub.revoke_client("b1"));
        assert!(!hub.revoke_client("b1"));
        assert_eq!(b1.rx.recv().await, Some(ServerFrame::SliceRevoked { slice: s1.clone() }));
        assert_eq!(b1.rx.recv().await, Some(ServerFrame::SliceRevoked { slice: s2.clone() }));
        assert!(matches!(
            b1.rx.recv().await,
            Some(ServerFrame::Error { ref code, .. }) if code == "session_revoked"
        ));
        assert!(b1.rx.recv().await.is_none());
        assert_eq!(hub.connected_client_count(), 0);
        assert_subject_index_consistent(&hub);

        // 4. disconnect_all clears subject_clients too.
        let _c = hub.connect_client_with_subject("c1", "dave", vec![s1], u64::MAX);
        assert_subject_index_consistent(&hub);
        hub.disconnect_all();
        assert_subject_index_consistent(&hub);
    }
}

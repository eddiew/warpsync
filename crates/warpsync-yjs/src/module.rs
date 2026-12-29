//! [`YjsModule`] implementing [`warpsync_channels::ChannelModule`] with `yrs`.

use crate::config::YjsConfig;
use crate::store::{StoredYjsDoc, YjsStore};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify, OnceCell};
use tokio::time::Instant;
use warpsync_channels::{
    ChannelError, ChannelModule, ChannelSession, JoinAccepted, JoinContext, PeerSink,
};
use warpsync_protocol::{
    channel_frame_kind, encode_channel_frame, BoxFuture, ChannelId, ServerFrame,
};
use yrs::updates::decoder::Decode;
use yrs::updates::encoder::Encode;
use yrs::{merge_updates_v1, Doc, ReadTxn, StateVector, Transact, Update};

/// Snapshot of Yjs room gauges and cumulative counters.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct YjsMetricsSnapshot {
    pub active_rooms: usize,
    pub updates_applied_total: u64,
    pub deltas_flushed_total: u64,
    pub compactions_total: u64,
    pub mirrors_fired_total: u64,
    pub stale_generations_rejected_total: u64,
}

#[derive(Default)]
struct YjsCounters {
    updates_applied_total: AtomicU64,
    deltas_flushed_total: AtomicU64,
    compactions_total: AtomicU64,
    mirrors_fired_total: AtomicU64,
    stale_generations_rejected_total: AtomicU64,
}

struct RoomPeer {
    client_id: String,
    /// The same for every peer of a room.
    channel_id: ChannelId,
    connection_id: u64,
    subject: String,
    sink: Arc<dyn PeerSink>,
    active: Arc<AtomicBool>,
}

/// Explicit lifecycle state machine for an in-memory [`YjsRoom`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoomLifecycle {
    /// At least one peer is connected.
    Active,
    /// Zero peers connected; eligible to compact and unload after `idle_unload_secs`.
    Idle { since: Instant },
    /// Compacted and removed from `rooms`; concurrent joins/reads reload fresh from storage.
    Unloaded,
}

/// Explicit debounce state machine for `mirror_webhook_url`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MirrorState {
    Clean,
    Dirty {
        first_dirty_at: Instant,
        last_dirty_at: Instant,
    },
}

impl MirrorState {
    fn mark_dirty(&mut self, now: Instant) {
        *self = match *self {
            MirrorState::Clean => MirrorState::Dirty {
                first_dirty_at: now,
                last_dirty_at: now,
            },
            MirrorState::Dirty { first_dirty_at, .. } => MirrorState::Dirty {
                first_dirty_at,
                last_dirty_at: now,
            },
        };
    }

    fn next_deadline(&self, debounce: Duration, max_wait: Duration) -> Option<Instant> {
        match *self {
            MirrorState::Clean => None,
            MirrorState::Dirty {
                first_dirty_at,
                last_dirty_at,
            } => Some((last_dirty_at + debounce).min(first_dirty_at + max_wait)),
        }
    }

    fn is_due(&self, now: Instant, debounce: Duration, max_wait: Duration) -> bool {
        self.next_deadline(debounce, max_wait)
            .is_some_and(|due| now >= due)
    }

    fn take_dirty(&mut self) -> bool {
        let was_dirty = !matches!(self, MirrorState::Clean);
        *self = MirrorState::Clean;
        was_dirty
    }
}

/// Updates taken from a room to be written as one delta.
struct FlushBatch {
    updates: Vec<Bytes>,
    /// Writes of these updates that have already failed.
    failed_attempts: u32,
}

/// Explicit state machine for the edits a room holds in memory but has not stored yet.
///
/// A batch being written is owned by the flush, so edits that arrive meanwhile start a new one.
#[derive(Debug, Default)]
enum UnsavedEdits {
    #[default]
    None,
    /// Collecting edits until `due`, or until there are enough bytes to write early.
    Collecting {
        updates: Vec<Bytes>,
        bytes: usize,
        due: Instant,
    },
    /// The last write failed. Edits keep collecting until the next attempt at `retry_at`.
    Retrying {
        updates: Vec<Bytes>,
        failed_attempts: u32,
        retry_at: Instant,
    },
}

impl UnsavedEdits {
    fn is_none(&self) -> bool {
        matches!(self, UnsavedEdits::None)
    }

    /// Adds an edit. Returns `true` if the room's task has to reconsider when to flush.
    fn push(&mut self, update: Bytes, now: Instant, config: &YjsConfig) -> bool {
        match self {
            UnsavedEdits::None => {
                let bytes = update.len();
                let interval = Duration::from_millis(config.flush_interval_ms.max(20));
                let is_full = bytes >= config.flush_batch_bytes;
                *self = UnsavedEdits::Collecting {
                    updates: vec![update],
                    bytes,
                    due: if is_full { now } else { now + interval },
                };
                true
            }
            UnsavedEdits::Collecting {
                updates,
                bytes,
                due,
            } => {
                *bytes += update.len();
                updates.push(update);
                let is_full = *bytes >= config.flush_batch_bytes && *due > now;
                if is_full {
                    *due = now;
                }
                is_full
            }
            UnsavedEdits::Retrying { updates, .. } => {
                updates.push(update);
                false
            }
        }
    }

    fn flush_at(&self) -> Option<Instant> {
        match self {
            UnsavedEdits::None => None,
            UnsavedEdits::Collecting { due, .. } => Some(*due),
            UnsavedEdits::Retrying { retry_at, .. } => Some(*retry_at),
        }
    }

    fn take(&mut self) -> Option<FlushBatch> {
        match std::mem::take(self) {
            UnsavedEdits::None => None,
            UnsavedEdits::Collecting { updates, .. } => Some(FlushBatch {
                updates,
                failed_attempts: 0,
            }),
            UnsavedEdits::Retrying {
                updates,
                failed_attempts,
                ..
            } => Some(FlushBatch {
                updates,
                failed_attempts,
            }),
        }
    }

    /// Puts a batch back after its write failed, ahead of edits that arrived during the write.
    fn restore(&mut self, batch: FlushBatch, now: Instant) {
        let mut updates = batch.updates;
        if let Some(newer) = self.take() {
            updates.extend(newer.updates);
        }
        let failed_attempts = batch.failed_attempts + 1;
        *self = UnsavedEdits::Retrying {
            updates,
            failed_attempts,
            retry_at: now + retry_delay(failed_attempts),
        };
    }
}

/// Doubles from half a second to 30 seconds.
fn retry_delay(failed_attempts: u32) -> Duration {
    let doublings = failed_attempts.saturating_sub(1).min(6);
    (Duration::from_millis(500) * 2u32.pow(doublings)).min(Duration::from_secs(30))
}

struct RoomInner {
    doc: Doc,
    generation: String,
    peers: Vec<RoomPeer>,
    unsaved: UnsavedEdits,
    uncompacted_count: usize,
    uncompacted_bytes: usize,
    last_persisted_seq: i64,
    mirror: MirrorState,
    lifecycle: RoomLifecycle,
}

impl RoomInner {
    fn is_unloaded(&self) -> bool {
        matches!(self.lifecycle, RoomLifecycle::Unloaded)
    }

    /// Encodes an update for the room's peers, or `None` if nobody has joined.
    fn encode_for_peers(&self, kind: u8, payload: &[u8]) -> Option<Bytes> {
        let channel_id = self.peers.first()?.channel_id;
        Some(encode_channel_frame(channel_id, kind, payload))
    }

    /// Sends a reliable frame to every peer except `sender`. Returns the peers too slow for it.
    fn broadcast(&self, frame: &Bytes, sender: Option<u64>) -> Vec<Arc<dyn PeerSink>> {
        self.peers
            .iter()
            .filter(|peer| Some(peer.connection_id) != sender)
            .filter(|peer| !peer.sink.try_send_binary(frame.clone()))
            .map(|peer| Arc::clone(&peer.sink))
            .collect()
    }

    fn transition_idle_if_empty(&mut self) -> bool {
        if self.peers.is_empty() && matches!(self.lifecycle, RoomLifecycle::Active) {
            self.lifecycle = RoomLifecycle::Idle {
                since: Instant::now(),
            };
            true
        } else {
            false
        }
    }
}

struct YjsRoom {
    doc_name: String,
    inner: RwLock<RoomInner>,
    /// Serializes background delta flushes and snapshot compactions (never held on WS hot path).
    flush_lock: AsyncMutex<()>,
    flush_notify: Notify,
}

impl YjsRoom {
    fn read(&self) -> RwLockReadGuard<'_, RoomInner> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, RoomInner> {
        self.inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

type LoadingMap = HashMap<String, Arc<OnceCell<Result<Arc<YjsRoom>, String>>>>;

struct YjsModuleInner {
    config: YjsConfig,
    store: Arc<dyn YjsStore>,
    rooms: RwLock<HashMap<String, Arc<YjsRoom>>>,
    loading: AsyncMutex<LoadingMap>,
    http_client: Option<reqwest::Client>,
    counters: YjsCounters,
}

/// High-performance `yrs`-backed [`ChannelModule`] with append-only delta persistence,
/// background snapshot compaction, cache-generation negotiation, and internal HTTP endpoints.
#[derive(Clone)]
pub struct YjsModule {
    inner: Arc<YjsModuleInner>,
}

impl YjsModule {
    /// Creates a new [`YjsModule`] backed by `store`.
    pub fn new(config: YjsConfig, store: Arc<dyn YjsStore>) -> Self {
        let needs_http =
            config.seed_webhook_url.is_some() || config.mirror_webhook_url.is_some();
        let http_client = if needs_http {
            Some(
                reqwest::Client::builder()
                    .timeout(Duration::from_millis(config.webhook_timeout_ms.max(100)))
                    .build()
                    .unwrap_or_else(|_| reqwest::Client::new()),
            )
        } else {
            None
        };
        Self {
            inner: Arc::new(YjsModuleInner {
                config,
                store,
                rooms: RwLock::new(HashMap::new()),
                loading: AsyncMutex::new(HashMap::new()),
                http_client,
                counters: YjsCounters::default(),
            }),
        }
    }

    /// Returns a reference to the underlying [`YjsStore`].
    pub fn store(&self) -> &Arc<dyn YjsStore> {
        &self.inner.store
    }

    /// Returns the module's [`YjsConfig`].
    pub fn config(&self) -> &YjsConfig {
        &self.inner.config
    }

    /// Returns `true` if `channel`'s prefix before `:` is owned by this module.
    pub fn owns_channel(&self, channel: &str) -> bool {
        let prefix = channel.split_once(':').map(|(p, _)| p).unwrap_or(channel);
        self.inner.config.prefixes.iter().any(|p| p == prefix)
    }

    /// Runs schema migrations on the underlying [`YjsStore`] when `config.auto_migrate` is true.
    pub async fn migrate_if_configured(&self) -> Result<(), crate::store::YjsStoreError> {
        if self.inner.config.auto_migrate {
            self.inner.store.migrate().await?;
        }
        Ok(())
    }

    /// Returns a point-in-time metrics snapshot (zero user data).
    pub fn metrics(&self) -> YjsMetricsSnapshot {
        let active_rooms = self
            .inner
            .rooms
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len();
        YjsMetricsSnapshot {
            active_rooms,
            updates_applied_total: self
                .inner
                .counters
                .updates_applied_total
                .load(Ordering::Relaxed),
            deltas_flushed_total: self
                .inner
                .counters
                .deltas_flushed_total
                .load(Ordering::Relaxed),
            compactions_total: self
                .inner
                .counters
                .compactions_total
                .load(Ordering::Relaxed),
            mirrors_fired_total: self
                .inner
                .counters
                .mirrors_fired_total
                .load(Ordering::Relaxed),
            stale_generations_rejected_total: self
                .inner
                .counters
                .stale_generations_rejected_total
                .load(Ordering::Relaxed),
        }
    }

    /// Reads the current full Yjs v1 state and generation for `doc_name`.
    ///
    /// Reads directly from the live in-memory `yrs::Doc` if the room is currently loaded (zero DB
    /// write, zero forced unload), otherwise loads from the underlying [`YjsStore`].
    pub async fn read_state(
        &self,
        doc_name: &str,
    ) -> Result<Option<(Vec<u8>, String)>, ChannelError> {
        if let Some(room) = self.get_loaded_room(doc_name) {
            let guard = room.read();
            if !guard.is_unloaded() {
                let txn = guard.doc.transact();
                let state = txn.encode_state_as_update_v1(&StateVector::default());
                return Ok(Some((state, guard.generation.clone())));
            }
        }
        let Some(stored) = self
            .inner
            .store
            .load(doc_name)
            .await
            .map_err(|e| ChannelError::Internal(e.to_string()))?
        else {
            return Ok(None);
        };
        let doc = decode_stored_doc(&stored)?;
        let txn = doc.transact();
        let state = txn.encode_state_as_update_v1(&StateVector::default());
        Ok(Some((state, stored.generation)))
    }

    /// Applies an external Yjs v1 update (e.g. from an agent tool or `syncFromDatabase`) to
    /// `doc_name`, broadcasting immediately to any connected peers and persisting the delta.
    pub async fn apply_external_update(
        &self,
        doc_name: &str,
        update_bytes: &[u8],
        skip_mirror: bool,
    ) -> Result<String, ChannelError> {
        if let Some(room) = self.get_loaded_room(doc_name) {
            if let Some(generation) = self.apply_to_room(&room, update_bytes, skip_mirror)? {
                return Ok(generation);
            }
        }

        // The document is not in memory: append the delta straight to storage once it is known to
        // be valid.
        decode_update(update_bytes)?;
        let (_seq, generation) = self
            .inner
            .store
            .append_update(doc_name, update_bytes)
            .await
            .map_err(|e| ChannelError::Internal(e.to_string()))?;
        self.inner
            .counters
            .updates_applied_total
            .fetch_add(1, Ordering::Relaxed);
        self.inner
            .counters
            .deltas_flushed_total
            .fetch_add(1, Ordering::Relaxed);

        // A room that was loading meanwhile may have read storage before the append. Applying
        // the same update twice is harmless in Yjs.
        let is_loading = self.inner.loading.lock().await.contains_key(doc_name);
        let racing_room = if is_loading {
            Some(self.load_or_get_room(doc_name).await?)
        } else {
            self.get_loaded_room(doc_name)
        };
        match racing_room {
            Some(room) => {
                self.apply_to_room(&room, update_bytes, skip_mirror)?;
            }
            None => self.compact_unloaded_doc_if_needed(doc_name).await,
        }
        Ok(generation)
    }

    /// Applies an update to a loaded room and broadcasts it. Returns the document's generation,
    /// or `None` if the room has just unloaded.
    fn apply_to_room(
        &self,
        room: &YjsRoom,
        update_bytes: &[u8],
        skip_mirror: bool,
    ) -> Result<Option<String>, ChannelError> {
        let update = decode_update(update_bytes)?;
        let (generation, slow_peers, reschedule) = {
            let mut guard = room.write();
            if guard.is_unloaded() {
                return Ok(None);
            }
            apply_update(&guard.doc, update)?;
            let now = Instant::now();
            let (stored, slow_peers) =
                match guard.encode_for_peers(channel_frame_kind::YJS_UPDATE, update_bytes) {
                    // Keep a view of the frame rather than another copy of the update.
                    Some(frame) => (
                        frame.slice(warpsync_protocol::CHANNEL_FRAME_HEADER_LEN..),
                        guard.broadcast(&frame, None),
                    ),
                    None => (Bytes::copy_from_slice(update_bytes), Vec::new()),
                };
            let reschedule = guard.unsaved.push(stored, now, &self.inner.config);
            if !skip_mirror {
                guard.mirror.mark_dirty(now);
            }
            (guard.generation.clone(), slow_peers, reschedule || !skip_mirror)
        };
        for sink in slow_peers {
            sink.disconnect();
        }
        self.inner
            .counters
            .updates_applied_total
            .fetch_add(1, Ordering::Relaxed);
        if reschedule {
            room.flush_notify.notify_one();
        }
        Ok(Some(generation))
    }

    /// Compacts a document that only the server edits. Nobody opens it, so no room ever would.
    ///
    /// Loading the room is enough: it compacts when it unloads, and anyone who joins meanwhile
    /// shares it.
    async fn compact_unloaded_doc_if_needed(&self, doc_name: &str) {
        let config = &self.inner.config;
        let result = match self.inner.store.uncompacted_size(doc_name).await {
            Ok(size)
                if size.updates >= config.compact_after_updates
                    || size.bytes >= config.compact_after_bytes =>
            {
                self.load_or_get_room(doc_name).await.map(|_| ())
            }
            Ok(_) => Ok(()),
            Err(err) => Err(ChannelError::Internal(err.to_string())),
        };
        // The update itself is stored, and the next one checks again.
        if let Err(err) = result {
            tracing::warn!(doc = %doc_name, error = %err, "could not compact yjs document");
        }
    }

    /// Broadcasts a stateless payload (e.g. a title-refusal notice) to every peer currently open
    /// on `doc_name`. Returns the number of peers notified.
    pub fn send_stateless(&self, doc_name: &str, payload: &[u8]) -> usize {
        let Some(room) = self.get_loaded_room(doc_name) else {
            return 0;
        };
        let guard = room.read();
        let Some(frame) = guard.encode_for_peers(channel_frame_kind::YJS_STATELESS, payload) else {
            return 0;
        };
        guard
            .peers
            .iter()
            .filter(|peer| peer.sink.try_send_binary(frame.clone()))
            .count()
    }

    /// Deletes a document from memory and storage, revoking any active peers.
    pub async fn delete_doc(&self, doc_name: &str) -> Result<(), ChannelError> {
        self.revoke(doc_name, None);
        let room = self
            .inner
            .rooms
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(doc_name);
        let mut _flush_guard = None;
        if let Some(room) = &room {
            {
                let mut guard = room.write();
                guard.lifecycle = RoomLifecycle::Unloaded;
                guard.unsaved = UnsavedEdits::None;
                guard.mirror = MirrorState::Clean;
            }
            room.flush_notify.notify_one();
            // A flush already under way has to finish first, or it would store the document again.
            _flush_guard = Some(room.flush_lock.lock().await);
        }
        self.inner
            .store
            .delete(doc_name)
            .await
            .map_err(|e| ChannelError::Internal(e.to_string()))
    }

    /// Flushes and compacts a specific loaded room immediately (primarily for tests & shutdown).
    pub async fn flush_room(&self, doc_name: &str) -> Result<(), ChannelError> {
        if let Some(room) = self.get_loaded_room(doc_name) {
            flush_and_maybe_compact(&self.inner, &room, true).await?;
        }
        Ok(())
    }

    fn get_loaded_room(&self, doc_name: &str) -> Option<Arc<YjsRoom>> {
        self.inner
            .rooms
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(doc_name)
            .cloned()
    }

    fn revoke_peers_matching(&self, channel: &str, mut predicate: impl FnMut(&RoomPeer) -> bool) {
        let Some(room) = self.get_loaded_room(channel) else {
            return;
        };
        let became_idle = {
            let mut guard = room.write();
            let mut remaining = Vec::with_capacity(guard.peers.len());
            for peer in guard.peers.drain(..) {
                if predicate(&peer) {
                    peer.active.store(false, Ordering::Release);
                    peer.sink.try_send_frame(ServerFrame::ChannelRevoked {
                        channel: channel.to_string(),
                        channel_id: peer.channel_id,
                        reason: Some("revoked".into()),
                    });
                } else {
                    remaining.push(peer);
                }
            }
            guard.peers = remaining;
            guard.transition_idle_if_empty()
        };
        if became_idle {
            room.flush_notify.notify_one();
        }
    }

    fn revoke_all_rooms_matching(&self, mut predicate: impl FnMut(&RoomPeer) -> bool) {
        let rooms: Vec<(String, Arc<YjsRoom>)> = {
            let guard = self
                .inner
                .rooms
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard
                .iter()
                .map(|(name, room)| (name.clone(), Arc::clone(room)))
                .collect()
        };
        for (channel, room) in rooms {
            let became_idle = {
                let mut guard = room.write();
                let mut remaining = Vec::with_capacity(guard.peers.len());
                for peer in guard.peers.drain(..) {
                    if predicate(&peer) {
                        peer.active.store(false, Ordering::Release);
                        peer.sink.try_send_frame(ServerFrame::ChannelRevoked {
                            channel: channel.clone(),
                            channel_id: peer.channel_id,
                            reason: Some("revoked".into()),
                        });
                    } else {
                        remaining.push(peer);
                    }
                }
                guard.peers = remaining;
                guard.transition_idle_if_empty()
            };
            if became_idle {
                room.flush_notify.notify_one();
            }
        }
    }

    /// Single-flight cold loader: concurrent joins for the same `doc_name` share one Postgres
    /// load (and optional seed webhook call) and attach to the single canonical `Arc<YjsRoom>`.
    async fn load_or_get_room(
        &self,
        doc_name: &str,
    ) -> Result<Arc<YjsRoom>, ChannelError> {
        loop {
            if let Some(existing) = self.get_loaded_room(doc_name) {
                let unloaded = existing.read().is_unloaded();
                if !unloaded {
                    return Ok(existing);
                }
            }

            let cell = {
                let mut loading = self.inner.loading.lock().await;
                loading
                    .entry(doc_name.to_string())
                    .or_insert_with(|| Arc::new(OnceCell::new()))
                    .clone()
            };

            let inner = Arc::clone(&self.inner);
            let name_owned = doc_name.to_string();
            let result = cell
                .get_or_init(|| async move {
                    let loaded = load_room_from_store(&inner, &name_owned).await;
                    if let Ok(ref room) = loaded {
                        {
                            let mut rooms = inner
                                .rooms
                                .write()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            rooms.insert(name_owned.clone(), Arc::clone(room));
                        }
                        spawn_room_lifecycle_task(Arc::clone(&inner), Arc::clone(room));
                    }
                    let mut loading = inner.loading.lock().await;
                    loading.remove(&name_owned);
                    loaded.map_err(|e| e.to_string())
                })
                .await;

            match result {
                Ok(room) => {
                    let unloaded = room.read().is_unloaded();
                    if !unloaded {
                        return Ok(Arc::clone(room));
                    }
                    // Room unloaded between init and return; retry cleanly.
                }
                Err(msg) => return Err(ChannelError::Internal(msg.clone())),
            }
        }
    }
}

fn decode_update(bytes: &[u8]) -> Result<Update, ChannelError> {
    Update::decode_v1(bytes)
        .map_err(|e| ChannelError::InvalidFrame(format!("invalid Yjs update: {e}")))
}

fn apply_update(doc: &Doc, update: Update) -> Result<(), ChannelError> {
    doc.transact_mut()
        .apply_update(update)
        .map_err(|e| ChannelError::InvalidFrame(format!("failed to apply Yjs update: {e}")))
}

fn decode_stored_doc(stored: &StoredYjsDoc) -> Result<Doc, ChannelError> {
    let doc = Doc::new();
    {
        let mut txn = doc.transact_mut();
        if !stored.snapshot.is_empty() {
            let update = Update::decode_v1(&stored.snapshot).map_err(|e| {
                ChannelError::Internal(format!("corrupt stored Yjs snapshot: {e}"))
            })?;
            txn.apply_update(update).map_err(|e| {
                ChannelError::Internal(format!("failed to apply stored Yjs snapshot: {e}"))
            })?;
        }
        for (_seq, delta) in &stored.updates {
            if delta.is_empty() {
                continue;
            }
            let update = Update::decode_v1(delta).map_err(|e| {
                ChannelError::Internal(format!("corrupt stored Yjs delta: {e}"))
            })?;
            txn.apply_update(update).map_err(|e| {
                ChannelError::Internal(format!("failed to apply stored Yjs delta: {e}"))
            })?;
        }
    }
    Ok(doc)
}

async fn load_room_from_store(
    inner: &Arc<YjsModuleInner>,
    doc_name: &str,
) -> Result<Arc<YjsRoom>, ChannelError> {
    let stored = match inner
        .store
        .load(doc_name)
        .await
        .map_err(|e| ChannelError::Internal(e.to_string()))?
    {
        Some(existing) => existing,
        None => {
            // Optional seed hook for cold miss (e.g. doc created via relational command / MCP).
            let seed_bytes = fetch_seed_bytes(inner, doc_name).await?;
            inner
                .store
                .create_if_absent(doc_name, &seed_bytes)
                .await
                .map_err(|e| ChannelError::Internal(e.to_string()))?
        }
    };

    let doc = decode_stored_doc(&stored)?;
    let max_update_seq = stored.updates.last().map(|(seq, _)| *seq).unwrap_or(0);
    let last_persisted_seq = stored.compacted_seq.max(max_update_seq).max(1);
    let uncompacted_count = stored.updates.len();
    let uncompacted_bytes: usize = stored.updates.iter().map(|(_, u)| u.len()).sum();

    Ok(Arc::new(YjsRoom {
        doc_name: doc_name.to_string(),
        inner: RwLock::new(RoomInner {
            doc,
            generation: stored.generation,
            peers: Vec::new(),
            unsaved: UnsavedEdits::None,
            uncompacted_count,
            uncompacted_bytes,
            last_persisted_seq,
            mirror: MirrorState::Clean,
            lifecycle: RoomLifecycle::Idle {
                since: Instant::now(),
            },
        }),
        flush_lock: AsyncMutex::new(()),
        flush_notify: Notify::new(),
    }))
}

#[derive(Serialize)]
struct SeedWebhookRequest<'a> {
    document_name: &'a str,
}

async fn fetch_seed_bytes(
    inner: &YjsModuleInner,
    doc_name: &str,
) -> Result<Vec<u8>, ChannelError> {
    let (Some(ref url), Some(ref client)) = (&inner.config.seed_webhook_url, &inner.http_client)
    else {
        return Ok(Vec::new());
    };
    let mut req = client.post(url).json(&SeedWebhookRequest {
        document_name: doc_name,
    });
    if let Some(ref secret) = inner.config.webhook_secret {
        req = req.bearer_auth(secret);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| ChannelError::Internal(format!("seed webhook failed: {e}")))?;
    if resp.status() == StatusCode::NO_CONTENT || resp.status() == StatusCode::NOT_FOUND {
        return Ok(Vec::new());
    }
    if !resp.status().is_success() {
        return Err(ChannelError::Internal(format!(
            "seed webhook returned status {}",
            resp.status()
        )));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| ChannelError::Internal(format!("seed webhook body read failed: {e}")))?;
    Ok(bytes.to_vec())
}

#[derive(Serialize)]
struct MirrorWebhookRequest {
    document_name: String,
    generation: String,
    seq: i64,
}

async fn fire_mirror_webhook(
    inner: &YjsModuleInner,
    doc_name: &str,
    generation: &str,
    seq: i64,
) {
    let (Some(ref url), Some(ref client)) = (&inner.config.mirror_webhook_url, &inner.http_client)
    else {
        return;
    };
    let mut req = client.post(url).json(&MirrorWebhookRequest {
        document_name: doc_name.to_string(),
        generation: generation.to_string(),
        seq,
    });
    if let Some(ref secret) = inner.config.webhook_secret {
        req = req.bearer_auth(secret);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            inner
                .counters
                .mirrors_fired_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(resp) => {
            tracing::warn!(
                doc = %doc_name,
                status = %resp.status(),
                "yjs mirror webhook returned non-success status"
            );
        }
        Err(err) => {
            tracing::warn!(doc = %doc_name, error = %err, "yjs mirror webhook failed");
        }
    }
}

/// Stores the room's unsaved edits, then compacts its deltas into a snapshot if there are enough
/// of them or `force_compact` is set.
async fn flush_and_maybe_compact(
    inner: &YjsModuleInner,
    room: &YjsRoom,
    force_compact: bool,
) -> Result<(), ChannelError> {
    let _flush_guard = room.flush_lock.lock().await;
    flush_unsaved(inner, room).await?;
    compact_if_needed(inner, room, force_compact).await
}

/// Appends the unsaved edits to storage as one delta. On failure they go back to the room, which
/// tries again later and stays loaded until they are stored.
async fn flush_unsaved(inner: &YjsModuleInner, room: &YjsRoom) -> Result<(), ChannelError> {
    let Some(mut batch) = room.write().unsaved.take()
    else {
        return Ok(());
    };

    let stored = match merge_batch(&mut batch) {
        Ok(delta) => inner
            .store
            .append_update(&room.doc_name, &delta)
            .await
            .map(|(seq, generation)| (seq, generation, delta.len()))
            .map_err(|e| ChannelError::Internal(e.to_string())),
        Err(err) => Err(err),
    };

    let mut guard = room.write();
    match stored {
        Ok((seq, generation, delta_len)) => {
            guard.generation = generation;
            guard.last_persisted_seq = guard.last_persisted_seq.max(seq);
            guard.uncompacted_count += 1;
            guard.uncompacted_bytes += delta_len;
            inner
                .counters
                .deltas_flushed_total
                .fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        Err(err) => {
            guard.unsaved.restore(batch, Instant::now());
            Err(err)
        }
    }
}

/// Merges the batch into a single update, which also replaces its contents so that a retry does
/// not merge them again.
fn merge_batch(batch: &mut FlushBatch) -> Result<Bytes, ChannelError> {
    if let [only] = batch.updates.as_slice() {
        return Ok(only.clone());
    }
    let slices: Vec<&[u8]> = batch.updates.iter().map(Bytes::as_ref).collect();
    let merged = Bytes::from(merge_updates_v1(&slices).map_err(|e| {
        ChannelError::Internal(format!("failed to merge Yjs update batch: {e}"))
    })?);
    batch.updates = vec![merged.clone()];
    Ok(merged)
}

async fn compact_if_needed(
    inner: &YjsModuleInner,
    room: &YjsRoom,
    force_compact: bool,
) -> Result<(), ChannelError> {
    let compact_plan = {
        let guard = room.read();
        let needs_compact = guard.uncompacted_count > 0
            && (force_compact
                || guard.uncompacted_count >= inner.config.compact_after_updates
                || guard.uncompacted_bytes >= inner.config.compact_after_bytes);
        if needs_compact {
            let txn = guard.doc.transact();
            let snapshot = txn.encode_state_as_update_v1(&StateVector::default());
            Some((snapshot, guard.last_persisted_seq))
        } else {
            None
        }
    };

    if let Some((snapshot, through_seq)) = compact_plan {
        let generation = inner
            .store
            .compact(&room.doc_name, &snapshot, through_seq)
            .await
            .map_err(|e| ChannelError::Internal(e.to_string()))?;
        inner
            .counters
            .compactions_total
            .fetch_add(1, Ordering::Relaxed);

        let mut guard = room.write();
        guard.generation = generation;
        guard.last_persisted_seq = guard.last_persisted_seq.max(through_seq).max(1);
        if guard.last_persisted_seq == through_seq {
            guard.uncompacted_count = 0;
            guard.uncompacted_bytes = 0;
        }
    }

    Ok(())
}

fn spawn_room_lifecycle_task(inner: Arc<YjsModuleInner>, room: Arc<YjsRoom>) {
    tokio::spawn(async move {
        let mirror_debounce = Duration::from_millis(inner.config.mirror_debounce_ms.max(100));
        let mirror_max_wait = Duration::from_millis(inner.config.mirror_max_wait_ms.max(100));
        let idle_unload = Duration::from_secs(inner.config.idle_unload_secs);

        loop {
            // Mirroring and unloading wait until every edit is stored, so while some are unsaved
            // only the flush sets the wakeup.
            let next_sleep = {
                let guard = room.read();
                if guard.is_unloaded() {
                    break;
                }
                let now = Instant::now();
                let until = |due: Instant| due.saturating_duration_since(now);
                let mut wait = Duration::from_secs(60);

                if let Some(due) = guard.unsaved.flush_at() {
                    wait = until(due);
                } else {
                    if inner.config.mirror_webhook_url.is_some() {
                        if let Some(due) = guard
                            .mirror
                            .next_deadline(mirror_debounce, mirror_max_wait)
                        {
                            wait = wait.min(until(due));
                        }
                    }
                    if let RoomLifecycle::Idle { since } = guard.lifecycle {
                        wait = wait.min(until(since + idle_unload));
                    }
                }
                wait
            };

            if !next_sleep.is_zero() {
                tokio::select! {
                    // Something changed: work out the next deadline again.
                    _ = room.flush_notify.notified() => continue,
                    _ = tokio::time::sleep(next_sleep) => {}
                }
            }

            let flush_due = room
                .read()
                .unsaved
                .flush_at()
                .is_some_and(|due| due <= Instant::now());
            if flush_due {
                if let Err(err) = flush_and_maybe_compact(&inner, &room, false).await {
                    tracing::warn!(doc = %room.doc_name, error = %err, "yjs delta flush failed");
                }
            }

            // Check if mirror webhook is due.
            let mirror_due = if inner.config.mirror_webhook_url.is_some() {
                let mut guard = room.write();
                let now = Instant::now();
                if guard.unsaved.is_none()
                    && guard.mirror.is_due(now, mirror_debounce, mirror_max_wait)
                {
                    guard.mirror = MirrorState::Clean;
                    Some((guard.generation.clone(), guard.last_persisted_seq))
                } else {
                    None
                }
            } else {
                None
            };
            if let Some((generation, seq)) = mirror_due {
                fire_mirror_webhook(&inner, &room.doc_name, &generation, seq).await;
            }

            // Check if room has been idle long enough to compact and unload.
            let should_unload = {
                let guard = room.read();
                guard.unsaved.is_none()
                    && matches!(guard.lifecycle, RoomLifecycle::Idle { since } if since.elapsed() >= idle_unload)
            };

            if should_unload {
                if let Err(err) = flush_and_maybe_compact(&inner, &room, true).await {
                    tracing::warn!(
                        doc = %room.doc_name,
                        error = %err,
                        "yjs compact on unload failed"
                    );
                }

                // Atomically re-check under both locks so a concurrent join is never lost.
                let final_mirror = {
                    let mut rooms_guard = inner
                        .rooms
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let mut r = room.write();
                    if matches!(r.lifecycle, RoomLifecycle::Idle { .. })
                        && r.peers.is_empty()
                        && r.unsaved.is_none()
                    {
                        r.lifecycle = RoomLifecycle::Unloaded;
                        rooms_guard.remove(&room.doc_name);
                        if inner.config.mirror_webhook_url.is_some() && r.mirror.take_dirty() {
                            Some((r.generation.clone(), r.last_persisted_seq))
                        } else {
                            None
                        }
                    } else {
                        // A peer rejoined while we were compacting; stay alive.
                        continue;
                    }
                };

                if let Some((generation, seq)) = final_mirror {
                    fire_mirror_webhook(&inner, &room.doc_name, &generation, seq).await;
                }
                break;
            }
        }
    });
}

struct YjsSession {
    module: Arc<YjsModuleInner>,
    room: Arc<YjsRoom>,
    channel_id: ChannelId,
    connection_id: u64,
    peer_sink: Arc<dyn PeerSink>,
    active: Arc<AtomicBool>,
}

impl ChannelSession for YjsSession {
    fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    fn on_binary(&self, kind: u8, payload: Bytes, raw: Bytes) -> Result<(), ChannelError> {
        if !self.active.load(Ordering::Acquire) {
            return Err(ChannelError::Forbidden("channel revoked".into()));
        }
        match kind {
            channel_frame_kind::YJS_SYNC_STEP1 => {
                let client_sv = StateVector::decode_v1(&payload).map_err(|e| {
                    ChannelError::InvalidFrame(format!("invalid Yjs SyncStep1 state vector: {e}"))
                })?;
                let diff = {
                    let guard = self.room.read();
                    let txn = guard.doc.transact();
                    txn.encode_state_as_update_v1(&client_sv)
                };
                let reply = encode_channel_frame(
                    self.channel_id,
                    channel_frame_kind::YJS_SYNC_STEP2,
                    &diff,
                );
                if !self.peer_sink.try_send_binary(reply) {
                    self.peer_sink.disconnect();
                }
                Ok(())
            }
            channel_frame_kind::YJS_SYNC_STEP2 | channel_frame_kind::YJS_UPDATE => {
                let update = decode_update(&payload)?;
                let (reschedule, slow_peers) = {
                    let mut guard = self.room.write();
                    apply_update(&guard.doc, update)?;
                    // For `YJS_UPDATE`, reuse the incoming `raw` frame directly (zero alloc, zero
                    // memcpy). Only `YJS_SYNC_STEP2` re-tags the 5-byte header as `YJS_UPDATE`.
                    let frame = if kind == channel_frame_kind::YJS_UPDATE {
                        raw
                    } else {
                        encode_channel_frame(
                            self.channel_id,
                            channel_frame_kind::YJS_UPDATE,
                            &payload,
                        )
                    };
                    let slow_peers = guard.broadcast(&frame, Some(self.connection_id));
                    let now = Instant::now();
                    guard.mirror.mark_dirty(now);
                    let reschedule = guard.unsaved.push(payload, now, &self.module.config);
                    (reschedule, slow_peers)
                };
                for sink in slow_peers {
                    sink.disconnect();
                }
                self.module
                    .counters
                    .updates_applied_total
                    .fetch_add(1, Ordering::Relaxed);
                if reschedule {
                    self.room.flush_notify.notify_one();
                }
                Ok(())
            }
            channel_frame_kind::YJS_AWARENESS | channel_frame_kind::YJS_STATELESS => {
                let guard = self.room.read();
                for peer in &guard.peers {
                    if peer.connection_id != self.connection_id {
                        peer.sink.try_send_binary(raw.clone());
                    }
                }
                Ok(())
            }
            other => Err(ChannelError::InvalidFrame(format!(
                "unsupported Yjs binary frame kind 0x{other:02x}"
            ))),
        }
    }

    fn on_leave(&self) {
        self.active.store(false, Ordering::Release);
        let became_idle = {
            let mut guard = self.room.write();
            guard
                .peers
                .retain(|p| p.connection_id != self.connection_id);
            guard.transition_idle_if_empty()
        };
        if became_idle {
            self.room.flush_notify.notify_one();
        }
    }
}

// ---------------------------------------------------------------------------
// Internal HTTP routes mounted under /internal/...
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct UpdateQuery {
    #[serde(default)]
    skip_mirror: bool,
}

#[derive(Serialize)]
struct UpdateResponse {
    ok: bool,
    generation: String,
}

#[derive(Serialize)]
struct StatelessResponse {
    ok: bool,
    delivered: usize,
}

#[derive(Serialize)]
struct OkResponse {
    ok: bool,
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

async fn http_get_state(
    State(module): State<YjsModule>,
    Path(doc_name): Path<String>,
) -> impl IntoResponse {
    match module.read_state(&doc_name).await {
        Ok(Some((bytes, generation))) => {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            if let Ok(val) = HeaderValue::from_str(&generation) {
                headers.insert("x-warpsync-generation", val);
            }
            (StatusCode::OK, headers, bytes).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(ErrorBody {
                error: "document not found".into(),
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: err.to_string(),
            }),
        )
            .into_response(),
    }
}

async fn http_post_update(
    State(module): State<YjsModule>,
    Path(doc_name): Path<String>,
    Query(query): Query<UpdateQuery>,
    body: Bytes,
) -> impl IntoResponse {
    match module
        .apply_external_update(&doc_name, &body, query.skip_mirror)
        .await
    {
        Ok(generation) => (
            StatusCode::OK,
            Json(UpdateResponse {
                ok: true,
                generation,
            }),
        )
            .into_response(),
        Err(ChannelError::InvalidFrame(msg)) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorBody { error: msg }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: err.to_string(),
            }),
        )
            .into_response(),
    }
}

async fn http_post_stateless(
    State(module): State<YjsModule>,
    Path(doc_name): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let delivered = module.send_stateless(&doc_name, &body);
    (
        StatusCode::OK,
        Json(StatelessResponse {
            ok: true,
            delivered,
        }),
    )
}

async fn http_delete_doc(
    State(module): State<YjsModule>,
    Path(doc_name): Path<String>,
) -> impl IntoResponse {
    match module.delete_doc(&doc_name).await {
        Ok(()) => (StatusCode::OK, Json(OkResponse { ok: true })).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorBody {
                error: err.to_string(),
            }),
        )
            .into_response(),
    }
}

impl ChannelModule for YjsModule {
    fn name(&self) -> &'static str {
        "yjs"
    }

    fn prefixes(&self) -> &[String] {
        &self.inner.config.prefixes
    }

    fn join(&self, ctx: JoinContext) -> BoxFuture<'_, Result<JoinAccepted, ChannelError>> {
        Box::pin(async move {
            let requested_generation = ctx
                .meta
                .as_ref()
                .and_then(|m| m.get("generation"))
                .and_then(|v| v.as_str())
                .map(str::to_string);

            let active = Arc::new(AtomicBool::new(true));
            let (room, generation, seq, server_sv) = loop {
                let room = self.load_or_get_room(&ctx.channel).await?;
                let mut guard = room.write();
                if guard.is_unloaded() {
                    // Room was unloaded between lookup and write-lock acquisition; reload cleanly.
                    drop(guard);
                    continue;
                }
                if let Some(ref client_gen) = requested_generation {
                    if client_gen != &guard.generation {
                        self.inner
                            .counters
                            .stale_generations_rejected_total
                            .fetch_add(1, Ordering::Relaxed);
                        return Err(ChannelError::Custom {
                            code: "stale_generation".into(),
                            message: "cached document generation does not match server".into(),
                            meta: Some(serde_json::json!({ "generation": guard.generation })),
                        });
                    }
                }
                guard.lifecycle = RoomLifecycle::Active;
                guard.peers.retain(|p| p.connection_id != ctx.connection_id);
                guard.peers.push(RoomPeer {
                    client_id: ctx.client_id.clone(),
                    channel_id: ctx.channel_id,
                    connection_id: ctx.connection_id,
                    subject: ctx.subject.clone(),
                    sink: Arc::clone(&ctx.peer),
                    active: Arc::clone(&active),
                });
                let sv = guard.doc.transact().state_vector().encode_v1();
                let gen = guard.generation.clone();
                let seq = guard.last_persisted_seq.max(1);
                drop(guard);
                break (room, gen, seq, sv);
            };

            let session: Arc<dyn ChannelSession> = Arc::new(YjsSession {
                module: Arc::clone(&self.inner),
                room,
                channel_id: ctx.channel_id,
                connection_id: ctx.connection_id,
                peer_sink: ctx.peer,
                active,
            });

            let initial_sync1 = encode_channel_frame(
                ctx.channel_id,
                channel_frame_kind::YJS_SYNC_STEP1,
                &server_sv,
            );

            Ok(JoinAccepted {
                session,
                meta: Some(serde_json::json!({ "generation": generation, "seq": seq })),
                initial_frames: vec![initial_sync1],
            })
        })
    }

    fn revoke(&self, channel: &str, client_id: Option<&str>) {
        self.revoke_peers_matching(channel, |peer| {
            client_id.is_none_or(|cid| peer.client_id == cid)
        });
    }

    fn revoke_for_subject(&self, channel: &str, subject: &str) {
        self.revoke_peers_matching(channel, |peer| peer.subject == subject);
    }

    fn revoke_subject(&self, subject: &str) {
        self.revoke_all_rooms_matching(|peer| peer.subject == subject);
    }

    fn revoke_client(&self, client_id: &str) {
        self.revoke_all_rooms_matching(|peer| peer.client_id == client_id);
    }

    fn internal_routes(&self) -> Option<Router> {
        Some(
            Router::new()
                .route("/yjs/docs/{name}/state", get(http_get_state))
                .route("/yjs/docs/{name}/update", post(http_post_update))
                .route("/yjs/docs/{name}/stateless", post(http_post_stateless))
                .route("/yjs/docs/{name}", delete(http_delete_doc))
                .with_state(self.clone()),
        )
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let rooms: Vec<Arc<YjsRoom>> = {
                let mut guard = self
                    .inner
                    .rooms
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.drain().map(|(_, room)| room).collect()
            };
            for room in rooms {
                {
                    let mut guard = room.write();
                    guard.lifecycle = RoomLifecycle::Unloaded;
                }
                room.flush_notify.notify_one();
                if let Err(err) = flush_and_maybe_compact(&self.inner, &room, true).await {
                    tracing::warn!(
                        doc = %room.doc_name,
                        error = %err,
                        "yjs flush on shutdown failed"
                    );
                }
                let final_mirror = {
                    let mut guard = room.write();
                    if self.inner.config.mirror_webhook_url.is_some() && guard.mirror.take_dirty() {
                        Some((guard.generation.clone(), guard.last_persisted_seq))
                    } else {
                        None
                    }
                };
                if let Some((generation, seq)) = final_mirror {
                    fire_mirror_webhook(&self.inner, &room.doc_name, &generation, seq).await;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{InMemoryYjsStore, UncompactedSize, YjsDocMeta, YjsStoreError};
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;
    use warpsync_channels::{ChannelHub, ChannelHubConfig};
    use warpsync_protocol::BinaryChannelFrame;
    use yrs::{GetString, Text};

    #[derive(Default)]
    struct MockSink {
        binaries: Mutex<Vec<Bytes>>,
        frames: Mutex<Vec<ServerFrame>>,
        reject_binaries: AtomicBool,
        disconnected: AtomicBool,
    }

    impl PeerSink for MockSink {
        fn try_send_binary(&self, frame: Bytes) -> bool {
            if self.reject_binaries.load(Ordering::Relaxed) {
                return false;
            }
            self.binaries.lock().unwrap().push(frame);
            true
        }

        fn try_send_frame(&self, frame: ServerFrame) -> bool {
            self.frames.lock().unwrap().push(frame);
            true
        }

        fn disconnect(&self) {
            self.disconnected.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn yjs_sync_broadcast_delta_compact_and_stale_generation() {
        let store = Arc::new(InMemoryYjsStore::new());
        let yjs = Arc::new(YjsModule::new(
            YjsConfig {
                prefixes: vec!["doc".into()],
                flush_interval_ms: 25,
                compact_after_updates: 3,
                idle_unload_secs: 60,
                ..Default::default()
            },
            store.clone(),
        ));

        let mut hub = ChannelHub::new(ChannelHubConfig::default());
        hub.register_module(yjs.clone()).unwrap();
        let hub = Arc::new(hub);

        let sink_a = Arc::new(MockSink::default());
        let sink_b = Arc::new(MockSink::default());
        let mut conn_a = hub.new_connection("c-a".into(), 1, "u1".into(), sink_a.clone());
        let mut conn_b = hub.new_connection("c-b".into(), 2, "u2".into(), sink_b.clone());

        conn_a.join("doc:d1".into(), None).await.unwrap();
        conn_b.join("doc:d1".into(), None).await.unwrap();

        let ch_id = hub.lookup_channel_id("doc:d1").unwrap();
        let gen = match &sink_a.frames.lock().unwrap()[0] {
            ServerFrame::ChannelJoined { meta, .. } => meta
                .as_ref()
                .unwrap()
                .get("generation")
                .unwrap()
                .as_str()
                .unwrap()
                .to_string(),
            other => panic!("unexpected frame: {other:?}"),
        };

        // Server sent initial SyncStep1 immediately after ChannelJoined.
        let init_a = BinaryChannelFrame::decode(sink_a.binaries.lock().unwrap().remove(0)).unwrap();
        assert_eq!(init_a.kind, channel_frame_kind::YJS_SYNC_STEP1);
        sink_b.binaries.lock().unwrap().clear();

        // Client A edits a Y.Text and sends YJS_UPDATE.
        let doc_a = Doc::with_client_id(101);
        let text_a = doc_a.get_or_insert_text("title");
        let update1 = {
            let mut txn = doc_a.transact_mut();
            text_a.insert(&mut txn, 0, "Hello ");
            txn.encode_update_v1()
        };
        conn_a
            .handle_binary(encode_channel_frame(
                ch_id,
                channel_frame_kind::YJS_UPDATE,
                &update1,
            ))
            .unwrap();

        // Client B received the zero-copy update immediately.
        let got_b = BinaryChannelFrame::decode(sink_b.binaries.lock().unwrap().pop().unwrap()).unwrap();
        assert_eq!(got_b.kind, channel_frame_kind::YJS_UPDATE);
        let doc_b = Doc::with_client_id(202);
        {
            let mut txn = doc_b.transact_mut();
            txn.apply_update(Update::decode_v1(&got_b.payload).unwrap())
                .unwrap();
        }
        assert_eq!(
            doc_b.get_or_insert_text("title").get_string(&doc_b.transact()),
            "Hello "
        );

        // External server update (e.g. agent edit) reaches BOTH A and B.
        let update2 = {
            let mut txn = doc_a.transact_mut();
            text_a.insert(&mut txn, 6, "WarpSync");
            txn.encode_update_v1()
        };
        yjs.apply_external_update("doc:d1", &update2, true)
            .await
            .unwrap();
        assert_eq!(sink_a.binaries.lock().unwrap().len(), 1);
        assert_eq!(sink_b.binaries.lock().unwrap().len(), 1);

        // Read state directly from live memory.
        let (state_bytes, read_gen) = yjs.read_state("doc:d1").await.unwrap().unwrap();
        assert_eq!(read_gen, gen);
        let check_doc = Doc::new();
        {
            let mut txn = check_doc.transact_mut();
            txn.apply_update(Update::decode_v1(&state_bytes).unwrap())
                .unwrap();
        }
        assert_eq!(
            check_doc
                .get_or_insert_text("title")
                .get_string(&check_doc.transact()),
            "Hello WarpSync"
        );

        // Flush + compact clears delta tail and preserves snapshot.
        yjs.flush_room("doc:d1").await.unwrap();
        let (snap_len, delta_count, stored_gen) = store.inspect("doc:d1").unwrap();
        assert!(snap_len > 0);
        assert_eq!(delta_count, 0);
        assert_eq!(stored_gen, gen);

        // Stale cache generation is rejected cleanly with the server's current generation.
        let sink_c = Arc::new(MockSink::default());
        let mut conn_c = hub.new_connection("c-c".into(), 3, "u3".into(), sink_c);
        let err = conn_c
            .join(
                "doc:d1".into(),
                Some(serde_json::json!({ "generation": "wrong-gen" })),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), "stale_generation");
        assert_eq!(
            err.meta().unwrap().get("generation").unwrap().as_str(),
            Some(gen.as_str())
        );

        // Matching generation joins cleanly and SyncStep1 returns only the diff.
        conn_c
            .join("doc:d1".into(), Some(serde_json::json!({ "generation": gen })))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn yjs_slow_consumer_evicted_on_update_but_not_on_awareness() {
        let store = Arc::new(InMemoryYjsStore::new());
        let yjs = Arc::new(YjsModule::new(
            YjsConfig {
                prefixes: vec!["doc".into()],
                ..Default::default()
            },
            store,
        ));
        let mut hub = ChannelHub::new(ChannelHubConfig::default());
        hub.register_module(yjs).unwrap();
        let hub = Arc::new(hub);

        let sink_a = Arc::new(MockSink::default());
        let sink_slow = Arc::new(MockSink::default());
        let mut conn_a = hub.new_connection("c-a".into(), 1, "u1".into(), sink_a);
        let mut conn_slow = hub.new_connection("c-slow".into(), 2, "u2".into(), sink_slow.clone());

        conn_a.join("doc:slow".into(), None).await.unwrap();
        conn_slow.join("doc:slow".into(), None).await.unwrap();
        let ch_id = hub.lookup_channel_id("doc:slow").unwrap();

        // Simulate a full outbound buffer on `sink_slow`.
        sink_slow.reject_binaries.store(true, Ordering::Relaxed);

        // Awareness is best-effort: overflow drops without disconnecting the peer.
        conn_a
            .handle_binary(encode_channel_frame(
                ch_id,
                channel_frame_kind::YJS_AWARENESS,
                b"cursor",
            ))
            .unwrap();
        assert!(!sink_slow.disconnected.load(Ordering::Acquire));

        // Reliable YJS_UPDATE: overflow disconnects the slow peer so it reconnects & resyncs.
        let doc = Doc::with_client_id(55);
        let text = doc.get_or_insert_text("body");
        let upd = {
            let mut txn = doc.transact_mut();
            text.insert(&mut txn, 0, "important");
            txn.encode_update_v1()
        };
        conn_a
            .handle_binary(encode_channel_frame(
                ch_id,
                channel_frame_kind::YJS_UPDATE,
                &upd,
            ))
            .unwrap();
        assert!(sink_slow.disconnected.load(Ordering::Acquire));
    }

    /// An in-memory store whose next `failing_appends` appends fail.
    #[derive(Default)]
    struct FlakyStore {
        inner: InMemoryYjsStore,
        failing_appends: AtomicUsize,
        appends: AtomicUsize,
        append_ms: AtomicU64,
    }

    impl YjsStore for FlakyStore {
        fn migrate(&self) -> BoxFuture<'_, Result<(), YjsStoreError>> {
            self.inner.migrate()
        }

        fn load<'a>(
            &'a self,
            doc_name: &'a str,
        ) -> BoxFuture<'a, Result<Option<StoredYjsDoc>, YjsStoreError>> {
            self.inner.load(doc_name)
        }

        fn create_if_absent<'a>(
            &'a self,
            doc_name: &'a str,
            initial_state: &'a [u8],
        ) -> BoxFuture<'a, Result<StoredYjsDoc, YjsStoreError>> {
            self.inner.create_if_absent(doc_name, initial_state)
        }

        fn append_update<'a>(
            &'a self,
            doc_name: &'a str,
            update: &'a [u8],
        ) -> BoxFuture<'a, Result<(i64, String), YjsStoreError>> {
            Box::pin(async move {
                self.appends.fetch_add(1, Ordering::SeqCst);
                let duration = Duration::from_millis(self.append_ms.load(Ordering::SeqCst));
                tokio::time::sleep(duration).await;
                if self.failing_appends.load(Ordering::SeqCst) > 0 {
                    self.failing_appends.fetch_sub(1, Ordering::SeqCst);
                    return Err(YjsStoreError::Other("database is down".into()));
                }
                self.inner.append_update(doc_name, update).await
            })
        }

        fn uncompacted_size<'a>(
            &'a self,
            doc_name: &'a str,
        ) -> BoxFuture<'a, Result<UncompactedSize, YjsStoreError>> {
            self.inner.uncompacted_size(doc_name)
        }

        fn compact<'a>(
            &'a self,
            doc_name: &'a str,
            snapshot: &'a [u8],
            through_seq: i64,
        ) -> BoxFuture<'a, Result<String, YjsStoreError>> {
            self.inner.compact(doc_name, snapshot, through_seq)
        }

        fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
            self.inner.delete(doc_name)
        }

        fn metadata_batch<'a>(
            &'a self,
            doc_names: &'a [String],
        ) -> BoxFuture<'a, Result<Vec<YjsDocMeta>, YjsStoreError>> {
            self.inner.metadata_batch(doc_names)
        }

        fn read_since<'a>(
            &'a self,
            doc_name: &'a str,
            generation: Option<&'a str>,
            since_seq: Option<i64>,
            max_bytes: usize,
        ) -> BoxFuture<'a, Result<Option<crate::store::YjsSyncRead>, YjsStoreError>> {
            self.inner
                .read_since(doc_name, generation, since_seq, max_bytes)
        }
    }

    /// Types into a document, one update per call.
    struct Typist {
        doc: Doc,
    }

    impl Typist {
        fn new() -> Self {
            Self {
                doc: Doc::with_client_id(7),
            }
        }

        fn type_text(&self, text: &str) -> Vec<u8> {
            let body = self.doc.get_or_insert_text("body");
            let mut txn = self.doc.transact_mut();
            let end = body.len(&txn);
            body.insert(&mut txn, end, text);
            txn.encode_update_v1()
        }
    }

    async fn stored_text(store: &FlakyStore, doc_name: &str) -> String {
        let stored = store.load(doc_name).await.unwrap().unwrap();
        let doc = decode_stored_doc(&stored).unwrap();
        let body = doc.get_or_insert_text("body");
        let txn = doc.transact();
        body.get_string(&txn)
    }

    fn yjs_over(store: &Arc<FlakyStore>, config: YjsConfig) -> (Arc<YjsModule>, Arc<ChannelHub>) {
        let yjs = Arc::new(YjsModule::new(
            YjsConfig {
                prefixes: vec!["doc".into()],
                ..config
            },
            Arc::clone(store) as Arc<dyn YjsStore>,
        ));
        let mut hub = ChannelHub::new(ChannelHubConfig::default());
        hub.register_module(yjs.clone()).unwrap();
        (yjs, Arc::new(hub))
    }

    #[tokio::test(start_paused = true)]
    async fn edits_survive_failed_writes_and_keep_the_room_loaded() {
        let store = Arc::new(FlakyStore::default());
        let (yjs, hub) = yjs_over(
            &store,
            YjsConfig {
                flush_interval_ms: 50,
                idle_unload_secs: 1,
                ..Default::default()
            },
        );
        let mut conn = hub.new_connection("c".into(), 1, "u".into(), Arc::new(MockSink::default()));
        conn.join("doc:d".into(), None).await.unwrap();
        let channel = hub.lookup_channel_id("doc:d").unwrap();
        let typist = Typist::new();
        let mut send = |text: &str| {
            let frame = encode_channel_frame(
                channel,
                channel_frame_kind::YJS_UPDATE,
                &typist.type_text(text),
            );
            conn.handle_binary(frame).unwrap();
        };

        store.failing_appends.store(4, Ordering::SeqCst);
        send("one ");
        tokio::time::sleep(Duration::from_millis(100)).await;
        send("two");
        conn.leave(channel);

        // The writes fail well past the idle limit. The room must neither unload nor retry in a
        // tight loop: the waits between attempts grow from half a second.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(yjs.metrics().active_rooms, 1);
        assert_eq!(store.appends.load(Ordering::SeqCst), 3);

        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(yjs.metrics().active_rooms, 0, "unloads once everything is stored");
        assert_eq!(stored_text(&store, "doc:d").await, "one two");
    }

    #[tokio::test(start_paused = true)]
    async fn updates_within_the_flush_interval_share_one_write() {
        let store = Arc::new(FlakyStore::default());
        let (_yjs, hub) = yjs_over(
            &store,
            YjsConfig {
                flush_interval_ms: 500,
                ..Default::default()
            },
        );
        let mut conn = hub.new_connection("c".into(), 1, "u".into(), Arc::new(MockSink::default()));
        conn.join("doc:d".into(), None).await.unwrap();
        let channel = hub.lookup_channel_id("doc:d").unwrap();
        let typist = Typist::new();
        for _ in 0..40 {
            let frame = encode_channel_frame(
                channel,
                channel_frame_kind::YJS_UPDATE,
                &typist.type_text("x"),
            );
            conn.handle_binary(frame).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        // Two seconds of typing: one write every half second or so, not forty.
        let appends = store.appends.load(Ordering::SeqCst);
        assert!((3..=5).contains(&appends), "{appends} writes");
        assert_eq!(stored_text(&store, "doc:d").await, "x".repeat(40));
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_batch_is_written_without_waiting_for_the_interval() {
        let store = Arc::new(FlakyStore::default());
        let (yjs, hub) = yjs_over(
            &store,
            YjsConfig {
                flush_interval_ms: 60_000,
                flush_batch_bytes: 1_000,
                ..Default::default()
            },
        );
        let mut conn = hub.new_connection("c".into(), 1, "u".into(), Arc::new(MockSink::default()));
        conn.join("doc:d".into(), None).await.unwrap();
        let typist = Typist::new();
        yjs.apply_external_update("doc:d", &typist.type_text("small"), true)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.appends.load(Ordering::SeqCst), 0);
        yjs.apply_external_update("doc:d", &typist.type_text(&"y".repeat(2_000)), true)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(store.appends.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn documents_only_the_server_edits_are_compacted() {
        let store = Arc::new(FlakyStore::default());
        let (yjs, _hub) = yjs_over(
            &store,
            YjsConfig {
                compact_after_updates: 5,
                idle_unload_secs: 1,
                ..Default::default()
            },
        );
        let typist = Typist::new();
        for _ in 0..4 {
            yjs.apply_external_update("doc:d", &typist.type_text("a"), true)
                .await
                .unwrap();
        }
        assert_eq!(yjs.metrics().active_rooms, 0, "below the limit nothing is loaded");
        yjs.apply_external_update("doc:d", &typist.type_text("a"), true)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;

        let (_, deltas, _) = store.inner.inspect("doc:d").unwrap();
        assert_eq!(deltas, 0);
        assert_eq!(yjs.metrics().active_rooms, 0);
        assert_eq!(stored_text(&store, "doc:d").await, "aaaaa");
    }

    #[tokio::test(start_paused = true)]
    async fn deleting_a_document_during_a_flush_does_not_bring_it_back() {
        let store = Arc::new(FlakyStore::default());
        let (yjs, _hub) = yjs_over(&store, YjsConfig::default());
        let typist = Typist::new();
        yjs.load_or_get_room("doc:gone").await.unwrap();
        yjs.apply_external_update("doc:gone", &typist.type_text("bye"), true)
            .await
            .unwrap();

        store.append_ms.store(1000, Ordering::SeqCst);
        let flushing = tokio::spawn({
            let yjs = Arc::clone(&yjs);
            async move { yjs.flush_room("doc:gone").await }
        });
        while store.appends.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        yjs.delete_doc("doc:gone").await.unwrap();
        flushing.await.unwrap().unwrap();

        assert!(store.inner.load("doc:gone").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn in_memory_store_metadata_batch_and_read_since_paths() {
        use crate::store::YjsSyncRead;

        let store = InMemoryYjsStore::new();
        let doc = Doc::with_client_id(10);
        let txt = doc.get_or_insert_text("body");
        let seed = {
            let mut txn = doc.transact_mut();
            txt.insert(&mut txn, 0, "Hello");
            txn.encode_update_v1()
        };
        let created = store.create_if_absent("doc:a", &seed).await.unwrap();
        let gen = created.generation.clone();

        // Missing doc omitted, ordering preserved.
        let batch = store
            .metadata_batch(&["doc:missing".into(), "doc:a".into(), "doc:a".into()])
            .await
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].document_name, "doc:a");
        assert_eq!(batch[0].generation, gen);
        assert_eq!(batch[0].seq, 1);
        assert_eq!(batch[0].bytes, seed.len() as u64);

        // Cold doc returns None.
        assert_eq!(
            store.read_since("doc:missing", None, None, 1024).await.unwrap(),
            None
        );

        // Append two deltas.
        let d1 = {
            let mut txn = doc.transact_mut();
            txt.insert(&mut txn, 5, " world");
            txn.encode_update_v1()
        };
        let d2 = {
            let mut txn = doc.transact_mut();
            txt.insert(&mut txn, 11, "!");
            txn.encode_update_v1()
        };
        let (seq1, _) = store.append_update("doc:a", &d1).await.unwrap();
        let (seq2, _) = store.append_update("doc:a", &d2).await.unwrap();
        assert!(seq2 > seq1);

        // Delta-only fast path since seq1 returns only d2 (not full snapshot).
        let read_delta = store
            .read_since("doc:a", Some(&gen), Some(seq1), 65_536)
            .await
            .unwrap()
            .unwrap();
        match read_delta {
            YjsSyncRead::Data {
                generation,
                seq,
                is_full_snapshot,
                payload,
            } => {
                assert_eq!(generation, gen);
                assert_eq!(seq, seq2);
                assert!(!is_full_snapshot);
                assert_eq!(payload.as_ref(), d2.as_slice());
            }
            other => panic!("expected delta Data, got {other:?}"),
        }

        // Up-to-date delta read returns UpToDate.
        let read_noop = store
            .read_since("doc:a", Some(&gen), Some(seq2), 65_536)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            read_noop,
            YjsSyncRead::UpToDate {
                generation: gen.clone(),
                seq: seq2,
            }
        );

        // TooLarge check.
        assert!(matches!(
            store.read_since("doc:a", None, None, 2).await.unwrap(),
            Some(YjsSyncRead::TooLarge { .. })
        ));

        // Wrong generation falls back to full snapshot.
        let read_full = store
            .read_since("doc:a", Some("wrong-gen"), Some(seq2), 65_536)
            .await
            .unwrap()
            .unwrap();
        match read_full {
            YjsSyncRead::Data {
                generation,
                seq,
                is_full_snapshot,
                payload,
            } => {
                assert_eq!(generation, gen);
                assert_eq!(seq, seq2);
                assert!(is_full_snapshot);
                let check = Doc::new();
                check
                    .transact_mut()
                    .apply_update(Update::decode_v1(&payload).unwrap())
                    .unwrap();
                assert_eq!(
                    check.get_or_insert_text("body").get_string(&check.transact()),
                    "Hello world!"
                );
            }
            other => panic!("expected full Data, got {other:?}"),
        }

        // Compact through seq2 -> since_seq < compacted_seq falls back to full snapshot.
        let full_snap = doc
            .transact()
            .encode_state_as_update_v1(&StateVector::default());
        store.compact("doc:a", &full_snap, seq2).await.unwrap();
        let after_compact = store
            .read_since("doc:a", Some(&gen), Some(seq1), 65_536)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            after_compact,
            YjsSyncRead::Data {
                is_full_snapshot: true,
                ..
            }
        ));
    }
}

//! Multiplexed channel hub, canonical room ID assignment, and per-connection dispatch.

use crate::{ChannelError, ChannelModule, ChannelSession, JoinContext, PeerSink};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use thiserror::Error;
use warpsync_protocol::{ChannelId, ServerFrame, SliceId, CHANNEL_FRAME_HEADER_LEN};

/// Default maximum binary frame size (4 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for [`ChannelHub`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelHubConfig {
    /// Maximum allowed byte length of a single incoming binary WebSocket frame.
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: usize,
    /// Maps a channel prefix (e.g. `"doc"`, `"canvas"`, `"thread-presence"`) to the
    /// `slice_auth_sql` rule prefix (e.g. `"item"`, `"thread"`) used to authorize joins.
    ///
    /// When a channel prefix has no alias entry, the channel string itself is passed directly to
    /// `SliceAuthorizer` as a `SliceId`.
    #[serde(default)]
    pub auth_aliases: BTreeMap<String, String>,
}

fn default_max_frame_bytes() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}

impl Default for ChannelHubConfig {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            auth_aliases: BTreeMap::new(),
        }
    }
}

/// Errors encountered while registering channel modules.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ModuleError {
    #[error("channel prefix {prefix:?} is already registered by module {existing:?}")]
    DuplicatePrefix { prefix: String, existing: String },
    #[error("channel module {module:?} registered an empty prefix")]
    EmptyPrefix { module: String },
}

/// Point-in-time snapshot of channel hub counters and active gauges.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelMetricsSnapshot {
    pub active_channels: usize,
    pub joins_total: u64,
    pub leaves_total: u64,
    pub binary_frames_in_total: u64,
    pub binary_bytes_in_total: u64,
    pub revocations_total: u64,
}

#[derive(Default)]
struct ChannelCounters {
    joins_total: AtomicU64,
    leaves_total: AtomicU64,
    binary_frames_in_total: AtomicU64,
    binary_bytes_in_total: AtomicU64,
    revocations_total: AtomicU64,
}

struct IdEntry {
    id: ChannelId,
    refs: usize,
    auth_slice: SliceId,
}

#[derive(Default)]
struct IdRegistry {
    by_name: HashMap<String, IdEntry>,
    by_id: HashMap<ChannelId, String>,
    /// O(1) reverse index from resolved auth `SliceId` (and raw channel name) to active channels
    /// so `POST /internal/revoke` never linearly scans all open rooms.
    by_auth_slice: HashMap<SliceId, Vec<String>>,
}

/// Central registry coordinating [`ChannelModule`]s, canonical [`ChannelId`]s, and revocation.
pub struct ChannelHub {
    config: ChannelHubConfig,
    modules: Vec<Arc<dyn ChannelModule>>,
    prefix_to_module: HashMap<String, usize>,
    next_id: AtomicU32,
    ids: RwLock<IdRegistry>,
    counters: ChannelCounters,
}

impl ChannelHub {
    /// Creates an empty [`ChannelHub`] with the given configuration.
    pub fn new(config: ChannelHubConfig) -> Self {
        Self {
            config,
            modules: Vec::new(),
            prefix_to_module: HashMap::new(),
            next_id: AtomicU32::new(1),
            ids: RwLock::new(IdRegistry::default()),
            counters: ChannelCounters::default(),
        }
    }

    /// Registers a [`ChannelModule`] for all of its declared prefixes.
    ///
    /// Must be called during server construction before sharing the hub behind an `Arc`.
    pub fn register_module(
        &mut self,
        module: Arc<dyn ChannelModule>,
    ) -> Result<(), ModuleError> {
        let idx = self.modules.len();
        for prefix in module.prefixes() {
            if prefix.is_empty() {
                return Err(ModuleError::EmptyPrefix {
                    module: module.name().to_string(),
                });
            }
            if let Some(&existing_idx) = self.prefix_to_module.get(prefix) {
                return Err(ModuleError::DuplicatePrefix {
                    prefix: prefix.clone(),
                    existing: self.modules[existing_idx].name().to_string(),
                });
            }
            self.prefix_to_module.insert(prefix.clone(), idx);
        }
        self.modules.push(module);
        Ok(())
    }

    /// Returns the configured maximum binary frame length in bytes.
    pub fn max_frame_bytes(&self) -> usize {
        self.config.max_frame_bytes
    }

    /// Returns all registered modules (e.g. for mounting internal HTTP routes or shutting down).
    pub fn modules(&self) -> &[Arc<dyn ChannelModule>] {
        &self.modules
    }

    /// Resolves the [`SliceId`] to authorize against `SliceAuthorizer` for `channel`.
    ///
    /// Applies `config.auth_aliases` when the channel's prefix is aliased (e.g. `"doc:uuid"` ->
    /// `SliceId("item:uuid")`), otherwise returns `SliceId(channel)`.
    pub fn auth_slice_for(&self, channel: &str) -> SliceId {
        if let Some((prefix, rest)) = channel.split_once(':') {
            if let Some(target_prefix) = self.config.auth_aliases.get(prefix) {
                return SliceId::new(format!("{target_prefix}:{rest}"));
            }
        } else if let Some(target) = self.config.auth_aliases.get(channel) {
            return SliceId::new(target.clone());
        }
        SliceId::new(channel.to_string())
    }

    /// Returns all active channel names matching `slice` directly or via `auth_aliases` in O(1).
    pub fn active_channels_for_slice(&self, slice: &SliceId) -> Vec<String> {
        let guard = self
            .ids
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut out = guard
            .by_auth_slice
            .get(slice)
            .cloned()
            .unwrap_or_default();
        if guard.by_name.contains_key(&slice.0) && !out.iter().any(|n| n == &slice.0) {
            out.push(slice.0.clone());
        }
        out
    }

    /// Resolves the module owning `channel` based on its prefix before `:`.
    pub fn resolve_module(&self, channel: &str) -> Option<&Arc<dyn ChannelModule>> {
        let prefix = channel.split_once(':').map(|(p, _)| p).unwrap_or(channel);
        self.prefix_to_module
            .get(prefix)
            .map(|&idx| &self.modules[idx])
    }

    /// Acquires (or increments the refcount of) the canonical [`ChannelId`] for `channel`.
    pub fn acquire_channel_id(&self, channel: &str) -> ChannelId {
        let auth_slice = self.auth_slice_for(channel);
        let mut guard = self
            .ids
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = guard.by_name.get_mut(channel) {
            entry.refs += 1;
            return entry.id;
        }
        let id = loop {
            let candidate = self.next_id.fetch_add(1, Ordering::Relaxed);
            if candidate != 0 && !guard.by_id.contains_key(&candidate) {
                break candidate;
            }
        };
        guard.by_name.insert(
            channel.to_string(),
            IdEntry {
                id,
                refs: 1,
                auth_slice: auth_slice.clone(),
            },
        );
        guard.by_id.insert(id, channel.to_string());
        guard
            .by_auth_slice
            .entry(auth_slice)
            .or_default()
            .push(channel.to_string());
        id
    }

    /// Releases one reference to `channel`'s canonical [`ChannelId`], freeing the ID when unused.
    pub fn release_channel_id(&self, channel: &str) {
        let mut guard = self
            .ids
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let should_remove = match guard.by_name.get_mut(channel) {
            Some(entry) => {
                entry.refs = entry.refs.saturating_sub(1);
                entry.refs == 0
            }
            None => false,
        };
        if should_remove {
            if let Some(removed) = guard.by_name.remove(channel) {
                guard.by_id.remove(&removed.id);
                if let Some(names) = guard.by_auth_slice.get_mut(&removed.auth_slice) {
                    names.retain(|n| n != channel);
                    if names.is_empty() {
                        guard.by_auth_slice.remove(&removed.auth_slice);
                    }
                }
            }
        }
    }

    /// Looks up the active canonical [`ChannelId`] for `channel`, if any peer is currently joined.
    pub fn lookup_channel_id(&self, channel: &str) -> Option<ChannelId> {
        let guard = self
            .ids
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.by_name.get(channel).map(|e| e.id)
    }

    /// Revokes every active channel matching `slice` (directly or via `auth_aliases`).
    pub fn revoke_slice(&self, slice: &SliceId, client_id: Option<&str>) {
        let targets = self.active_channels_for_slice(slice);
        if targets.is_empty() {
            // Still notify the owning module directly in case it tracks non-joined state.
            if let Some(module) = self.resolve_module(&slice.0) {
                module.revoke(&slice.0, client_id);
            }
            return;
        }
        self.counters
            .revocations_total
            .fetch_add(targets.len() as u64, Ordering::Relaxed);
        for channel in targets {
            if let Some(module) = self.resolve_module(&channel) {
                module.revoke(&channel, client_id);
            }
        }
    }

    /// Revokes active channels matching `slice` (directly or via `auth_aliases`) only for
    /// connections authenticated as `subject`, leaving other subjects uninterrupted.
    pub fn revoke_slice_for_subject(&self, slice: &SliceId, subject: &str) {
        let targets = self.active_channels_for_slice(slice);
        if targets.is_empty() {
            if let Some(module) = self.resolve_module(&slice.0) {
                module.revoke_for_subject(&slice.0, subject);
            }
            return;
        }
        self.counters
            .revocations_total
            .fetch_add(targets.len() as u64, Ordering::Relaxed);
        for channel in targets {
            if let Some(module) = self.resolve_module(&channel) {
                module.revoke_for_subject(&channel, subject);
            }
        }
    }

    /// Detaches and revokes every active channel session across all registered modules for
    /// `subject`, leaving other subjects uninterrupted.
    pub fn revoke_subject(&self, subject: &str) {
        if !self.modules.is_empty() {
            self.counters
                .revocations_total
                .fetch_add(1, Ordering::Relaxed);
        }
        for module in &self.modules {
            module.revoke_subject(subject);
        }
    }

    /// Detaches and revokes every active channel session across all registered modules for
    /// `client_id`, leaving other clients uninterrupted.
    pub fn revoke_client(&self, client_id: &str) {
        if !self.modules.is_empty() {
            self.counters
                .revocations_total
                .fetch_add(1, Ordering::Relaxed);
        }
        for module in &self.modules {
            module.revoke_client(client_id);
        }
    }

    /// Calls `shutdown()` on every registered module.
    pub async fn shutdown(&self) {
        for module in &self.modules {
            module.shutdown().await;
        }
    }

    /// Returns a point-in-time metrics snapshot (zero user data).
    pub fn metrics(&self) -> ChannelMetricsSnapshot {
        let active_channels = self
            .ids
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .by_name
            .len();
        ChannelMetricsSnapshot {
            active_channels,
            joins_total: self.counters.joins_total.load(Ordering::Relaxed),
            leaves_total: self.counters.leaves_total.load(Ordering::Relaxed),
            binary_frames_in_total: self
                .counters
                .binary_frames_in_total
                .load(Ordering::Relaxed),
            binary_bytes_in_total: self
                .counters
                .binary_bytes_in_total
                .load(Ordering::Relaxed),
            revocations_total: self.counters.revocations_total.load(Ordering::Relaxed),
        }
    }

    /// Creates a per-connection channel table owned by one WebSocket reader task.
    pub fn new_connection(
        self: &Arc<Self>,
        client_id: String,
        connection_id: u64,
        subject: String,
        peer: Arc<dyn PeerSink>,
    ) -> ConnectionChannels {
        ConnectionChannels {
            hub: Arc::clone(self),
            client_id,
            connection_id,
            subject,
            peer,
            by_id: HashMap::new(),
            by_name: HashMap::new(),
        }
    }
}

struct ActiveJoin {
    channel: String,
    session: Arc<dyn ChannelSession>,
}

/// Per-connection joined channel table owned exclusively by one WebSocket reader task.
///
/// Because it is task-local (no shared mutex), incoming `Message::Binary` frames dispatch in
/// O(1) with zero lock contention and zero string allocation. Dropping this struct automatically
/// leaves every joined channel and releases all canonical channel IDs.
pub struct ConnectionChannels {
    hub: Arc<ChannelHub>,
    client_id: String,
    connection_id: u64,
    subject: String,
    peer: Arc<dyn PeerSink>,
    by_id: HashMap<ChannelId, ActiveJoin>,
    by_name: HashMap<String, ChannelId>,
}

impl ConnectionChannels {
    /// Joins `channel` on this connection (idempotent if already joined).
    ///
    /// Caller must have already verified authorization via `SliceAuthorizer` against
    /// `hub.auth_slice_for(&channel)`.
    pub async fn join(
        &mut self,
        channel: String,
        meta: Option<serde_json::Value>,
    ) -> Result<(), ChannelError> {
        if let Some(&existing_id) = self.by_name.get(&channel) {
            let still_active = self
                .by_id
                .get(&existing_id)
                .map(|a| a.session.is_active())
                .unwrap_or(false);
            if still_active {
                self.peer.try_send_frame(ServerFrame::ChannelJoined {
                    channel,
                    channel_id: existing_id,
                    meta: None,
                });
                return Ok(());
            }
            // Previous session was revoked server-side; evict stale table entry before rejoining.
            self.leave(existing_id);
        }

        let module = self
            .hub
            .resolve_module(&channel)
            .ok_or_else(|| ChannelError::UnknownChannel(channel.clone()))?
            .clone();

        let channel_id = self.hub.acquire_channel_id(&channel);
        let ctx = JoinContext {
            channel: channel.clone(),
            channel_id,
            client_id: self.client_id.clone(),
            connection_id: self.connection_id,
            subject: self.subject.clone(),
            peer: Arc::clone(&self.peer),
            meta,
        };

        let accepted = match module.join(ctx).await {
            Ok(accepted) => accepted,
            Err(err) => {
                self.hub.release_channel_id(&channel);
                return Err(err);
            }
        };

        self.by_name.insert(channel.clone(), channel_id);
        self.by_id.insert(
            channel_id,
            ActiveJoin {
                channel: channel.clone(),
                session: accepted.session,
            },
        );
        self.hub.counters.joins_total.fetch_add(1, Ordering::Relaxed);

        self.peer.try_send_frame(ServerFrame::ChannelJoined {
            channel,
            channel_id,
            meta: accepted.meta,
        });
        for frame in accepted.initial_frames {
            self.peer.try_send_binary(frame);
        }
        Ok(())
    }

    /// Leaves `channel_id` on this connection (idempotent).
    pub fn leave(&mut self, channel_id: ChannelId) {
        if let Some(active) = self.by_id.remove(&channel_id) {
            self.by_name.remove(&active.channel);
            active.session.on_leave();
            self.hub.release_channel_id(&active.channel);
            self.hub
                .counters
                .leaves_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Synchronous zero-allocation hot path for incoming `Message::Binary`.
    pub fn handle_binary(&mut self, raw: Bytes) -> Result<(), (Option<ChannelId>, ChannelError)> {
        let len = raw.len();
        let max = self.hub.max_frame_bytes();
        if len > max {
            return Err((
                None,
                ChannelError::FrameTooLarge { size: len, max },
            ));
        }
        if len < CHANNEL_FRAME_HEADER_LEN {
            return Err((
                None,
                ChannelError::InvalidFrame(format!(
                    "binary frame too short: {len} bytes"
                )),
            ));
        }
        let channel_id = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let kind = raw[4];

        self.hub
            .counters
            .binary_frames_in_total
            .fetch_add(1, Ordering::Relaxed);
        self.hub
            .counters
            .binary_bytes_in_total
            .fetch_add(len as u64, Ordering::Relaxed);

        let Some(active) = self.by_id.get(&channel_id) else {
            return Err((
                Some(channel_id),
                ChannelError::InvalidFrame(format!(
                    "channel_id {channel_id} is not joined on this connection",
                )),
            ));
        };
        if !active.session.is_active() {
            self.leave(channel_id);
            return Err((
                Some(channel_id),
                ChannelError::Forbidden("channel session was revoked".into()),
            ));
        }

        let payload = raw.slice(CHANNEL_FRAME_HEADER_LEN..);
        active
            .session
            .on_binary(kind, payload, raw)
            .map_err(|err| (Some(channel_id), err))
    }
}

impl Drop for ConnectionChannels {
    fn drop(&mut self) {
        let drained: Vec<ActiveJoin> = self.by_id.drain().map(|(_, v)| v).collect();
        self.by_name.clear();
        let count = drained.len() as u64;
        for active in drained {
            active.session.on_leave();
            self.hub.release_channel_id(&active.channel);
        }
        if count > 0 {
            self.hub
                .counters
                .leaves_total
                .fetch_add(count, Ordering::Relaxed);
        }
    }
}

//! Generic zero-copy multiplexed binary channels and ephemeral pub/sub rooms for WarpSync.
//!
//! `warpsync-channels` provides the modular extension seam that lets first-party modules
//! (such as `warpsync-yjs` and the built-in [`EphemeralModule`]) or custom Rust modules share
//! WarpSync's authenticated WebSocket, `SliceAuthorizer`, and `/internal/revoke` lifecycle
//! with zero runtime overhead on the relational SQL slice-sync hot path.

pub mod ephemeral;
pub mod hub;

use bytes::Bytes;
use std::sync::Arc;
use thiserror::Error;
use warpsync_protocol::{BoxFuture, ChannelId, ServerFrame};

pub use ephemeral::{EphemeralConfig, EphemeralModule};
pub use hub::{
    ChannelHub, ChannelHubConfig, ChannelMetricsSnapshot, ConnectionChannels, ModuleError,
};

/// Errors returned by channel join or binary frame handling.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ChannelError {
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("unknown channel prefix for {0:?}")]
    UnknownChannel(String),
    #[error("channel frame too large: {size} bytes exceeds limit {max}")]
    FrameTooLarge { size: usize, max: usize },
    #[error("invalid channel frame: {0}")]
    InvalidFrame(String),
    #[error("channel {code}: {message}")]
    Custom {
        code: String,
        message: String,
        meta: Option<serde_json::Value>,
    },
    #[error("internal channel error: {0}")]
    Internal(String),
}

impl ChannelError {
    /// Wire error code emitted in `ServerFrame::ChannelError`.
    pub fn code(&self) -> &str {
        match self {
            ChannelError::Forbidden(_) => "forbidden",
            ChannelError::UnknownChannel(_) => "unknown_channel",
            ChannelError::FrameTooLarge { .. } => "frame_too_large",
            ChannelError::InvalidFrame(_) => "invalid_frame",
            ChannelError::Custom { code, .. } => code.as_str(),
            ChannelError::Internal(_) => "internal_error",
        }
    }

    /// Optional structured metadata emitted in `ServerFrame::ChannelError`.
    pub fn meta(&self) -> Option<serde_json::Value> {
        match self {
            ChannelError::Custom { meta, .. } => meta.clone(),
            _ => None,
        }
    }
}

/// Non-blocking outbound sink feeding a connected WebSocket's writer queue.
///
/// Implemented directly over `warpsync-server`'s `mpsc::Sender<OutboundFrame>` so binary
/// broadcasts require zero extra tasks, zero channel hops, and zero memcpy.
pub trait PeerSink: Send + Sync {
    /// Enqueues a pre-encoded zero-copy binary frame (`[channel_id: u32 LE][kind: u8][payload]`).
    /// Returns `false` if the peer's outbound queue is full or closed.
    fn try_send_binary(&self, frame: Bytes) -> bool;

    /// Enqueues a structured control frame (`ServerFrame::ChannelRevoked`, `ChannelError`, etc.).
    /// Returns `false` if the peer's outbound queue is full or closed.
    fn try_send_frame(&self, frame: ServerFrame) -> bool;

    /// Disconnects a slow or unrecoverable consumer so its client reconnects and resyncs cleanly.
    ///
    /// Reliable stateful modules (such as `warpsync-yjs`) call this when `try_send_binary` fails
    /// on a required state delta so a peer never silently diverges; best-effort ephemeral modules
    /// simply drop frames without disconnecting.
    fn disconnect(&self) {}
}

/// Metadata supplied to [`ChannelModule::join`] after authentication and slice authorization pass.
pub struct JoinContext {
    pub channel: String,
    pub channel_id: ChannelId,
    pub client_id: String,
    pub connection_id: u64,
    pub subject: String,
    pub peer: Arc<dyn PeerSink>,
    pub meta: Option<serde_json::Value>,
}

/// Result returned by [`ChannelModule::join`] when a peer is admitted to a channel.
pub struct JoinAccepted {
    /// Direct session handle stored in the connection's local `channel_id` table for O(1)
    /// lock-free binary frame dispatch.
    pub session: Arc<dyn ChannelSession>,
    /// Optional metadata returned to the client inside `ServerFrame::ChannelJoined`.
    pub meta: Option<serde_json::Value>,
    /// Optional binary frames flushed immediately after `ServerFrame::ChannelJoined`
    /// (e.g. a server-initiated Yjs SyncStep1 to eliminate an extra round-trip).
    pub initial_frames: Vec<Bytes>,
}

/// Per-connection handle for one joined channel.
///
/// [`ChannelSession::on_binary`] is intentionally synchronous so the binary frame hot path
/// allocates zero `BoxFuture`s; modules perform fast in-memory work inline and hand off durable
/// persistence or webhooks to background Tokio tasks.
pub trait ChannelSession: Send + Sync {
    /// Handles an incoming binary frame for this joined channel.
    ///
    /// Receives both the decoded `(kind, payload)` and the original framed `raw` `Bytes` buffer
    /// (`[channel_id: u32 LE][kind: u8][payload]`) so pure relay frames (`EPHEMERAL_BROADCAST`,
    /// `YJS_UPDATE`, `YJS_AWARENESS`, `YJS_STATELESS`) can fan out zero-copy via `raw.clone()`
    /// without re-allocating or re-encoding the 5-byte header.
    fn on_binary(&self, kind: u8, payload: Bytes, raw: Bytes) -> Result<(), ChannelError>;

    /// Returns `false` once the session has been revoked or left so per-connection dispatch
    /// immediately rejects stray frames and allows clean rejoin after re-authorization.
    fn is_active(&self) -> bool {
        true
    }

    /// Called when the peer explicitly leaves the channel, is revoked, or disconnects.
    /// Must be idempotent.
    fn on_leave(&self);
}

/// Pluggable server module owning one or more colon-delimited channel prefixes.
///
/// Modules are composed statically at startup (or via `ServerBuilder`) so there is no dynamic
/// plugin ABI overhead, while keeping WarpSync core decoupled from Yjs or application protocols.
pub trait ChannelModule: Send + Sync {
    /// Human-readable module name for logging and metrics (e.g. `"ephemeral"`, `"yjs"`).
    fn name(&self) -> &'static str;

    /// Channel prefixes owned by this module (the segment before `:`, e.g. `"table"`, `"doc"`).
    fn prefixes(&self) -> &[String];

    /// Admits an already-authorized peer to `ctx.channel`.
    fn join(&self, ctx: JoinContext) -> BoxFuture<'_, Result<JoinAccepted, ChannelError>>;

    /// Revokes active sessions on `channel` (for one `client_id`, or all peers when `None`).
    /// Implementations should emit `ServerFrame::ChannelRevoked` to kicked peers and clean up state.
    fn revoke(&self, channel: &str, client_id: Option<&str>);

    /// Revokes active sessions on `channel` for a specific authenticated `subject`.
    ///
    /// Implementations should emit `ServerFrame::ChannelRevoked` to matching peers and leave all
    /// other subjects in `channel` uninterrupted. Defaults to revoking all peers on `channel` as
    /// a safe fail-closed fallback.
    fn revoke_for_subject(&self, channel: &str, _subject: &str) {
        self.revoke(channel, None);
    }

    /// Detaches and revokes every active session across all channels owned by this module for
    /// `subject`, leaving all other subjects uninterrupted.
    fn revoke_subject(&self, _subject: &str) {}

    /// Detaches and revokes every active session across all channels owned by this module for
    /// `client_id`, leaving all other clients uninterrupted.
    fn revoke_client(&self, _client_id: &str) {}

    /// Optional internal Axum routes mounted under `/internal/...` (protected by `internal_secret`).
    fn internal_routes(&self) -> Option<axum::Router> {
        None
    }

    /// Optional graceful shutdown hook (e.g. flushing buffered updates before process exit).
    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

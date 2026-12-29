//! Stateless ephemeral pub/sub channel module for presence, cursors, and live notifications.

use crate::{ChannelError, ChannelModule, ChannelSession, JoinAccepted, JoinContext, PeerSink};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use warpsync_protocol::{
    channel_frame_kind, encode_channel_frame, BoxFuture, ChannelId, ServerFrame,
};

/// Optional webhook invoked asynchronously when a client sends an ephemeral frame.
///
/// Useful when a stateless backend (such as Matter's `tableLiveQueries`) wants to handle
/// client-to-server subscription messages and push replies back via
/// `POST /internal/channels/{channel}/send`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EphemeralConfig {
    /// Channel prefixes handled as stateless ephemeral rooms (e.g. `["table", "thread-presence"]`).
    #[serde(default)]
    pub prefixes: Vec<String>,
    /// Optional webhook URL receiving `{ channel, client_id, subject, kind, payload_utf8?, payload_b64? }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inbound_webhook_url: Option<String>,
    /// Optional bearer secret sent as `Authorization: Bearer <secret>` to `inbound_webhook_url`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_secret: Option<String>,
    /// Timeout for webhook requests in milliseconds (default 5000).
    #[serde(default = "default_webhook_timeout_ms")]
    pub webhook_timeout_ms: u64,
}

fn default_webhook_timeout_ms() -> u64 {
    5000
}

impl Default for EphemeralConfig {
    fn default() -> Self {
        Self {
            prefixes: Vec::new(),
            inbound_webhook_url: None,
            webhook_secret: None,
            webhook_timeout_ms: default_webhook_timeout_ms(),
        }
    }
}

struct EphemeralPeer {
    client_id: String,
    connection_id: u64,
    subject: String,
    sink: Arc<dyn PeerSink>,
    active: Arc<AtomicBool>,
}

struct EphemeralRoom {
    channel_id: ChannelId,
    peers: Vec<EphemeralPeer>,
}

type EphemeralRoomMap = HashMap<String, Arc<RwLock<EphemeralRoom>>>;

/// Stateless in-memory pub/sub channel module with zero-copy `Bytes::clone()` fan-out.
pub struct EphemeralModule {
    config: EphemeralConfig,
    rooms: Arc<RwLock<EphemeralRoomMap>>,
    http_client: Option<reqwest::Client>,
}

impl EphemeralModule {
    /// Creates a new [`EphemeralModule`] for `config.prefixes`.
    pub fn new(config: EphemeralConfig) -> Self {
        let http_client = config.inbound_webhook_url.as_ref().map(|_| {
            reqwest::Client::builder()
                .timeout(Duration::from_millis(config.webhook_timeout_ms.max(100)))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new())
        });
        Self {
            config,
            rooms: Arc::new(RwLock::new(HashMap::new())),
            http_client,
        }
    }

    /// Sends a binary frame from the server (or an internal HTTP endpoint) to peers in `channel`.
    ///
    /// When `target_client_id` is `Some`, delivers only to that client; otherwise broadcasts
    /// zero-copy to every peer currently in `channel`. Returns the number of peers notified.
    pub fn send_from_server(
        &self,
        channel: &str,
        kind: u8,
        payload: &[u8],
        target_client_id: Option<&str>,
    ) -> usize {
        let room = {
            let guard = self
                .rooms
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.get(channel).cloned()
        };
        let Some(room) = room else {
            return 0;
        };
        let room = room
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if room.peers.is_empty() {
            return 0;
        }
        let encoded = encode_channel_frame(room.channel_id, kind, payload);
        let mut delivered = 0usize;
        for peer in &room.peers {
            if let Some(target) = target_client_id {
                if peer.client_id != target {
                    continue;
                }
            }
            if peer.sink.try_send_binary(encoded.clone()) {
                delivered += 1;
            }
        }
        delivered
    }

    /// Returns the number of currently active ephemeral rooms (for tests/diagnostics).
    pub fn active_room_count(&self) -> usize {
        self.rooms
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    fn revoke_matching(&self, channel: &str, mut predicate: impl FnMut(&EphemeralPeer) -> bool) {
        let mut rooms_guard = self
            .rooms
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(room) = rooms_guard.get(channel).cloned() else {
            return;
        };
        let empty = {
            let mut room_guard = room
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let channel_id = room_guard.channel_id;
            let mut remaining = Vec::with_capacity(room_guard.peers.len());
            for peer in room_guard.peers.drain(..) {
                if predicate(&peer) {
                    peer.active.store(false, Ordering::Release);
                    peer.sink.try_send_frame(ServerFrame::ChannelRevoked {
                        channel: channel.to_string(),
                        channel_id,
                        reason: Some("revoked".into()),
                    });
                } else {
                    remaining.push(peer);
                }
            }
            let empty = remaining.is_empty();
            room_guard.peers = remaining;
            empty
        };
        if empty {
            rooms_guard.remove(channel);
        }
    }

    fn revoke_all_matching(&self, mut predicate: impl FnMut(&EphemeralPeer) -> bool) {
        let mut rooms_guard = self
            .rooms
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut empty_channels = Vec::new();
        for (channel, room) in rooms_guard.iter() {
            let mut room_guard = room
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let channel_id = room_guard.channel_id;
            let mut remaining = Vec::with_capacity(room_guard.peers.len());
            for peer in room_guard.peers.drain(..) {
                if predicate(&peer) {
                    peer.active.store(false, Ordering::Release);
                    peer.sink.try_send_frame(ServerFrame::ChannelRevoked {
                        channel: channel.clone(),
                        channel_id,
                        reason: Some("revoked".into()),
                    });
                } else {
                    remaining.push(peer);
                }
            }
            let empty = remaining.is_empty();
            room_guard.peers = remaining;
            if empty {
                empty_channels.push(channel.clone());
            }
        }
        for channel in empty_channels {
            rooms_guard.remove(&channel);
        }
    }
}

struct EphemeralSession {
    channel: String,
    channel_id: ChannelId,
    client_id: String,
    connection_id: u64,
    subject: String,
    rooms: Arc<RwLock<EphemeralRoomMap>>,
    /// Direct handle to this channel's room so `on_binary` never acquires the global `rooms` map
    /// lock or hashes the channel name.
    room: Arc<RwLock<EphemeralRoom>>,
    active: Arc<AtomicBool>,
    webhook: Option<WebhookTarget>,
}

#[derive(Clone)]
struct WebhookTarget {
    url: String,
    secret: Option<String>,
    client: reqwest::Client,
}

#[derive(Serialize)]
struct InboundWebhookPayload {
    channel: String,
    client_id: String,
    subject: String,
    kind: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_utf8: Option<String>,
    payload_bytes: Vec<u8>,
}

impl ChannelSession for EphemeralSession {
    fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    fn on_binary(&self, kind: u8, payload: Bytes, raw: Bytes) -> Result<(), ChannelError> {
        if !self.active.load(Ordering::Acquire) {
            return Err(ChannelError::Forbidden("channel revoked".into()));
        }
        if kind == channel_frame_kind::EPHEMERAL_DIRECT {
            if payload.len() < 2 {
                return Err(ChannelError::InvalidFrame(
                    "direct ephemeral frame missing target length".into(),
                ));
            }
            let target_len = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            if payload.len() < 2 + target_len {
                return Err(ChannelError::InvalidFrame(
                    "direct ephemeral frame truncated target_client_id".into(),
                ));
            }
            let target_id = std::str::from_utf8(&payload[2..2 + target_len]).map_err(|_| {
                ChannelError::InvalidFrame("direct ephemeral target_client_id is not UTF-8".into())
            })?;
            let body = &payload[2 + target_len..];
            let encoded = encode_channel_frame(self.channel_id, kind, body);
            let room = self
                .room
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for peer in &room.peers {
                if peer.client_id == target_id && peer.connection_id != self.connection_id {
                    peer.sink.try_send_binary(encoded.clone());
                }
            }
            return Ok(());
        }

        // Standard zero-copy broadcast directly from the already-framed incoming `Bytes` buffer:
        // zero allocations, zero memcpy, zero global map lock, and zero string hashing.
        {
            let room = self
                .room
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for peer in &room.peers {
                if peer.connection_id != self.connection_id {
                    peer.sink.try_send_binary(raw.clone());
                }
            }
        }

        // Optional async webhook notification for stateless server-side listeners.
        if let Some(ref target) = self.webhook {
            let target = target.clone();
            let body = InboundWebhookPayload {
                channel: self.channel.clone(),
                client_id: self.client_id.clone(),
                subject: self.subject.clone(),
                kind,
                payload_utf8: std::str::from_utf8(&payload).ok().map(str::to_string),
                payload_bytes: payload.to_vec(),
            };
            tokio::spawn(async move {
                let mut req = target.client.post(&target.url).json(&body);
                if let Some(ref secret) = target.secret {
                    req = req.bearer_auth(secret);
                }
                if let Err(err) = req.send().await {
                    tracing::warn!(
                        error = %err,
                        url = %target.url,
                        "ephemeral inbound webhook failed"
                    );
                }
            });
        }

        Ok(())
    }

    fn on_leave(&self) {
        self.active.store(false, Ordering::Release);
        // Consistent lock order: `rooms` -> `room` (matches `join` and `revoke`).
        let mut rooms_guard = self
            .rooms
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let empty = {
            let mut room_guard = self
                .room
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            room_guard
                .peers
                .retain(|p| p.connection_id != self.connection_id);
            room_guard.peers.is_empty()
        };
        if empty {
            if let Some(current) = rooms_guard.get(&self.channel) {
                if Arc::ptr_eq(current, &self.room) {
                    rooms_guard.remove(&self.channel);
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct SendQuery {
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    kind: Option<u8>,
}

#[derive(Serialize)]
struct SendResponse {
    ok: bool,
    delivered: usize,
}

async fn internal_send_handler(
    State(rooms): State<Arc<RwLock<EphemeralRoomMap>>>,
    Path(channel): Path<String>,
    Query(query): Query<SendQuery>,
    body: Bytes,
) -> impl IntoResponse {
    let kind = query.kind.unwrap_or(channel_frame_kind::YJS_STATELESS);
    let room = {
        let guard = rooms
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.get(&channel).cloned()
    };
    let delivered = if let Some(room) = room {
        let room = room
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if room.peers.is_empty() {
            0
        } else {
            let encoded = encode_channel_frame(room.channel_id, kind, &body);
            let mut count = 0usize;
            for peer in &room.peers {
                if let Some(ref target) = query.client_id {
                    if &peer.client_id != target {
                        continue;
                    }
                }
                if peer.sink.try_send_binary(encoded.clone()) {
                    count += 1;
                }
            }
            count
        }
    } else {
        0
    };
    (
        StatusCode::OK,
        Json(SendResponse {
            ok: true,
            delivered,
        }),
    )
}

impl ChannelModule for EphemeralModule {
    fn name(&self) -> &'static str {
        "ephemeral"
    }

    fn prefixes(&self) -> &[String] {
        &self.config.prefixes
    }

    fn join(&self, ctx: JoinContext) -> BoxFuture<'_, Result<JoinAccepted, ChannelError>> {
        Box::pin(async move {
            let active = Arc::new(AtomicBool::new(true));
            let room = {
                let mut rooms_guard = self
                    .rooms
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let room = rooms_guard
                    .entry(ctx.channel.clone())
                    .or_insert_with(|| {
                        Arc::new(RwLock::new(EphemeralRoom {
                            channel_id: ctx.channel_id,
                            peers: Vec::new(),
                        }))
                    })
                    .clone();
                {
                    let mut room_guard = room
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    room_guard.channel_id = ctx.channel_id;
                    room_guard
                        .peers
                        .retain(|p| p.connection_id != ctx.connection_id);
                    room_guard.peers.push(EphemeralPeer {
                        client_id: ctx.client_id.clone(),
                        connection_id: ctx.connection_id,
                        subject: ctx.subject.clone(),
                        sink: ctx.peer,
                        active: Arc::clone(&active),
                    });
                }
                room
            };

            let webhook = self
                .config
                .inbound_webhook_url
                .as_ref()
                .zip(self.http_client.as_ref())
                .map(|(url, client)| WebhookTarget {
                    url: url.clone(),
                    secret: self.config.webhook_secret.clone(),
                    client: client.clone(),
                });

            let session: Arc<dyn ChannelSession> = Arc::new(EphemeralSession {
                channel: ctx.channel,
                channel_id: ctx.channel_id,
                client_id: ctx.client_id,
                connection_id: ctx.connection_id,
                subject: ctx.subject,
                rooms: Arc::clone(&self.rooms),
                room,
                active,
                webhook,
            });

            Ok(JoinAccepted {
                session,
                meta: None,
                initial_frames: Vec::new(),
            })
        })
    }

    fn revoke(&self, channel: &str, client_id: Option<&str>) {
        self.revoke_matching(channel, |peer| {
            client_id.is_none_or(|cid| peer.client_id == cid)
        });
    }

    fn revoke_for_subject(&self, channel: &str, subject: &str) {
        self.revoke_matching(channel, |peer| peer.subject == subject);
    }

    fn revoke_subject(&self, subject: &str) {
        self.revoke_all_matching(|peer| peer.subject == subject);
    }

    fn revoke_client(&self, client_id: &str) {
        self.revoke_all_matching(|peer| peer.client_id == client_id);
    }

    fn internal_routes(&self) -> Option<Router> {
        Some(
            Router::new()
                .route("/channels/{channel}/send", post(internal_send_handler))
                .with_state(Arc::clone(&self.rooms)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChannelHub, ChannelHubConfig};
    use std::sync::Mutex;
    use warpsync_protocol::{BinaryChannelFrame, SliceId};

    #[derive(Default)]
    struct MockSink {
        binaries: Mutex<Vec<Bytes>>,
        frames: Mutex<Vec<ServerFrame>>,
    }

    impl PeerSink for MockSink {
        fn try_send_binary(&self, frame: Bytes) -> bool {
            self.binaries.lock().unwrap().push(frame);
            true
        }

        fn try_send_frame(&self, frame: ServerFrame) -> bool {
            self.frames.lock().unwrap().push(frame);
            true
        }
    }

    #[tokio::test]
    async fn ephemeral_zero_copy_broadcast_direct_and_revoke() {
        let ephemeral = Arc::new(EphemeralModule::new(EphemeralConfig {
            prefixes: vec!["table".into(), "thread-presence".into()],
            ..Default::default()
        }));

        let mut hub_cfg = ChannelHubConfig::default();
        hub_cfg
            .auth_aliases
            .insert("thread-presence".into(), "thread".into());
        let mut hub = ChannelHub::new(hub_cfg);
        hub.register_module(ephemeral.clone()).unwrap();
        let hub = Arc::new(hub);

        assert_eq!(
            hub.auth_slice_for("thread-presence:t1"),
            SliceId::new("thread:t1")
        );
        assert_eq!(hub.auth_slice_for("table:tb1"), SliceId::new("table:tb1"));

        let sink_a = Arc::new(MockSink::default());
        let sink_b = Arc::new(MockSink::default());
        let mut conn_a = hub.new_connection("client-a".into(), 1, "u1".into(), sink_a.clone());
        let mut conn_b = hub.new_connection("client-b".into(), 2, "u2".into(), sink_b.clone());

        conn_a.join("table:tb1".into(), None).await.unwrap();
        conn_b.join("table:tb1".into(), None).await.unwrap();

        let ch_id = hub.lookup_channel_id("table:tb1").unwrap();
        // Both peers received the exact same canonical channel_id.
        let joined_a = sink_a.frames.lock().unwrap().clone();
        let joined_b = sink_b.frames.lock().unwrap().clone();
        assert_eq!(
            joined_a[0],
            ServerFrame::ChannelJoined {
                channel: "table:tb1".into(),
                channel_id: ch_id,
                meta: None,
            }
        );
        assert_eq!(joined_a[0], joined_b[0]);

        // Broadcast from A reaches B (not A).
        let msg = encode_channel_frame(ch_id, channel_frame_kind::EPHEMERAL_BROADCAST, b"cursor:1");
        conn_a.handle_binary(msg).unwrap();
        assert!(sink_a.binaries.lock().unwrap().is_empty());
        let got_b = sink_b.binaries.lock().unwrap().pop().unwrap();
        let decoded = BinaryChannelFrame::decode(got_b).unwrap();
        assert_eq!(decoded.channel_id, ch_id);
        assert_eq!(decoded.payload.as_ref(), b"cursor:1");

        // Server push reaches only target client when client_id is set.
        let delivered = ephemeral.send_from_server(
            "table:tb1",
            channel_frame_kind::YJS_STATELESS,
            b"{\"invalidate\":[\"s1\"]}",
            Some("client-a"),
        );
        assert_eq!(delivered, 1);
        assert_eq!(sink_a.binaries.lock().unwrap().len(), 1);
        assert!(sink_b.binaries.lock().unwrap().is_empty());

        // Revoking slice kicks both peers cleanly, rejects stray binary frames, and allows clean rejoin.
        hub.revoke_slice(&SliceId::new("table:tb1"), None);
        assert_eq!(ephemeral.active_room_count(), 0);
        assert!(matches!(
            sink_a.frames.lock().unwrap().last(),
            Some(ServerFrame::ChannelRevoked { .. })
        ));
        let stray = encode_channel_frame(ch_id, channel_frame_kind::EPHEMERAL_BROADCAST, b"sneaky");
        let (_, stray_err) = conn_a.handle_binary(stray).unwrap_err();
        assert_eq!(stray_err.code(), "forbidden");

        // Rejoining on the same connection after re-authorization works cleanly.
        conn_a.join("table:tb1".into(), None).await.unwrap();
        assert_eq!(ephemeral.active_room_count(), 1);
    }
}

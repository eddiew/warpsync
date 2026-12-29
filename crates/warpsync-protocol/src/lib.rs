use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use thiserror::Error;

/// Current WarpSync wire protocol version.
///
/// Version 2 added [`ServerFrame::CaughtUp`]. Version 3 added [`ServerFrame::SnapshotPart`], which
/// lets an interrupted snapshot continue where it stopped. Version 4 added client-driven
/// background channel sync ([`ClientFrame::ChannelSyncCheck`], [`ServerFrame::ChannelSyncDigests`],
/// [`ClientFrame::ChannelSyncPull`], and [`ChannelSyncBinaryFrame`]).
pub const PROTOCOL_VERSION: u32 = 4;

/// Oldest client version servers still accept, so a server can be upgraded before its clients.
/// Clients need a server at least as new as they are.
pub const MIN_PROTOCOL_VERSION: u32 = 1;

/// Boxed `Send` future alias used by `AsyncChangeSource` without requiring runtime crates.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Named authorization slice (e.g. `workspace:<id>`, `space:<id>`, `user:<id>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SliceId(pub String);

impl SliceId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Monotonic per-slice cursor.
pub type Cursor = u64;

/// Server transaction identifier (e.g. Postgres `xid8`).
pub type TxId = u64;

/// Client-generated mutation request ID for atomic optimistic reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RequestId(pub String);

impl RequestId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

/// Typed field map for a synced row.
pub type RowMap = BTreeMap<String, serde_json::Value>;

/// Canonical primary key for a row in a synced table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowKey {
    pub table: String,
    pub id: String,
}

impl RowKey {
    pub fn new(table: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            id: id.into(),
        }
    }
}

/// Row-level mutation operation carried in outbox entries and wire frames.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RowOp {
    /// Full row replacement (insert or overwrite).
    Upsert {
        table: String,
        id: String,
        row: RowMap,
    },
    /// Partial field-level merge into an existing row (or create if absent).
    Patch {
        table: String,
        id: String,
        fields: RowMap,
    },
    /// Row removal from the slice.
    Delete { table: String, id: String },
}

impl RowOp {
    pub fn key(&self) -> RowKey {
        match self {
            RowOp::Upsert { table, id, .. }
            | RowOp::Patch { table, id, .. }
            | RowOp::Delete { table, id } => RowKey::new(table.clone(), id.clone()),
        }
    }

    pub fn table(&self) -> &str {
        match self {
            RowOp::Upsert { table, .. }
            | RowOp::Patch { table, .. }
            | RowOp::Delete { table, .. } => table,
        }
    }

    pub fn id(&self) -> &str {
        match self {
            RowOp::Upsert { id, .. } | RowOp::Patch { id, .. } | RowOp::Delete { id, .. } => id,
        }
    }
}

/// An atomic server transaction belonging to a single `SliceId`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedTx {
    pub slice: SliceId,
    pub cursor: Cursor,
    pub tx_id: TxId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,
    pub ops: Vec<RowOp>,
}

/// Consistent full snapshot of a slice at a specific cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceSnapshot {
    pub slice: SliceId,
    pub cursor: Cursor,
    /// Table name -> list of `(row_id, row_fields)`.
    pub tables: BTreeMap<String, Vec<(String, RowMap)>>,
    /// Client request IDs already committed at or before `cursor` (for clearing optimistic overlays
    /// cleanly across `ResyncRequired` snapshot replacements).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled_request_ids: Vec<RequestId>,
}

/// Opaque place in a snapshot, issued by the source that read it. Handing it back continues the
/// snapshot from there.
pub type SnapshotPosition = String;

/// One part of a slice's snapshot, small enough to hold in memory.
///
/// Rows are JSON text, so a database's own output (Postgres `to_jsonb(sub)::text`) reaches the
/// WebSocket without being parsed.
///
/// Parts are read at different moments, so later ones may already hold changes made after
/// `cursor`. Replaying every change after `cursor` once the last part is in brings all of them to
/// the same state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSnapshotPart {
    /// Where the first part was read. Every part of one snapshot carries the same cursor.
    pub cursor: Cursor,
    /// Whether this continues from the requested position. `false` means the snapshot starts over
    /// and whatever was read before must be discarded.
    pub resumed: bool,
    /// Table name and its `(row_id, raw_json_object_string)` rows.
    pub tables: Vec<(String, Vec<(String, String)>)>,
    pub next: NextPart,
}

impl RawSnapshotPart {
    /// A snapshot in a single part.
    pub fn whole(snapshot: SliceSnapshot) -> Result<Self, SourceError> {
        let mut tables = Vec::with_capacity(snapshot.tables.len());
        for (table, rows) in snapshot.tables {
            let raw_rows = rows
                .into_iter()
                .map(|(id, row)| Ok((id, serde_json::to_string(&row)?)))
                .collect::<Result<Vec<_>, serde_json::Error>>()
                .map_err(|err| SourceError::Storage(err.to_string()))?;
            tables.push((table, raw_rows));
        }
        Ok(Self {
            cursor: snapshot.cursor,
            resumed: false,
            tables,
            next: NextPart::Done {
                settled_request_ids: snapshot.settled_request_ids,
            },
        })
    }
}

/// What follows a [`RawSnapshotPart`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NextPart {
    /// More rows, from this position.
    At(SnapshotPosition),
    /// Nothing: the snapshot is complete. `settled_request_ids` were committed at or before its
    /// cursor.
    Done { settled_request_ids: Vec<RequestId> },
}

fn is_zero_u8(v: &u8) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Subscription request for one slice, optionally resuming from a known cursor or, when its
/// snapshot was interrupted, from the last part the client stored.
///
/// Lower `priority` values are synced first (0 = highest/default priority, e.g. active workspace;
/// higher numbers = background/history slices).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceSubscription {
    pub slice: SliceId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_position: Option<SnapshotPosition>,
    #[serde(default, skip_serializing_if = "is_zero_u8")]
    pub priority: u8,
}

impl SliceSubscription {
    pub fn new(slice: SliceId, cursor: Option<Cursor>) -> Self {
        Self {
            slice,
            cursor,
            snapshot_position: None,
            priority: 0,
        }
    }

    pub fn with_snapshot_position(mut self, position: Option<SnapshotPosition>) -> Self {
        self.snapshot_position = position;
        self
    }

    /// Whether the client already stores something of this slice.
    pub fn resumes(&self) -> bool {
        self.cursor.is_some() || self.snapshot_position.is_some()
    }

    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }
}

/// Compact version digest of a channel returned in [`ServerFrame::ChannelSyncDigests`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelDigest {
    pub channel: String,
    pub generation: String,
    pub seq: i64,
    pub bytes: u64,
}

/// Server-assigned numeric identifier for an active multiplexed binary channel.
///
/// IDs are assigned canonically per active channel/room on the server so a single encoded
/// [`BinaryChannelFrame`] (`Bytes`) can be broadcast zero-copy across all peers in the room.
/// `0` is reserved and never assigned.
pub type ChannelId = u32;

/// Fixed 5-byte binary channel header: `[channel_id: u32 LE][kind: u8]`.
pub const CHANNEL_FRAME_HEADER_LEN: usize = 5;

/// Standard binary channel frame kind tags.
///
/// Values `0x00..=0x7F` are reserved for WarpSync and first-party modules;
/// values `0x80..=0xFF` are available for custom application payloads.
pub mod channel_frame_kind {
    /// Ephemeral broadcast payload relayed to all other peers in the channel.
    pub const EPHEMERAL_BROADCAST: u8 = 0x00;
    /// Ephemeral directed payload: `[target_len: u16 LE][target_client_id UTF-8][body]`.
    pub const EPHEMERAL_DIRECT: u8 = 0x01;
    /// Yjs SyncStep1 (state vector).
    pub const YJS_SYNC_STEP1: u8 = 0x10;
    /// Yjs SyncStep2 (diff update in response to SyncStep1).
    pub const YJS_SYNC_STEP2: u8 = 0x11;
    /// Yjs incremental document update.
    pub const YJS_UPDATE: u8 = 0x12;
    /// Yjs awareness state update (ephemeral, never persisted).
    pub const YJS_AWARENESS: u8 = 0x13;
    /// Yjs stateless message on a document channel (UTF-8 JSON or binary).
    pub const YJS_STATELESS: u8 = 0x14;
    /// Background channel sync payload (carried on reserved `channel_id = 0`).
    pub const CHANNEL_SYNC_PAYLOAD: u8 = 0x20;
}

/// Flag bit 0 in [`ChannelSyncBinaryFrame`]: payload is a full document snapshot rather than a delta.
pub const CHANNEL_SYNC_FLAG_FULL_SNAPSHOT: u8 = 0x01;

/// Minimum length of a [`ChannelSyncBinaryFrame`] with empty strings and payload:
/// `[0u32 LE (4)][0x20 (1)][request_id (4)][seq (8)][flags (1)][channel_len (2)][gen_len (2)]`.
pub const CHANNEL_SYNC_FRAME_MIN_LEN: usize = 22;

/// Errors decoding a [`BinaryChannelFrame`] or [`ChannelSyncBinaryFrame`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BinaryFrameError {
    #[error("binary channel frame too short: got {len} bytes, need at least {CHANNEL_FRAME_HEADER_LEN}")]
    TooShort { len: usize },
    #[error("reserved channel_id 0 in binary frame")]
    InvalidChannelId,
    #[error("unexpected binary frame kind 0x{kind:02x}")]
    InvalidKind { kind: u8 },
    #[error("truncated field {field:?} in binary frame")]
    TruncatedField { field: &'static str },
    #[error("invalid UTF-8 in field {field:?} of binary frame")]
    InvalidUtf8 { field: &'static str },
    #[error("field {field:?} length {len} exceeds u16::MAX")]
    FieldTooLong { field: &'static str, len: usize },
}

/// Returns `true` if `buf` begins with the reserved header `[0u32 LE][CHANNEL_SYNC_PAYLOAD]`.
pub fn is_channel_sync_binary_frame(buf: &[u8]) -> bool {
    buf.len() >= CHANNEL_FRAME_HEADER_LEN
        && buf[0] == 0
        && buf[1] == 0
        && buf[2] == 0
        && buf[3] == 0
        && buf[4] == channel_frame_kind::CHANNEL_SYNC_PAYLOAD
}

/// Zero-copy binary response to [`ClientFrame::ChannelSyncPull`] carried on reserved `channel_id = 0`.
///
/// Wire layout:
/// `[0u32 LE][0x20u8][request_id: u32 LE][seq: i64 LE][flags: u8]`
/// `[channel_len: u16 LE][channel UTF-8][generation_len: u16 LE][generation UTF-8]`
/// `[payload: raw Yjs v1 bytes]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelSyncBinaryFrame {
    pub request_id: u32,
    pub seq: i64,
    pub is_full_snapshot: bool,
    pub channel: String,
    pub generation: String,
    pub payload: Bytes,
}

impl ChannelSyncBinaryFrame {
    /// Encodes this frame into a single contiguous `Bytes` buffer.
    pub fn encode(&self) -> Result<Bytes, BinaryFrameError> {
        let channel_bytes = self.channel.as_bytes();
        let gen_bytes = self.generation.as_bytes();

        let channel_len = u16::try_from(channel_bytes.len()).map_err(|_| {
            BinaryFrameError::FieldTooLong {
                field: "channel",
                len: channel_bytes.len(),
            }
        })?;
        let gen_len = u16::try_from(gen_bytes.len()).map_err(|_| {
            BinaryFrameError::FieldTooLong {
                field: "generation",
                len: gen_bytes.len(),
            }
        })?;

        let total_len =
            CHANNEL_SYNC_FRAME_MIN_LEN + channel_bytes.len() + gen_bytes.len() + self.payload.len();
        let mut out = BytesMut::with_capacity(total_len);
        out.put_u32_le(0);
        out.put_u8(channel_frame_kind::CHANNEL_SYNC_PAYLOAD);
        out.put_u32_le(self.request_id);
        out.put_i64_le(self.seq);
        out.put_u8(if self.is_full_snapshot {
            CHANNEL_SYNC_FLAG_FULL_SNAPSHOT
        } else {
            0
        });
        out.put_u16_le(channel_len);
        out.put_slice(channel_bytes);
        out.put_u16_le(gen_len);
        out.put_slice(gen_bytes);
        out.put_slice(&self.payload);
        Ok(out.freeze())
    }

    /// Decodes a binary WebSocket message without copying the trailing payload bytes.
    pub fn decode(buf: Bytes) -> Result<Self, BinaryFrameError> {
        if buf.len() < CHANNEL_FRAME_HEADER_LEN {
            return Err(BinaryFrameError::TooShort { len: buf.len() });
        }
        let channel_id = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if channel_id != 0 {
            return Err(BinaryFrameError::InvalidChannelId);
        }
        let kind = buf[4];
        if kind != channel_frame_kind::CHANNEL_SYNC_PAYLOAD {
            return Err(BinaryFrameError::InvalidKind { kind });
        }
        if buf.len() < CHANNEL_SYNC_FRAME_MIN_LEN {
            return Err(BinaryFrameError::TooShort { len: buf.len() });
        }

        let request_id = u32::from_le_bytes([buf[5], buf[6], buf[7], buf[8]]);
        let seq = i64::from_le_bytes([
            buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15], buf[16],
        ]);
        let flags = buf[17];
        let is_full_snapshot = (flags & CHANNEL_SYNC_FLAG_FULL_SNAPSHOT) != 0;

        let mut pos = 18usize;
        let read_str = |pos: &mut usize, field: &'static str| -> Result<String, BinaryFrameError> {
            let len_end = pos
                .checked_add(2)
                .ok_or(BinaryFrameError::TruncatedField { field })?;
            if len_end > buf.len() {
                return Err(BinaryFrameError::TruncatedField { field });
            }
            let len = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]) as usize;
            *pos = len_end;
            let str_end = pos
                .checked_add(len)
                .ok_or(BinaryFrameError::TruncatedField { field })?;
            if str_end > buf.len() {
                return Err(BinaryFrameError::TruncatedField { field });
            }
            let s = std::str::from_utf8(&buf[*pos..str_end])
                .map_err(|_| BinaryFrameError::InvalidUtf8 { field })?
                .to_string();
            *pos = str_end;
            Ok(s)
        };

        let channel = read_str(&mut pos, "channel")?;
        let generation = read_str(&mut pos, "generation")?;
        let payload = buf.slice(pos..);

        Ok(Self {
            request_id,
            seq,
            is_full_snapshot,
            channel,
            generation,
            payload,
        })
    }
}

/// Zero-copy multiplexed binary frame carried inside WebSocket `Message::Binary`.
///
/// Wire layout: `[channel_id: u32 LE][kind: u8][payload: Bytes]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryChannelFrame {
    pub channel_id: ChannelId,
    pub kind: u8,
    pub payload: Bytes,
}

impl BinaryChannelFrame {
    /// Decodes a binary WebSocket message without copying the payload bytes.
    pub fn decode(buf: Bytes) -> Result<Self, BinaryFrameError> {
        if buf.len() < CHANNEL_FRAME_HEADER_LEN {
            return Err(BinaryFrameError::TooShort { len: buf.len() });
        }
        let channel_id = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if channel_id == 0 {
            return Err(BinaryFrameError::InvalidChannelId);
        }
        let kind = buf[4];
        let payload = buf.slice(CHANNEL_FRAME_HEADER_LEN..);
        Ok(Self {
            channel_id,
            kind,
            payload,
        })
    }

    /// Encodes this frame into a single contiguous `Bytes` buffer ready for zero-copy broadcast.
    pub fn encode(&self) -> Bytes {
        encode_channel_frame(self.channel_id, self.kind, &self.payload)
    }
}

/// Encodes `[channel_id: u32 LE][kind: u8][payload]` into a single `Bytes` allocation.
pub fn encode_channel_frame(channel_id: ChannelId, kind: u8, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(CHANNEL_FRAME_HEADER_LEN + payload.len());
    out.put_u32_le(channel_id);
    out.put_u8(kind);
    out.put_slice(payload);
    out.freeze()
}

/// Frames sent from client to sync server over WebSocket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello {
        token: String,
        client_id: String,
        protocol_version: u32,
    },
    Subscribe {
        slices: Vec<SliceSubscription>,
    },
    Unsubscribe {
        slices: Vec<SliceId>,
    },
    ChannelJoin {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Value>,
    },
    ChannelLeave {
        channel_id: ChannelId,
    },
    ChannelSyncCheck {
        request_id: u32,
        channels: Vec<String>,
    },
    ChannelSyncPull {
        request_id: u32,
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        generation: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_seq: Option<i64>,
    },
}

/// Frames sent from sync server to client over WebSocket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Ready {
        slices_granted: Vec<SliceId>,
        expires_at_ms: u64,
    },
    SnapshotBegin {
        slice: SliceId,
        cursor: Cursor,
        /// Whether the rows that follow continue the parts the client stored. Otherwise the
        /// snapshot starts over.
        #[serde(default, skip_serializing_if = "is_false")]
        resumed: bool,
    },
    SnapshotChunk {
        slice: SliceId,
        table: String,
        rows: Vec<(String, RowMap)>,
    },
    /// Everything sent so far for this snapshot is complete up to `position`. A client that stores
    /// it can continue from there after a disconnect. Only large snapshots have parts.
    SnapshotPart {
        slice: SliceId,
        position: SnapshotPosition,
    },
    SnapshotEnd {
        slice: SliceId,
        cursor: Cursor,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        settled_request_ids: Vec<RequestId>,
    },
    Tx(CommittedTx),
    /// Everything the server had seen for `slice` when the client subscribed has been sent.
    /// `cursor` is the server's position at that moment. Later frames for `slice` are live.
    CaughtUp {
        slice: SliceId,
        cursor: Cursor,
    },
    SliceRevoked {
        slice: SliceId,
    },
    ResyncRequired {
        slice: SliceId,
    },
    ChannelJoined {
        channel: String,
        channel_id: ChannelId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Value>,
    },
    ChannelRevoked {
        channel: String,
        channel_id: ChannelId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    ChannelError {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_id: Option<ChannelId>,
        code: String,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        meta: Option<serde_json::Value>,
    },
    ChannelSyncDigests {
        request_id: u32,
        channels: Vec<ChannelDigest>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        denied: Vec<String>,
    },
    Error {
        code: String,
        message: String,
    },
}

#[derive(Deserialize)]
struct ReadyWire {
    slices_granted: Vec<SliceId>,
    expires_at_ms: u64,
}

#[derive(Deserialize)]
struct SnapshotBeginWire {
    slice: SliceId,
    cursor: Cursor,
    #[serde(default)]
    resumed: bool,
}

#[derive(Deserialize)]
struct SnapshotPartWire {
    slice: SliceId,
    position: SnapshotPosition,
}

#[derive(Deserialize)]
struct SnapshotChunkWire {
    slice: SliceId,
    table: String,
    rows: Vec<(String, RowMap)>,
}

#[derive(Deserialize)]
struct SnapshotEndWire {
    slice: SliceId,
    cursor: Cursor,
    #[serde(default)]
    settled_request_ids: Vec<RequestId>,
}

#[derive(Deserialize)]
struct CaughtUpWire {
    slice: SliceId,
    cursor: Cursor,
}

#[derive(Deserialize)]
struct SliceRevokedWire {
    slice: SliceId,
}

#[derive(Deserialize)]
struct ResyncRequiredWire {
    slice: SliceId,
}

#[derive(Deserialize)]
struct ErrorWire {
    code: String,
    message: String,
}

#[derive(Deserialize)]
struct ChannelJoinedWire {
    channel: String,
    channel_id: ChannelId,
    #[serde(default)]
    meta: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ChannelRevokedWire {
    channel: String,
    channel_id: ChannelId,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
struct ChannelErrorWire {
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    channel_id: Option<ChannelId>,
    code: String,
    message: String,
    #[serde(default)]
    meta: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ChannelSyncDigestsWire {
    request_id: u32,
    channels: Vec<ChannelDigest>,
    #[serde(default)]
    denied: Vec<String>,
}

/// Scans the leading JSON object key when `"type"` is first, returning its plain ASCII
/// snake_case tag value without allocating or buffering. Returns `None` if `"type"` is not the
/// first key or contains escapes/non-tag bytes so the caller can fall back cleanly.
fn peek_leading_type_tag(text: &str) -> Option<&str> {
    let bytes = text.as_bytes();
    let mut i = 0;

    let skip_ws = |idx: &mut usize| {
        while *idx < bytes.len() && matches!(bytes[*idx], b' ' | b'\t' | b'\n' | b'\r') {
            *idx += 1;
        }
    };

    skip_ws(&mut i);
    if bytes.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;

    skip_ws(&mut i);
    if !bytes.get(i..)?.starts_with(b"\"type\"") {
        return None;
    }
    i += b"\"type\"".len();

    skip_ws(&mut i);
    if bytes.get(i) != Some(&b':') {
        return None;
    }
    i += 1;

    skip_ws(&mut i);
    if bytes.get(i) != Some(&b'"') {
        return None;
    }
    i += 1;

    let start = i;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            return text.get(start..i);
        }
        if !b.is_ascii_lowercase() && b != b'_' {
            return None;
        }
        i += 1;
    }
    None
}

/// Fast zero-`Content` deserialization for [`ServerFrame`].
///
/// Because [`ServerFrame`] uses serde's internally tagged representation (`#[serde(tag = "type")]`),
/// `serde_json::from_str::<ServerFrame>` buffers the entire JSON payload into
/// `serde::__private::de::Content` before converting it into the target variant. On large
/// `SnapshotChunk` frames this doubles memory traffic and parsing CPU.
///
/// When `"type"` is the first key in the JSON object (always true for `serde_json` and WarpSync's
/// raw snapshot streamer), this peeks the tag in O(1) and deserializes directly into the matching
/// variant in a single pass with zero intermediate buffering. If `"type"` appears later or the tag
/// is unrecognized, it falls back cleanly to `serde_json::from_str::<ServerFrame>(text)`.
pub fn deserialize_server_frame(text: &str) -> Result<ServerFrame, serde_json::Error> {
    match peek_leading_type_tag(text) {
        Some("snapshot_chunk") => {
            let w: SnapshotChunkWire = serde_json::from_str(text)?;
            Ok(ServerFrame::SnapshotChunk {
                slice: w.slice,
                table: w.table,
                rows: w.rows,
            })
        }
        Some("tx") => serde_json::from_str::<CommittedTx>(text).map(ServerFrame::Tx),
        Some("snapshot_begin") => {
            let w: SnapshotBeginWire = serde_json::from_str(text)?;
            Ok(ServerFrame::SnapshotBegin {
                slice: w.slice,
                cursor: w.cursor,
                resumed: w.resumed,
            })
        }
        Some("snapshot_part") => {
            let w: SnapshotPartWire = serde_json::from_str(text)?;
            Ok(ServerFrame::SnapshotPart {
                slice: w.slice,
                position: w.position,
            })
        }
        Some("snapshot_end") => {
            let w: SnapshotEndWire = serde_json::from_str(text)?;
            Ok(ServerFrame::SnapshotEnd {
                slice: w.slice,
                cursor: w.cursor,
                settled_request_ids: w.settled_request_ids,
            })
        }
        Some("ready") => {
            let w: ReadyWire = serde_json::from_str(text)?;
            Ok(ServerFrame::Ready {
                slices_granted: w.slices_granted,
                expires_at_ms: w.expires_at_ms,
            })
        }
        Some("caught_up") => {
            let w: CaughtUpWire = serde_json::from_str(text)?;
            Ok(ServerFrame::CaughtUp {
                slice: w.slice,
                cursor: w.cursor,
            })
        }
        Some("slice_revoked") => {
            let w: SliceRevokedWire = serde_json::from_str(text)?;
            Ok(ServerFrame::SliceRevoked { slice: w.slice })
        }
        Some("resync_required") => {
            let w: ResyncRequiredWire = serde_json::from_str(text)?;
            Ok(ServerFrame::ResyncRequired { slice: w.slice })
        }
        Some("channel_joined") => {
            let w: ChannelJoinedWire = serde_json::from_str(text)?;
            Ok(ServerFrame::ChannelJoined {
                channel: w.channel,
                channel_id: w.channel_id,
                meta: w.meta,
            })
        }
        Some("channel_revoked") => {
            let w: ChannelRevokedWire = serde_json::from_str(text)?;
            Ok(ServerFrame::ChannelRevoked {
                channel: w.channel,
                channel_id: w.channel_id,
                reason: w.reason,
            })
        }
        Some("channel_error") => {
            let w: ChannelErrorWire = serde_json::from_str(text)?;
            Ok(ServerFrame::ChannelError {
                channel: w.channel,
                channel_id: w.channel_id,
                code: w.code,
                message: w.message,
                meta: w.meta,
            })
        }
        Some("channel_sync_digests") => {
            let w: ChannelSyncDigestsWire = serde_json::from_str(text)?;
            Ok(ServerFrame::ChannelSyncDigests {
                request_id: w.request_id,
                channels: w.channels,
                denied: w.denied,
            })
        }
        Some("error") => {
            let w: ErrorWire = serde_json::from_str(text)?;
            Ok(ServerFrame::Error {
                code: w.code,
                message: w.message,
            })
        }
        _ => serde_json::from_str::<ServerFrame>(text),
    }
}

/// Storage adapter errors returned by `ChangeSource`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SourceError {
    #[error("cursor {cursor} for slice {slice:?} expired past retention floor {min_retained}")]
    CursorExpired {
        slice: SliceId,
        cursor: Cursor,
        min_retained: Cursor,
    },
    #[error("unknown slice: {0:?}")]
    UnknownSlice(SliceId),
    #[error("storage error: {0}")]
    Storage(String),
}

/// DB-agnostic storage adapter trait implemented by Postgres outbox, in-memory test stores,
/// or future sharded/in-memory engines.
pub trait ChangeSource {
    /// Read committed transactions for `slice` strictly after `after_cursor`.
    fn read_changes(
        &self,
        slice: &SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> Result<Vec<CommittedTx>, SourceError>;

    /// Read a consistent point-in-time snapshot of `slice` along with its exact cursor.
    fn read_snapshot(&self, slice: &SliceId) -> Result<SliceSnapshot, SourceError>;

    /// See [`AsyncChangeSource::read_snapshot_part`].
    fn read_snapshot_part(
        &self,
        slice: &SliceId,
        _position: Option<&str>,
    ) -> Result<RawSnapshotPart, SourceError> {
        RawSnapshotPart::whole(self.read_snapshot(slice)?)
    }

    /// Tail newly committed transactions globally strictly after `after_seq`.
    /// Returns `(new_watermark, committed_txs)`.
    fn tail_committed(
        &self,
        after_watermark: Cursor,
        limit: usize,
    ) -> Result<(Cursor, Vec<CommittedTx>), SourceError>;
}

/// Async DB-agnostic storage adapter trait used by networked servers (`warpsync-server`)
/// and async database backends (`warpsync-postgres`).
pub trait AsyncChangeSource: Send + Sync {
    /// Read committed transactions for `slice` strictly after `after_cursor`.
    fn read_changes<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>>;

    /// Read already-published committed transactions for `slice` strictly after `after_cursor`
    /// without triggering outbox publication or acquiring write locks.
    ///
    /// Used by the hub when catching up a client against a watermark that has already been
    /// published. Defaults to [`Self::read_changes`].
    fn read_changes_published<'a>(
        &'a self,
        slice: &'a SliceId,
        after_cursor: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<CommittedTx>, SourceError>> {
        self.read_changes(slice, after_cursor, limit)
    }

    /// Returns the slices in `positions` that have no published changes after their cursor and
    /// whose cursor is still retained.
    ///
    /// Lets a client resume many quiet slices with one query. A slice left out is only unknown,
    /// so the default returns none and callers check each slice with
    /// [`Self::read_changes_published`].
    fn unchanged_slices<'a>(
        &'a self,
        _positions: &'a [(SliceId, Cursor)],
    ) -> BoxFuture<'a, Result<BTreeSet<SliceId>, SourceError>> {
        Box::pin(async { Ok(BTreeSet::new()) })
    }

    /// Read a consistent point-in-time snapshot of `slice` along with its exact cursor.
    fn read_snapshot<'a>(
        &'a self,
        slice: &'a SliceId,
    ) -> BoxFuture<'a, Result<SliceSnapshot, SourceError>>;

    /// Reads the part of `slice`'s snapshot that starts at `position`, or the first one.
    ///
    /// Sources that can't continue from a position, or no longer retain the changes since the
    /// snapshot's cursor, start over and say so in [`RawSnapshotPart::resumed`]. The default
    /// returns [`Self::read_snapshot`] as a single part.
    fn read_snapshot_part<'a>(
        &'a self,
        slice: &'a SliceId,
        _position: Option<&'a str>,
    ) -> BoxFuture<'a, Result<RawSnapshotPart, SourceError>> {
        Box::pin(async move { RawSnapshotPart::whole(self.read_snapshot(slice).await?) })
    }

    /// Tail newly committed transactions globally strictly after `after_watermark`.
    /// Returns `(new_watermark, committed_txs)`.
    fn tail_committed<'a>(
        &'a self,
        after_watermark: Cursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<(Cursor, Vec<CommittedTx>), SourceError>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_row(id: &str, title: &str, done: bool) -> RowMap {
        let mut m = RowMap::new();
        m.insert("id".into(), json!(id));
        m.insert("title".into(), json!(title));
        m.insert("done".into(), json!(done));
        m.insert("meta".into(), json!({"nested": [1, 2, null, "é\"\\"]}));
        m
    }

    fn all_sample_frames() -> Vec<ServerFrame> {
        vec![
            ServerFrame::Ready {
                slices_granted: vec![SliceId::new("workspace:w1"), SliceId::new("user:u1")],
                expires_at_ms: 1_750_000_000_000,
            },
            ServerFrame::SnapshotBegin {
                slice: SliceId::new("workspace:w1"),
                cursor: 42,
                    resumed: false,
            },
            ServerFrame::SnapshotChunk {
                slice: SliceId::new("workspace:w1"),
                table: "tasks".into(),
                rows: vec![
                    ("t1".into(), sample_row("t1", "Alpha", false)),
                    ("t2".into(), sample_row("t2", "Beta \"quoted\"", true)),
                ],
            },
            ServerFrame::SnapshotEnd {
                slice: SliceId::new("workspace:w1"),
                cursor: 42,
                settled_request_ids: vec![],
            },
            ServerFrame::SnapshotEnd {
                slice: SliceId::new("workspace:w1"),
                cursor: 43,
                settled_request_ids: vec![RequestId::new("req-1"), RequestId::new("req-2")],
            },
            ServerFrame::Tx(CommittedTx {
                slice: SliceId::new("workspace:w1"),
                cursor: 44,
                tx_id: 99,
                request_id: Some(RequestId::new("req-3")),
                ops: vec![
                    RowOp::Upsert {
                        table: "tasks".into(),
                        id: "t3".into(),
                        row: sample_row("t3", "Gamma", false),
                    },
                    RowOp::Patch {
                        table: "tasks".into(),
                        id: "t1".into(),
                        fields: {
                            let mut f = RowMap::new();
                            f.insert("done".into(), json!(true));
                            f
                        },
                    },
                    RowOp::Delete {
                        table: "tasks".into(),
                        id: "t2".into(),
                    },
                ],
            }),
            ServerFrame::Tx(CommittedTx {
                slice: SliceId::new("workspace:w1"),
                cursor: 45,
                tx_id: 100,
                request_id: None,
                ops: vec![],
            }),
            ServerFrame::CaughtUp {
                slice: SliceId::new("workspace:w1"),
                cursor: 45,
            },
            ServerFrame::SliceRevoked {
                slice: SliceId::new("workspace:w1"),
            },
            ServerFrame::ResyncRequired {
                slice: SliceId::new("workspace:w1"),
            },
            ServerFrame::ChannelJoined {
                channel: "doc:123".into(),
                channel_id: 7,
                meta: Some(json!({"generation": "gen-1"})),
            },
            ServerFrame::ChannelRevoked {
                channel: "doc:123".into(),
                channel_id: 7,
                reason: Some("revoked".into()),
            },
            ServerFrame::ChannelError {
                channel: Some("doc:123".into()),
                channel_id: None,
                code: "stale_generation".into(),
                message: "cache generation mismatch".into(),
                meta: Some(json!({"generation": "gen-2"})),
            },
            ServerFrame::ChannelSyncDigests {
                request_id: 9,
                channels: vec![
                    ChannelDigest {
                        channel: "doc:d1".into(),
                        generation: "gen-1".into(),
                        seq: 12,
                        bytes: 4096,
                    },
                    ChannelDigest {
                        channel: "canvas:c2".into(),
                        generation: "gen-2".into(),
                        seq: 1,
                        bytes: 0,
                    },
                ],
                denied: vec!["doc:forbidden".into()],
            },
            ServerFrame::ChannelSyncDigests {
                request_id: 10,
                channels: vec![],
                denied: vec![],
            },
            ServerFrame::Error {
                code: "forbidden_slice".into(),
                message: "slice not granted".into(),
            },
        ]
    }

    #[test]
    fn binary_channel_frame_roundtrip_and_zero_copy_slice() {
        let payload = b"hello yjs update";
        let raw = encode_channel_frame(42, channel_frame_kind::YJS_UPDATE, payload);
        assert_eq!(raw.len(), CHANNEL_FRAME_HEADER_LEN + payload.len());
        let decoded = BinaryChannelFrame::decode(raw.clone()).unwrap();
        assert_eq!(decoded.channel_id, 42);
        assert_eq!(decoded.kind, channel_frame_kind::YJS_UPDATE);
        assert_eq!(decoded.payload.as_ref(), payload);
        assert_eq!(decoded.encode(), raw);

        assert_eq!(
            BinaryChannelFrame::decode(Bytes::from_static(&[1, 2, 3, 4])),
            Err(BinaryFrameError::TooShort { len: 4 })
        );
        let zero_id = encode_channel_frame(0, channel_frame_kind::EPHEMERAL_BROADCAST, b"x");
        assert_eq!(
            BinaryChannelFrame::decode(zero_id),
            Err(BinaryFrameError::InvalidChannelId)
        );
    }

    #[test]
    fn channel_sync_binary_frame_roundtrip_and_validation() {
        let frame = ChannelSyncBinaryFrame {
            request_id: 77,
            seq: 123456789,
            is_full_snapshot: true,
            channel: "doc:d-é".into(),
            generation: "gen-uuid-1".into(),
            payload: Bytes::from_static(b"\x01\x02\x03yjs-bytes"),
        };
        let encoded = frame.encode().unwrap();
        assert!(is_channel_sync_binary_frame(&encoded));
        // BinaryChannelFrame::decode must continue rejecting channel_id == 0.
        assert_eq!(
            BinaryChannelFrame::decode(encoded.clone()),
            Err(BinaryFrameError::InvalidChannelId)
        );
        let decoded = ChannelSyncBinaryFrame::decode(encoded.clone()).unwrap();
        assert_eq!(decoded, frame);

        // Delta frame (flags = 0) with empty payload.
        let delta = ChannelSyncBinaryFrame {
            request_id: 78,
            seq: 5,
            is_full_snapshot: false,
            channel: "doc:d2".into(),
            generation: "gen-2".into(),
            payload: Bytes::new(),
        };
        let enc_delta = delta.encode().unwrap();
        assert!(is_channel_sync_binary_frame(&enc_delta));
        assert_eq!(ChannelSyncBinaryFrame::decode(enc_delta).unwrap(), delta);

        // Non-zero channel_id is not a channel sync frame.
        let regular = encode_channel_frame(1, channel_frame_kind::CHANNEL_SYNC_PAYLOAD, b"abc");
        assert!(!is_channel_sync_binary_frame(&regular));
        assert_eq!(
            ChannelSyncBinaryFrame::decode(regular),
            Err(BinaryFrameError::InvalidChannelId)
        );

        // Wrong kind on channel_id == 0.
        let wrong_kind = encode_channel_frame(0, channel_frame_kind::YJS_UPDATE, &[0u8; 32]);
        assert!(!is_channel_sync_binary_frame(&wrong_kind));
        assert_eq!(
            ChannelSyncBinaryFrame::decode(wrong_kind),
            Err(BinaryFrameError::InvalidKind {
                kind: channel_frame_kind::YJS_UPDATE
            })
        );

        // Truncated header / field bounds.
        assert_eq!(
            ChannelSyncBinaryFrame::decode(Bytes::from_static(&[0, 0, 0, 0, 0x20, 1, 2])),
            Err(BinaryFrameError::TooShort { len: 7 })
        );
        assert!(matches!(
            ChannelSyncBinaryFrame::decode(encoded.slice(0..24)),
            Err(BinaryFrameError::TruncatedField { .. })
        ));

        // Invalid UTF-8 in channel field.
        let mut bad_utf8 = BytesMut::new();
        bad_utf8.put_u32_le(0);
        bad_utf8.put_u8(channel_frame_kind::CHANNEL_SYNC_PAYLOAD);
        bad_utf8.put_u32_le(1);
        bad_utf8.put_i64_le(1);
        bad_utf8.put_u8(0);
        bad_utf8.put_u16_le(2);
        bad_utf8.put_slice(&[0xff, 0xfe]);
        bad_utf8.put_u16_le(0);
        assert_eq!(
            ChannelSyncBinaryFrame::decode(bad_utf8.freeze()),
            Err(BinaryFrameError::InvalidUtf8 { field: "channel" })
        );
    }

    #[test]
    fn protocol_v4_json_roundtrip_and_unknown_subscribe_fields_compat() {
        // Subscribe tolerates unknown fields (e.g. legacy sync_channels) without error.
        let compat_sub: ClientFrame = serde_json::from_str(
            r#"{"type":"subscribe","slices":[{"slice":"space:s1","sync_channels":true}]}"#,
        )
        .unwrap();
        assert_eq!(
            compat_sub,
            ClientFrame::Subscribe {
                slices: vec![SliceSubscription::new(SliceId::new("space:s1"), None)]
            }
        );

        // ChannelSyncCheck round-trip.
        let check = ClientFrame::ChannelSyncCheck {
            request_id: 7,
            channels: vec!["doc:d1".into(), "canvas:c2".into()],
        };
        let check_json = serde_json::to_string(&check).unwrap();
        assert_eq!(
            serde_json::from_str::<ClientFrame>(&check_json).unwrap(),
            check
        );

        // ChannelSyncPull round-trip (with and without optional generation / since_seq).
        let pull_full = ClientFrame::ChannelSyncPull {
            request_id: 1,
            channel: "doc:d1".into(),
            generation: None,
            since_seq: None,
        };
        let pull_full_json = serde_json::to_string(&pull_full).unwrap();
        assert!(!pull_full_json.contains("generation"));
        assert!(!pull_full_json.contains("since_seq"));
        assert_eq!(
            serde_json::from_str::<ClientFrame>(&pull_full_json).unwrap(),
            pull_full
        );

        let pull_delta = ClientFrame::ChannelSyncPull {
            request_id: 2,
            channel: "doc:d1".into(),
            generation: Some("gen-1".into()),
            since_seq: Some(42),
        };
        let pull_delta_json = serde_json::to_string(&pull_delta).unwrap();
        assert_eq!(
            serde_json::from_str::<ClientFrame>(&pull_delta_json).unwrap(),
            pull_delta
        );

        // ChannelSyncDigests omits empty denied vector when serialized and handles reordered keys.
        let empty_denied = ServerFrame::ChannelSyncDigests {
            request_id: 3,
            channels: vec![ChannelDigest {
                channel: "doc:d1".into(),
                generation: "g1".into(),
                seq: 3,
                bytes: 10,
            }],
            denied: vec![],
        };
        let empty_denied_json = serde_json::to_string(&empty_denied).unwrap();
        assert!(!empty_denied_json.contains("denied"));
        assert_eq!(
            deserialize_server_frame(&empty_denied_json).unwrap(),
            empty_denied
        );

        let reordered = r#"{"channels":[{"bytes":10,"channel":"doc:d1","generation":"g1","seq":3}],"denied":["doc:x"],"request_id":3,"type":"channel_sync_digests"}"#;
        assert_eq!(peek_leading_type_tag(reordered), None);
        assert_eq!(
            deserialize_server_frame(reordered).unwrap(),
            ServerFrame::ChannelSyncDigests {
                request_id: 3,
                channels: vec![ChannelDigest {
                    channel: "doc:d1".into(),
                    generation: "g1".into(),
                    seq: 3,
                    bytes: 10,
                }],
                denied: vec!["doc:x".into()],
            }
        );
    }

    #[test]
    fn deserialize_server_frame_matches_serde_for_all_variants_normal_and_pretty() {
        for frame in all_sample_frames() {
            let compact = serde_json::to_string(&frame).unwrap();
            assert!(
                peek_leading_type_tag(&compact).is_some(),
                "expected fast-path tag hit for {compact}"
            );
            let fast = deserialize_server_frame(&compact).unwrap();
            let std_de: ServerFrame = serde_json::from_str(&compact).unwrap();
            assert_eq!(fast, frame);
            assert_eq!(fast, std_de);

            let pretty = format!("  \n\t{}", serde_json::to_string_pretty(&frame).unwrap());
            assert!(
                peek_leading_type_tag(&pretty).is_some(),
                "expected fast-path tag hit for pretty JSON"
            );
            assert_eq!(deserialize_server_frame(&pretty).unwrap(), frame);
        }
    }

    #[test]
    fn deserialize_server_frame_handles_reordered_keys_via_fallback() {
        let reordered_cases: Vec<(&str, ServerFrame)> = vec![
            (
                r#"{"expires_at_ms":12345,"slices_granted":["workspace:w1"],"type":"ready"}"#,
                ServerFrame::Ready {
                    slices_granted: vec![SliceId::new("workspace:w1")],
                    expires_at_ms: 12345,
                },
            ),
            (
                r#"{"cursor":7,"slice":"workspace:w1","type":"snapshot_begin"}"#,
                ServerFrame::SnapshotBegin {
                    slice: SliceId::new("workspace:w1"),
                    cursor: 7,
                    resumed: false,
                },
            ),
            (
                r#"{"rows":[["t1",{"id":"t1","title":"Hi"}]],"table":"tasks","slice":"workspace:w1","type":"snapshot_chunk"}"#,
                ServerFrame::SnapshotChunk {
                    slice: SliceId::new("workspace:w1"),
                    table: "tasks".into(),
                    rows: vec![(
                        "t1".into(),
                        [
                            ("id".into(), json!("t1")),
                            ("title".into(), json!("Hi")),
                        ]
                        .into_iter()
                        .collect(),
                    )],
                },
            ),
            (
                r#"{"settled_request_ids":["r1"],"cursor":7,"slice":"workspace:w1","type":"snapshot_end"}"#,
                ServerFrame::SnapshotEnd {
                    slice: SliceId::new("workspace:w1"),
                    cursor: 7,
                    settled_request_ids: vec![RequestId::new("r1")],
                },
            ),
            (
                r#"{"ops":[{"id":"t1","op":"delete","table":"tasks"}],"tx_id":9,"cursor":8,"slice":"workspace:w1","type":"tx"}"#,
                ServerFrame::Tx(CommittedTx {
                    slice: SliceId::new("workspace:w1"),
                    cursor: 8,
                    tx_id: 9,
                    request_id: None,
                    ops: vec![RowOp::Delete {
                        table: "tasks".into(),
                        id: "t1".into(),
                    }],
                }),
            ),
            (
                r#"{"slice":"workspace:w1","type":"slice_revoked"}"#,
                ServerFrame::SliceRevoked {
                    slice: SliceId::new("workspace:w1"),
                },
            ),
            (
                r#"{"slice":"workspace:w1","type":"resync_required"}"#,
                ServerFrame::ResyncRequired {
                    slice: SliceId::new("workspace:w1"),
                },
            ),
            (
                r#"{"message":"boom","code":"err","type":"error"}"#,
                ServerFrame::Error {
                    code: "err".into(),
                    message: "boom".into(),
                },
            ),
            // Unicode-escaped `"type"` key falls back cleanly to standard serde deserialization.
            (
                r#"{"\u0074ype":"slice_revoked","slice":"workspace:w1"}"#,
                ServerFrame::SliceRevoked {
                    slice: SliceId::new("workspace:w1"),
                },
            ),
        ];

        for (raw, expected) in reordered_cases {
            assert_eq!(peek_leading_type_tag(raw), None);
            let parsed = deserialize_server_frame(raw).unwrap();
            let std_de: ServerFrame = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(parsed, std_de);
        }
    }

    #[test]
    fn deserialize_server_frame_rejects_malformed_and_unknown_variants() {
        let bad_inputs = [
            "",
            "not json",
            "[]",
            r#"{"type":"unknown_variant","slice":"w"}"#,
            r#"{"type":"snapshot_chunk","slice":"w"}"#,
            r#"{"type":"snapshot_begin","slice":"w","cursor":"not_a_number"}"#,
            r#"{"type":"slice_revoked","slice":"w"} trailing"#,
        ];
        for input in bad_inputs {
            assert!(
                deserialize_server_frame(input).is_err(),
                "expected error for input: {input}"
            );
            assert!(serde_json::from_str::<ServerFrame>(input).is_err());
        }
    }
}

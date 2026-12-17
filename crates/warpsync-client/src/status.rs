use serde::{Deserialize, Serialize};
use warpsync_protocol::SliceId;

/// High-level lifecycle state of the client's WebSocket sync session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnectionState {
    Disconnected,
    Connecting,
    Connected,
    Synced,
    Reconnecting,
    Error,
}

/// Snapshot of the WarpSync client's connection, slice sync, and pending mutation status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncStatus {
    pub state: ConnectionState,
    pub connected: bool,
    pub active_slices: Vec<SliceId>,
    pub synced_slices: Vec<SliceId>,
    pub pending_mutations: usize,
    pub reconnect_attempts: u32,
    pub last_error: Option<String>,
}

impl Default for SyncStatus {
    fn default() -> Self {
        Self {
            state: ConnectionState::Disconnected,
            connected: false,
            active_slices: Vec::new(),
            synced_slices: Vec::new(),
            pending_mutations: 0,
            reconnect_attempts: 0,
            last_error: None,
        }
    }
}

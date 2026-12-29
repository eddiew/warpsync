//! Configuration for [`crate::YjsModule`].

use serde::{Deserialize, Serialize};

/// Configuration for the modular Yjs (`yrs`) room engine.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct YjsConfig {
    /// Channel prefixes owned by the Yjs module (e.g. `["doc", "folder", "canvas", "deck", "task"]`).
    #[serde(default)]
    pub prefixes: Vec<String>,
    /// Whether to run `CREATE TABLE IF NOT EXISTS` migrations on startup (default `true`).
    #[serde(default = "default_auto_migrate")]
    pub auto_migrate: bool,
    /// Coalescing interval in milliseconds before appending buffered updates to Postgres
    /// (default `300`).
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    /// Maximum buffered delta bytes before flushing immediately (default `65536`).
    #[serde(default = "default_flush_batch_bytes")]
    pub flush_batch_bytes: usize,
    /// Compact deltas into the snapshot row after this many appended delta rows (default `64`).
    #[serde(default = "default_compact_after_updates")]
    pub compact_after_updates: usize,
    /// Compact deltas into the snapshot row after this many uncompacted bytes (default `262144`).
    #[serde(default = "default_compact_after_bytes")]
    pub compact_after_bytes: usize,
    /// Seconds to keep a room warm in memory after its last peer disconnects before compacting
    /// and unloading (default `30`).
    #[serde(default = "default_idle_unload_secs")]
    pub idle_unload_secs: u64,
    /// Optional HTTP endpoint called on cold miss (`POST { document_name } -> raw Yjs bytes | 204`)
    /// to seed an unstored document from an external relational row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_webhook_url: Option<String>,
    /// Optional HTTP endpoint called on a slow debounce (`POST { document_name, generation, seq }`)
    /// so an application backend can mirror Markdown/titles without blocking typing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror_webhook_url: Option<String>,
    /// Optional bearer secret sent to `seed_webhook_url` and `mirror_webhook_url`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_secret: Option<String>,
    /// Quiet-period debounce in milliseconds before invoking `mirror_webhook_url` (default `5000`).
    #[serde(default = "default_mirror_debounce_ms")]
    pub mirror_debounce_ms: u64,
    /// Maximum wait in milliseconds before invoking `mirror_webhook_url` during continuous typing
    /// (default `15000`).
    #[serde(default = "default_mirror_max_wait_ms")]
    pub mirror_max_wait_ms: u64,
    /// HTTP timeout for seed/mirror webhooks in milliseconds (default `10000`).
    #[serde(default = "default_webhook_timeout_ms")]
    pub webhook_timeout_ms: u64,
    /// Maximum byte size of a single channel payload served to `ChannelSyncPull` (default `2 MiB`).
    #[serde(default = "default_channel_sync_max_bytes")]
    pub channel_sync_max_bytes: usize,
    /// Maximum number of channels accepted in a single `ChannelSyncCheck` request (default `64`).
    #[serde(default = "default_channel_sync_max_check_channels")]
    pub channel_sync_max_check_channels: usize,
}

fn default_auto_migrate() -> bool {
    true
}

fn default_flush_interval_ms() -> u64 {
    300
}

fn default_flush_batch_bytes() -> usize {
    64 * 1024
}

fn default_compact_after_updates() -> usize {
    64
}

fn default_compact_after_bytes() -> usize {
    256 * 1024
}

fn default_idle_unload_secs() -> u64 {
    30
}

fn default_mirror_debounce_ms() -> u64 {
    5000
}

fn default_mirror_max_wait_ms() -> u64 {
    15_000
}

fn default_webhook_timeout_ms() -> u64 {
    10_000
}

fn default_channel_sync_max_bytes() -> usize {
    2 * 1024 * 1024
}

fn default_channel_sync_max_check_channels() -> usize {
    64
}

impl Default for YjsConfig {
    fn default() -> Self {
        Self {
            prefixes: Vec::new(),
            auto_migrate: default_auto_migrate(),
            flush_interval_ms: default_flush_interval_ms(),
            flush_batch_bytes: default_flush_batch_bytes(),
            compact_after_updates: default_compact_after_updates(),
            compact_after_bytes: default_compact_after_bytes(),
            idle_unload_secs: default_idle_unload_secs(),
            seed_webhook_url: None,
            mirror_webhook_url: None,
            webhook_secret: None,
            mirror_debounce_ms: default_mirror_debounce_ms(),
            mirror_max_wait_ms: default_mirror_max_wait_ms(),
            webhook_timeout_ms: default_webhook_timeout_ms(),
            channel_sync_max_bytes: default_channel_sync_max_bytes(),
            channel_sync_max_check_channels: default_channel_sync_max_check_channels(),
        }
    }
}

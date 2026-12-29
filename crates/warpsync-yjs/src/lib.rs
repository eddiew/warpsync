//! High-performance Rust Yjs (`yrs`) room module for WarpSync.
//!
//! `warpsync-yjs` plugs into `warpsync-channels` (and `warpsync-server`) via [`YjsModule`]:
//! - Zero-copy binary Yjs SyncStep1/SyncStep2/Update/Awareness/Stateless framing over WarpSync's
//!   existing WebSocket.
//! - Append-only Postgres delta persistence with background compaction into snapshots (eliminating
//!   full-document rewrites on every pause in typing).
//! - Cache generation validation on join so clients with a local SQLite snapshot only exchange diffs.
//! - Decoupled `seed_webhook_url` and `mirror_webhook_url` hooks plus `/internal/yjs/*` HTTP
//!   endpoints so rich-text/Markdown mirroring and agent edits stay in your application backend.

pub mod config;
pub mod module;
pub mod store;

pub use config::YjsConfig;
pub use module::{YjsMetricsSnapshot, YjsModule};
pub use store::{
    InMemoryYjsStore, PostgresYjsStore, StoredYjsDoc, UncompactedSize, YjsDocMeta, YjsStore,
    YjsStoreError, YjsSyncRead,
};

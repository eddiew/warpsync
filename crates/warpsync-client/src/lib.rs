//! Production async reconnecting WarpSync client runtime over typed SQLite.

pub mod channel_sync;
pub mod error;
pub mod runtime;
mod send_queue;
pub mod status;
pub mod token;

pub use channel_sync::{
    effective_max_synced_channel_bytes, CHANNEL_SYNC_CHECK_TIMEOUT, CHANNEL_SYNC_PULL_TIMEOUT,
    DEFAULT_MAX_SYNCED_CHANNEL_BYTES, MAX_CHANNEL_SYNC_CHECK_BATCH, MAX_CHANNEL_SYNC_RETRIES,
    MAX_PENDING_CHANNEL_SYNC_PULLS, MAX_PENDING_CHANNEL_SYNC_QUEUE,
};
pub use error::ClientError;
pub use runtime::{
    ChannelEvent, ChannelHandle, LocalClientConfig, QuerySubscription, ReadTxHandle, SliceHandle,
    SliceOptions, SyncSessionConfig, TableChangeSubscription, WarpSyncClient,
    WarpSyncClientConfig, WriteTxHandle, DEFAULT_READ_POOL_SIZE,
};
pub use send_queue::MutationOutcome;
pub use status::{ConnectionState, SyncStatus};
pub use token::{AuthSession, FnTokenProvider, StaticTokenProvider, TokenProvider};
pub use warpsync_sqlite::{
    ChannelCacheEntry, ChannelCacheRecord, ChannelCacheVersion, LocalWriteResult, OutgoingMutation,
    PendingMutation, RawQueryResult, TableChangeEvent, DEFAULT_CHANNEL_CACHE_MAX_BYTES,
};

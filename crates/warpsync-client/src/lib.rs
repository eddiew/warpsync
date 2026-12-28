//! Production async reconnecting WarpSync client runtime over typed SQLite.

pub mod error;
pub mod runtime;
mod send_queue;
pub mod status;
pub mod token;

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
    ChannelCacheEntry, LocalWriteResult, OutgoingMutation, PendingMutation, RawQueryResult,
    TableChangeEvent, DEFAULT_CHANNEL_CACHE_MAX_BYTES,
};

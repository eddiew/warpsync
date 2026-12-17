//! Production async reconnecting WarpSync client runtime over typed SQLite.

pub mod error;
pub mod runtime;
pub mod status;
pub mod token;

pub use error::ClientError;
pub use runtime::{
    ChannelEvent, ChannelHandle, LocalClientConfig, QuerySubscription, ReadTxHandle, SliceHandle,
    SliceOptions, SyncSessionConfig, TableChangeSubscription, WarpSyncClient,
    WarpSyncClientConfig, WriteTxHandle, DEFAULT_READ_POOL_SIZE,
};
pub use status::{ConnectionState, SyncStatus};
pub use token::{AuthSession, FnTokenProvider, StaticTokenProvider, TokenProvider};
pub use warpsync_sqlite::{LocalWriteResult, RawQueryResult, TableChangeEvent};

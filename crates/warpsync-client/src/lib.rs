//! Production async reconnecting WarpSync client runtime over typed SQLite.

pub mod error;
pub mod runtime;
pub mod status;
pub mod token;

pub use error::ClientError;
pub use runtime::{
    QuerySubscription, SliceHandle, SliceOptions, TableChangeSubscription, WarpSyncClient,
    WarpSyncClientConfig,
};
pub use status::{ConnectionState, SyncStatus};
pub use token::{AuthSession, FnTokenProvider, StaticTokenProvider, TokenProvider};
pub use warpsync_sqlite::{LocalWriteResult, TableChangeEvent};

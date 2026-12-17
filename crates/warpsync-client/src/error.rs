use thiserror::Error;
use warpsync_sqlite::SqliteError;

/// Errors returned by [`crate::WarpSyncClient`] and [`crate::TokenProvider`].
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] SqliteError),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("authentication error: {0}")]
    Auth(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("operation timed out")]
    Timeout,
    #[error("client is closed")]
    Closed,
}

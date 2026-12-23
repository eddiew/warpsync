use thiserror::Error;

/// Errors returned by `warpsync-sqlite` schema management, storage, and query operations.
#[derive(Debug, Error)]
pub enum SqliteError {
    #[error("invalid schema: {0}")]
    InvalidSchema(String),

    #[error("type mismatch for column '{column}' in table '{table}': {detail}")]
    TypeMismatch {
        table: String,
        column: String,
        detail: String,
    },

    #[error("duplicate pending request_id: {0}")]
    DuplicateRequestId(String),

    #[error("invalid base64 blob for column '{column}' in table '{table}'")]
    InvalidBase64 { table: String, column: String },

    #[error("protected table write denied on '{table}' ({action})")]
    ProtectedTableWrite { table: String, action: String },

    #[error("the server continued a snapshot of slice '{0}' that isn't stored here")]
    SnapshotNotSaved(String),

    #[error("sqlite error: {0}")]
    Rusqlite(#[from] rusqlite::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

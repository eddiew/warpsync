use thiserror::Error;
use warpsync_protocol::SourceError;

/// Errors produced by `warpsync-postgres` operations.
#[derive(Debug, Error)]
pub enum PgSyncError {
    #[error("postgres error: {0}")]
    Postgres(#[from] tokio_postgres::Error),
    #[error("connection pool error: {0}")]
    Pool(#[from] deadpool_postgres::PoolError),
    #[error("json serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid SQL identifier: {0:?}")]
    InvalidIdentifier(String),
    #[error("invalid snapshot specification: {0}")]
    InvalidSpec(String),
    #[error("invalid slice: {0}")]
    InvalidSlice(String),
    #[error("invalid outbox data: {0}")]
    InvalidData(String),
    #[error("trigger verification failed: {0}")]
    TriggerVerification(String),
}

impl From<PgSyncError> for SourceError {
    fn from(err: PgSyncError) -> Self {
        SourceError::Storage(err.to_string())
    }
}

/// Validates a SQL identifier against `[a-zA-Z_][a-zA-Z0-9_]*` to prevent SQL injection.
pub fn validate_identifier(ident: &str) -> Result<(), PgSyncError> {
    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return Err(PgSyncError::InvalidIdentifier(ident.to_string()));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(PgSyncError::InvalidIdentifier(ident.to_string()));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(PgSyncError::InvalidIdentifier(ident.to_string()));
    }
    Ok(())
}

/// Validates a static SQL `WHERE` filter predicate (e.g. `"deleted_at IS NULL"`).
///
/// Rejects empty/whitespace strings, statement terminators (`;`), SQL comments (`--`, `/*`, `*/`),
/// NUL bytes, and the internal trigger dollar-quote delimiter (`$warpsync_fn$`).
pub fn validate_filter_sql(filter: &str) -> Result<(), PgSyncError> {
    if filter.trim().is_empty() {
        return Err(PgSyncError::InvalidSpec(
            "filter_sql must not be empty or whitespace".into(),
        ));
    }
    if filter.contains('\0') {
        return Err(PgSyncError::InvalidSpec(
            "filter_sql must not contain NUL bytes".into(),
        ));
    }
    for forbidden in [";", "--", "/*", "*/", "$warpsync_fn$"] {
        if filter.contains(forbidden) {
            return Err(PgSyncError::InvalidSpec(format!(
                "filter_sql contains forbidden token {forbidden:?}"
            )));
        }
    }
    Ok(())
}

/// Converts a Postgres `BIGINT` (`i64`) transaction ID or cursor into `u64`.
pub(crate) fn i64_to_u64(value: i64, label: &str) -> Result<u64, PgSyncError> {
    u64::try_from(value)
        .map_err(|_| PgSyncError::InvalidData(format!("{label} must be non-negative, got {value}")))
}

/// Converts a `u64` cursor or limit into Postgres `BIGINT` (`i64`).
pub(crate) fn u64_to_i64(value: u64, label: &str) -> Result<i64, PgSyncError> {
    i64::try_from(value).map_err(|_| {
        PgSyncError::InvalidData(format!("{label} exceeds Postgres BIGINT max: {value}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifier_validation_accepts_safe_names() {
        for name in ["tasks", "_meta", "workspace_id", "Col123", "a_b_c_0"] {
            assert!(validate_identifier(name).is_ok(), "should accept {name}");
        }
    }

    #[test]
    fn identifier_validation_rejects_unsafe_names() {
        for name in [
            "",
            "1abc",
            "tasks; DROP TABLE tasks",
            "tasks--",
            "public.tasks",
            "\"tasks\"",
            "col name",
            "col-name",
            "tásks",
        ] {
            assert!(validate_identifier(name).is_err(), "should reject {name:?}");
        }
    }

    #[test]
    fn filter_sql_validation_accepts_safe_predicates_and_rejects_unsafe() {
        for ok in [
            "deleted_at IS NULL",
            "deleted_at IS NOT NULL",
            "workspace_id IS NULL AND archived = false",
            "status IN ('open', 'pending')",
        ] {
            assert!(validate_filter_sql(ok).is_ok(), "should accept {ok:?}");
        }
        for bad in [
            "",
            "   \t\n  ",
            "deleted_at IS NULL; DROP TABLE tasks",
            "deleted_at IS NULL -- comment",
            "deleted_at /* comment */ IS NULL",
            "deleted_at IS NULL */",
            "deleted_at = '$warpsync_fn$'",
            "deleted_at IS NULL\0",
        ] {
            assert!(validate_filter_sql(bad).is_err(), "should reject {bad:?}");
        }
    }
}

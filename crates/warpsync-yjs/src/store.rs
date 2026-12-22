//! Durable storage backends for Yjs snapshots and append-only binary deltas.

use deadpool_postgres::Pool;
use std::collections::HashMap;
use std::sync::RwLock;
use thiserror::Error;
use uuid::Uuid;
use warpsync_protocol::BoxFuture;

/// Errors returned by [`YjsStore`] implementations.
#[derive(Debug, Error)]
pub enum YjsStoreError {
    #[error("postgres pool error: {0}")]
    Pool(String),
    #[error("postgres query error: {0}")]
    Postgres(#[from] tokio_postgres::Error),
    #[error("storage error: {0}")]
    Other(String),
}

/// Persisted snapshot and uncompacted delta tail for a single Yjs document.
#[derive(Debug, Clone)]
pub struct StoredYjsDoc {
    pub generation: String,
    pub snapshot: Vec<u8>,
    pub updates: Vec<(i64, Vec<u8>)>,
}

/// Deltas of a document that are not yet part of its snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UncompactedSize {
    pub updates: usize,
    pub bytes: usize,
}

/// Pluggable persistence backend for [`crate::YjsModule`].
pub trait YjsStore: Send + Sync {
    /// Creates required schema/tables if they do not exist.
    fn migrate(&self) -> BoxFuture<'_, Result<(), YjsStoreError>>;

    /// Loads the stored snapshot and any uncompacted delta updates for `doc_name`.
    /// Returns `Ok(None)` if the document has never been persisted.
    fn load<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<Option<StoredYjsDoc>, YjsStoreError>>;

    /// Atomically creates the document row with `initial_state` if absent, returning either the
    /// newly inserted row or the existing winner (handling concurrent cold loaders cleanly).
    fn create_if_absent<'a>(
        &'a self,
        doc_name: &'a str,
        initial_state: &'a [u8],
    ) -> BoxFuture<'a, Result<StoredYjsDoc, YjsStoreError>>;

    /// Appends one merged binary delta update for `doc_name` (creating an empty snapshot row first
    /// if absent), returning `(seq, generation)`.
    fn append_update<'a>(
        &'a self,
        doc_name: &'a str,
        update: &'a [u8],
    ) -> BoxFuture<'a, Result<(i64, String), YjsStoreError>>;

    /// Returns how much of `doc_name` is stored as uncompacted deltas.
    fn uncompacted_size<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<UncompactedSize, YjsStoreError>>;

    /// Atomically writes a compacted snapshot and deletes uncompacted deltas `<= through_seq`.
    /// Returns the document's `generation`.
    fn compact<'a>(
        &'a self,
        doc_name: &'a str,
        snapshot: &'a [u8],
        through_seq: i64,
    ) -> BoxFuture<'a, Result<String, YjsStoreError>>;

    /// Deletes a document's snapshot and all uncompacted deltas.
    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>>;
}

/// Idempotent DDL migration creating WarpSync's internal Yjs tables (`warpsync.yjs_documents` and
/// `warpsync.yjs_updates`).
pub const YJS_MIGRATION_SQL: &str = "\
CREATE SCHEMA IF NOT EXISTS warpsync;
CREATE TABLE IF NOT EXISTS warpsync.yjs_documents (
    document_name TEXT PRIMARY KEY,
    state BYTEA NOT NULL,
    generation UUID NOT NULL DEFAULT gen_random_uuid(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS warpsync.yjs_updates (
    document_name TEXT NOT NULL,
    seq BIGSERIAL NOT NULL,
    update_data BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (document_name, seq)
);";

const SQL_SELECT_DOC: &str =
    "SELECT generation::text, state FROM warpsync.yjs_documents WHERE document_name = $1 LIMIT 1";
const SQL_SELECT_UPDATES: &str =
    "SELECT seq, update_data FROM warpsync.yjs_updates WHERE document_name = $1 ORDER BY seq ASC";
const SQL_SELECT_GENERATION: &str =
    "SELECT generation::text FROM warpsync.yjs_documents WHERE document_name = $1 LIMIT 1";
const SQL_SELECT_UNCOMPACTED_SIZE: &str =
    "SELECT count(*), coalesce(sum(octet_length(update_data)), 0)::bigint \
     FROM warpsync.yjs_updates WHERE document_name = $1";
const SQL_INSERT_IF_ABSENT: &str =
    "INSERT INTO warpsync.yjs_documents (document_name, state, updated_at) \
     VALUES ($1, $2, now()) \
     ON CONFLICT (document_name) DO NOTHING \
     RETURNING generation::text";
// Single-RTT writable CTE: avoids BEGIN/COMMIT round-trips and avoids rewriting a dead tuple on
// `warpsync.yjs_documents` during ordinary delta flushes.
const SQL_APPEND_UPDATE_CTE: &str =
    "WITH doc AS (\
         INSERT INTO warpsync.yjs_documents (document_name, state, updated_at) \
         VALUES ($1, ''::bytea, now()) \
         ON CONFLICT (document_name) DO NOTHING \
         RETURNING generation\
     ), \
     gen AS (\
         SELECT generation FROM doc \
         UNION ALL \
         SELECT generation FROM warpsync.yjs_documents WHERE document_name = $1\
     ), \
     ins AS (\
         INSERT INTO warpsync.yjs_updates (document_name, update_data) \
         VALUES ($1, $2) \
         RETURNING seq\
     ) \
     SELECT ins.seq, (SELECT generation::text FROM gen LIMIT 1) FROM ins";
// Single-RTT atomic compaction: upserts snapshot and prunes compacted deltas together.
const SQL_COMPACT_CTE: &str =
    "WITH up AS (\
         INSERT INTO warpsync.yjs_documents (document_name, state, updated_at) \
         VALUES ($1, $2, now()) \
         ON CONFLICT (document_name) DO UPDATE \
           SET state = EXCLUDED.state, updated_at = now() \
         RETURNING generation\
     ), \
     del AS (\
         DELETE FROM warpsync.yjs_updates WHERE document_name = $1 AND $3::bigint > 0 AND seq <= $3::bigint\
     ) \
     SELECT generation::text FROM up";
// Single-RTT atomic delete of both delta tail and snapshot row.
const SQL_DELETE_CTE: &str =
    "WITH del_u AS (DELETE FROM warpsync.yjs_updates WHERE document_name = $1) \
     DELETE FROM warpsync.yjs_documents WHERE document_name = $1";

/// Postgres-backed [`YjsStore`] managed internally by WarpSync in `warpsync.yjs_documents` and
/// `warpsync.yjs_updates`.
#[derive(Clone)]
pub struct PostgresYjsStore {
    pool: Pool,
}

impl PostgresYjsStore {
    /// Creates a [`PostgresYjsStore`] backed by `pool`.
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }

    /// Returns the idempotent DDL migration script for WarpSync's internal Yjs tables.
    pub fn migration_sql(&self) -> &'static str {
        YJS_MIGRATION_SQL
    }
}

impl YjsStore for PostgresYjsStore {
    fn migrate(&self) -> BoxFuture<'_, Result<(), YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            client.batch_execute(YJS_MIGRATION_SQL).await?;
            Ok(())
        })
    }

    fn load<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredYjsDoc>, YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let doc_stmt = client.prepare_cached(SQL_SELECT_DOC).await?;
            let Some(row) = client.query_opt(&doc_stmt, &[&doc_name]).await? else {
                return Ok(None);
            };
            let generation: String = row.get(0);
            let snapshot: Vec<u8> = row.get(1);

            let upd_stmt = client.prepare_cached(SQL_SELECT_UPDATES).await?;
            let rows = client.query(&upd_stmt, &[&doc_name]).await?;
            let mut updates = Vec::with_capacity(rows.len());
            for r in rows {
                updates.push((r.get::<_, i64>(0), r.get::<_, Vec<u8>>(1)));
            }

            Ok(Some(StoredYjsDoc {
                generation,
                snapshot,
                updates,
            }))
        })
    }

    fn create_if_absent<'a>(
        &'a self,
        doc_name: &'a str,
        initial_state: &'a [u8],
    ) -> BoxFuture<'a, Result<StoredYjsDoc, YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_INSERT_IF_ABSENT).await?;
            if let Some(row) = client
                .query_opt(&stmt, &[&doc_name, &initial_state])
                .await?
            {
                let generation: String = row.get(0);
                return Ok(StoredYjsDoc {
                    generation,
                    snapshot: initial_state.to_vec(),
                    updates: Vec::new(),
                });
            }
            drop(client);
            self.load(doc_name).await?.ok_or_else(|| {
                YjsStoreError::Other(format!(
                    "document {doc_name:?} vanished after insert conflict"
                ))
            })
        })
    }

    fn append_update<'a>(
        &'a self,
        doc_name: &'a str,
        update: &'a [u8],
    ) -> BoxFuture<'a, Result<(i64, String), YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_APPEND_UPDATE_CTE).await?;
            let row = client.query_one(&stmt, &[&doc_name, &update]).await?;
            let seq: i64 = row.get(0);
            let generation = match row.get::<_, Option<String>>(1) {
                Some(gen) => gen,
                None => {
                    // Concurrent cold creation committed between snapshot and conflict check.
                    let gen_stmt = client.prepare_cached(SQL_SELECT_GENERATION).await?;
                    client
                        .query_one(&gen_stmt, &[&doc_name])
                        .await?
                        .get::<_, String>(0)
                }
            };
            Ok((seq, generation))
        })
    }

    fn uncompacted_size<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<UncompactedSize, YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_SELECT_UNCOMPACTED_SIZE).await?;
            let row = client.query_one(&stmt, &[&doc_name]).await?;
            Ok(UncompactedSize {
                updates: row.get::<_, i64>(0) as usize,
                bytes: row.get::<_, i64>(1) as usize,
            })
        })
    }

    fn compact<'a>(
        &'a self,
        doc_name: &'a str,
        snapshot: &'a [u8],
        through_seq: i64,
    ) -> BoxFuture<'a, Result<String, YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_COMPACT_CTE).await?;
            let row = client
                .query_one(&stmt, &[&doc_name, &snapshot, &through_seq])
                .await?;
            Ok(row.get(0))
        })
    }

    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_DELETE_CTE).await?;
            client.execute(&stmt, &[&doc_name]).await?;
            Ok(())
        })
    }
}

/// Fast in-memory [`YjsStore`] for unit tests and non-Postgres embedded servers.
#[derive(Default)]
pub struct InMemoryYjsStore {
    inner: RwLock<InMemoryState>,
}

#[derive(Default)]
struct InMemoryState {
    next_seq: i64,
    docs: HashMap<String, StoredYjsDoc>,
}

impl InMemoryYjsStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a snapshot of stored `(snapshot_bytes, uncompacted_update_count)` for tests.
    pub fn inspect(&self, doc_name: &str) -> Option<(usize, usize, String)> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .docs
            .get(doc_name)
            .map(|d| (d.snapshot.len(), d.updates.len(), d.generation.clone()))
    }
}

impl YjsStore for InMemoryYjsStore {
    fn migrate(&self) -> BoxFuture<'_, Result<(), YjsStoreError>> {
        Box::pin(async { Ok(()) })
    }

    fn load<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<StoredYjsDoc>, YjsStoreError>> {
        Box::pin(async move {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Ok(guard.docs.get(doc_name).cloned())
        })
    }

    fn create_if_absent<'a>(
        &'a self,
        doc_name: &'a str,
        initial_state: &'a [u8],
    ) -> BoxFuture<'a, Result<StoredYjsDoc, YjsStoreError>> {
        Box::pin(async move {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let entry = guard
                .docs
                .entry(doc_name.to_string())
                .or_insert_with(|| StoredYjsDoc {
                    generation: Uuid::new_v4().to_string(),
                    snapshot: initial_state.to_vec(),
                    updates: Vec::new(),
                });
            Ok(entry.clone())
        })
    }

    fn append_update<'a>(
        &'a self,
        doc_name: &'a str,
        update: &'a [u8],
    ) -> BoxFuture<'a, Result<(i64, String), YjsStoreError>> {
        Box::pin(async move {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.next_seq += 1;
            let seq = guard.next_seq;
            let entry = guard
                .docs
                .entry(doc_name.to_string())
                .or_insert_with(|| StoredYjsDoc {
                    generation: Uuid::new_v4().to_string(),
                    snapshot: Vec::new(),
                    updates: Vec::new(),
                });
            entry.updates.push((seq, update.to_vec()));
            Ok((seq, entry.generation.clone()))
        })
    }

    fn uncompacted_size<'a>(
        &'a self,
        doc_name: &'a str,
    ) -> BoxFuture<'a, Result<UncompactedSize, YjsStoreError>> {
        Box::pin(async move {
            let guard = self
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let Some(doc) = guard.docs.get(doc_name) else {
                return Ok(UncompactedSize::default());
            };
            Ok(UncompactedSize {
                updates: doc.updates.len(),
                bytes: doc.updates.iter().map(|(_, update)| update.len()).sum(),
            })
        })
    }

    fn compact<'a>(
        &'a self,
        doc_name: &'a str,
        snapshot: &'a [u8],
        through_seq: i64,
    ) -> BoxFuture<'a, Result<String, YjsStoreError>> {
        Box::pin(async move {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let entry = guard
                .docs
                .entry(doc_name.to_string())
                .or_insert_with(|| StoredYjsDoc {
                    generation: Uuid::new_v4().to_string(),
                    snapshot: Vec::new(),
                    updates: Vec::new(),
                });
            entry.snapshot = snapshot.to_vec();
            if through_seq > 0 {
                entry.updates.retain(|(seq, _)| *seq > through_seq);
            }
            Ok(entry.generation.clone())
        })
    }

    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
        Box::pin(async move {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.docs.remove(doc_name);
            Ok(())
        })
    }
}

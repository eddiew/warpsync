//! Durable storage backends for Yjs snapshots and append-only binary deltas.

use crate::config::validate_sql_ident;
use deadpool_postgres::Pool;
use std::collections::HashMap;
use std::sync::RwLock;
use thiserror::Error;
use uuid::Uuid;
use warpsync_protocol::BoxFuture;

/// Errors returned by [`YjsStore`] implementations.
#[derive(Debug, Error)]
pub enum YjsStoreError {
    #[error("invalid yjs store config: {0}")]
    InvalidConfig(String),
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

struct PreparedQueries {
    migration_sql: String,
    select_doc: String,
    select_updates: String,
    select_generation: String,
    insert_if_absent: String,
    append_update_cte: String,
    compact_cte: String,
    delete_cte: String,
}

/// Postgres-backed [`YjsStore`] storing compacted snapshots in `<schema>.<documents_table>` and
/// append-only deltas in `<schema>.<updates_table>`.
#[derive(Clone)]
pub struct PostgresYjsStore {
    pool: Pool,
    sql: std::sync::Arc<PreparedQueries>,
}

impl PostgresYjsStore {
    /// Creates a validated [`PostgresYjsStore`] with precomputed SQL strings.
    pub fn new(
        pool: Pool,
        schema: impl Into<String>,
        documents_table: impl Into<String>,
        updates_table: impl Into<String>,
    ) -> Result<Self, YjsStoreError> {
        let schema = schema.into();
        let documents_table = documents_table.into();
        let updates_table = updates_table.into();
        validate_sql_ident(&schema).map_err(YjsStoreError::InvalidConfig)?;
        validate_sql_ident(&documents_table).map_err(YjsStoreError::InvalidConfig)?;
        validate_sql_ident(&updates_table).map_err(YjsStoreError::InvalidConfig)?;
        let docs = format!("\"{schema}\".\"{documents_table}\"");
        let updates = format!("\"{schema}\".\"{updates_table}\"");
        let sql = std::sync::Arc::new(PreparedQueries {
            migration_sql: format!(
                "CREATE SCHEMA IF NOT EXISTS \"{schema}\";\n\
                 CREATE TABLE IF NOT EXISTS {docs} (\n\
                     document_name TEXT PRIMARY KEY,\n\
                     state BYTEA NOT NULL,\n\
                     generation UUID NOT NULL DEFAULT gen_random_uuid(),\n\
                     updated_at TIMESTAMPTZ NOT NULL DEFAULT now()\n\
                 );\n\
                 CREATE TABLE IF NOT EXISTS {updates} (\n\
                     document_name TEXT NOT NULL,\n\
                     seq BIGSERIAL NOT NULL,\n\
                     update_data BYTEA NOT NULL,\n\
                     created_at TIMESTAMPTZ NOT NULL DEFAULT now(),\n\
                     PRIMARY KEY (document_name, seq)\n\
                 );"
            ),
            select_doc: format!(
                "SELECT generation::text, state FROM {docs} WHERE document_name = $1 LIMIT 1"
            ),
            select_updates: format!(
                "SELECT seq, update_data FROM {updates} WHERE document_name = $1 ORDER BY seq ASC"
            ),
            select_generation: format!(
                "SELECT generation::text FROM {docs} WHERE document_name = $1 LIMIT 1"
            ),
            insert_if_absent: format!(
                "INSERT INTO {docs} (document_name, state, updated_at) \
                 VALUES ($1, $2, now()) \
                 ON CONFLICT (document_name) DO NOTHING \
                 RETURNING generation::text"
            ),
            // Single-RTT writable CTE: avoids BEGIN/COMMIT round-trips and avoids rewriting a dead
            // tuple on `yjs_documents` during ordinary delta flushes.
            append_update_cte: format!(
                "WITH doc AS (\
                     INSERT INTO {docs} (document_name, state, updated_at) \
                     VALUES ($1, ''::bytea, now()) \
                     ON CONFLICT (document_name) DO NOTHING \
                     RETURNING generation\
                 ), \
                 gen AS (\
                     SELECT generation FROM doc \
                     UNION ALL \
                     SELECT generation FROM {docs} WHERE document_name = $1\
                 ), \
                 ins AS (\
                     INSERT INTO {updates} (document_name, update_data) \
                     VALUES ($1, $2) \
                     RETURNING seq\
                 ) \
                 SELECT ins.seq, (SELECT generation::text FROM gen LIMIT 1) FROM ins"
            ),
            // Single-RTT atomic compaction: upserts snapshot and prunes compacted deltas together.
            compact_cte: format!(
                "WITH up AS (\
                     INSERT INTO {docs} (document_name, state, updated_at) \
                     VALUES ($1, $2, now()) \
                     ON CONFLICT (document_name) DO UPDATE \
                       SET state = EXCLUDED.state, updated_at = now() \
                     RETURNING generation\
                 ), \
                 del AS (\
                     DELETE FROM {updates} WHERE document_name = $1 AND $3::bigint > 0 AND seq <= $3::bigint\
                 ) \
                 SELECT generation::text FROM up"
            ),
            // Single-RTT atomic delete of both delta tail and snapshot row.
            delete_cte: format!(
                "WITH del_u AS (DELETE FROM {updates} WHERE document_name = $1) \
                 DELETE FROM {docs} WHERE document_name = $1"
            ),
        });
        Ok(Self { pool, sql })
    }

    /// Returns the idempotent DDL migration script for this store's configured schema and tables.
    pub fn migration_sql(&self) -> &str {
        &self.sql.migration_sql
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
            client.batch_execute(&self.sql.migration_sql).await?;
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
            let doc_stmt = client.prepare_cached(&self.sql.select_doc).await?;
            let Some(row) = client.query_opt(&doc_stmt, &[&doc_name]).await? else {
                return Ok(None);
            };
            let generation: String = row.get(0);
            let snapshot: Vec<u8> = row.get(1);

            let upd_stmt = client.prepare_cached(&self.sql.select_updates).await?;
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
            let stmt = client.prepare_cached(&self.sql.insert_if_absent).await?;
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
            let stmt = client.prepare_cached(&self.sql.append_update_cte).await?;
            let row = client.query_one(&stmt, &[&doc_name, &update]).await?;
            let seq: i64 = row.get(0);
            let generation = match row.get::<_, Option<String>>(1) {
                Some(gen) => gen,
                None => {
                    // Concurrent cold creation committed between snapshot and conflict check.
                    let gen_stmt = client.prepare_cached(&self.sql.select_generation).await?;
                    client
                        .query_one(&gen_stmt, &[&doc_name])
                        .await?
                        .get::<_, String>(0)
                }
            };
            Ok((seq, generation))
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
            let stmt = client.prepare_cached(&self.sql.compact_cte).await?;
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
            let stmt = client.prepare_cached(&self.sql.delete_cte).await?;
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

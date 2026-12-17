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

/// Postgres-backed [`YjsStore`] storing compacted snapshots in `<schema>.<documents_table>` and
/// append-only deltas in `<schema>.<updates_table>`.
#[derive(Clone)]
pub struct PostgresYjsStore {
    pool: Pool,
    schema: String,
    documents_table: String,
    updates_table: String,
}

impl PostgresYjsStore {
    /// Creates a validated [`PostgresYjsStore`].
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
        Ok(Self {
            pool,
            schema,
            documents_table,
            updates_table,
        })
    }

    fn docs_fqn(&self) -> String {
        format!("\"{}\".\"{}\"", self.schema, self.documents_table)
    }

    fn updates_fqn(&self) -> String {
        format!("\"{}\".\"{}\"", self.schema, self.updates_table)
    }

    /// Returns the idempotent DDL migration script for this store's configured schema and tables.
    pub fn migration_sql(&self) -> String {
        let docs = self.docs_fqn();
        let updates = self.updates_fqn();
        format!(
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
             );",
            schema = self.schema,
            docs = docs,
            updates = updates,
        )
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
            let sql = self.migration_sql();
            client.batch_execute(&sql).await?;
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
            let doc_sql = format!(
                "SELECT generation::text, state FROM {} WHERE document_name = $1 LIMIT 1",
                self.docs_fqn()
            );
            let Some(row) = client.query_opt(&doc_sql, &[&doc_name]).await? else {
                return Ok(None);
            };
            let generation: String = row.get(0);
            let snapshot: Vec<u8> = row.get(1);

            let upd_sql = format!(
                "SELECT seq, update_data FROM {} WHERE document_name = $1 ORDER BY seq ASC",
                self.updates_fqn()
            );
            let rows = client.query(&upd_sql, &[&doc_name]).await?;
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
            let insert_sql = format!(
                "INSERT INTO {} (document_name, state, updated_at) \
                 VALUES ($1, $2, now()) \
                 ON CONFLICT (document_name) DO NOTHING \
                 RETURNING generation::text",
                self.docs_fqn()
            );
            if let Some(row) = client
                .query_opt(&insert_sql, &[&doc_name, &initial_state])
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
            let mut client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let tx = client.transaction().await?;
            let ensure_sql = format!(
                "INSERT INTO {} (document_name, state, updated_at) \
                 VALUES ($1, $2, now()) \
                 ON CONFLICT (document_name) DO UPDATE SET updated_at = now() \
                 RETURNING generation::text",
                self.docs_fqn()
            );
            let empty: &[u8] = &[];
            let gen_row = tx.query_one(&ensure_sql, &[&doc_name, &empty]).await?;
            let generation: String = gen_row.get(0);

            let append_sql = format!(
                "INSERT INTO {} (document_name, update_data) VALUES ($1, $2) RETURNING seq",
                self.updates_fqn()
            );
            let seq_row = tx.query_one(&append_sql, &[&doc_name, &update]).await?;
            let seq: i64 = seq_row.get(0);
            tx.commit().await?;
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
            let mut client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let tx = client.transaction().await?;
            let upsert_sql = format!(
                "INSERT INTO {} (document_name, state, updated_at) \
                 VALUES ($1, $2, now()) \
                 ON CONFLICT (document_name) DO UPDATE SET state = EXCLUDED.state, updated_at = now() \
                 RETURNING generation::text",
                self.docs_fqn()
            );
            let row = tx.query_one(&upsert_sql, &[&doc_name, &snapshot]).await?;
            let generation: String = row.get(0);

            if through_seq > 0 {
                let del_sql = format!(
                    "DELETE FROM {} WHERE document_name = $1 AND seq <= $2",
                    self.updates_fqn()
                );
                tx.execute(&del_sql, &[&doc_name, &through_seq]).await?;
            }
            tx.commit().await?;
            Ok(generation)
        })
    }

    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
        Box::pin(async move {
            let mut client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let tx = client.transaction().await?;
            let del_upd = format!("DELETE FROM {} WHERE document_name = $1", self.updates_fqn());
            let del_doc = format!("DELETE FROM {} WHERE document_name = $1", self.docs_fqn());
            tx.execute(&del_upd, &[&doc_name]).await?;
            tx.execute(&del_doc, &[&doc_name]).await?;
            tx.commit().await?;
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

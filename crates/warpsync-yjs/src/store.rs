//! Durable storage backends for Yjs snapshots and append-only binary deltas.

use bytes::Bytes;
use deadpool_postgres::Pool;
use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use thiserror::Error;
use uuid::Uuid;
use warpsync_protocol::BoxFuture;
use yrs::merge_updates_v1;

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
    pub compacted_seq: i64,
    pub snapshot: Vec<u8>,
    pub updates: Vec<(i64, Vec<u8>)>,
}

/// Compact version and byte-size metadata for a persisted Yjs document (fetched without reading
/// TOASTed snapshot bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YjsDocMeta {
    pub document_name: String,
    pub generation: String,
    pub seq: i64,
    pub bytes: u64,
}

/// Result of reading a Yjs document for background channel sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum YjsSyncRead {
    Data {
        generation: String,
        seq: i64,
        is_full_snapshot: bool,
        payload: Bytes,
    },
    UpToDate {
        generation: String,
        seq: i64,
    },
    TooLarge {
        bytes: u64,
    },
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

    /// Reads compact version/size metadata for existing documents in `doc_names` in one batch
    /// without triggering cold seeding or reading TOASTed snapshot bytes.
    ///
    /// Documents absent from storage are omitted from the returned list.
    fn metadata_batch<'a>(
        &'a self,
        doc_names: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<YjsDocMeta>, YjsStoreError>>;

    /// Reads either a merged delta-only payload (when `generation` matches and `since_seq` is at
    /// or past `compacted_seq`) or a merged full snapshot for `doc_name`, respecting `max_bytes`.
    ///
    /// Returns `Ok(None)` if `doc_name` does not exist in storage.
    fn read_since<'a>(
        &'a self,
        doc_name: &'a str,
        generation: Option<&'a str>,
        since_seq: Option<i64>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<Option<YjsSyncRead>, YjsStoreError>>;
}

/// Idempotent DDL migration creating WarpSync's internal Yjs tables (`warpsync.yjs_documents` and
/// `warpsync.yjs_updates`).
///
/// Column additions are guarded against `information_schema.columns` so steady-state startups take
/// zero `ACCESS EXCLUSIVE` locks, and the `yjs_updates.seq` sequence is only advanced monotonically
/// (never rewound below existing `last_value` or `compacted_seq`).
pub const YJS_MIGRATION_SQL: &str = "\
CREATE SCHEMA IF NOT EXISTS warpsync;
CREATE TABLE IF NOT EXISTS warpsync.yjs_documents (
    document_name TEXT PRIMARY KEY,
    state BYTEA NOT NULL,
    generation UUID NOT NULL DEFAULT gen_random_uuid(),
    compacted_seq BIGINT NOT NULL DEFAULT 0,
    state_bytes INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'warpsync'
          AND table_name = 'yjs_documents'
          AND column_name = 'compacted_seq'
    ) THEN
        ALTER TABLE warpsync.yjs_documents ADD COLUMN compacted_seq BIGINT NOT NULL DEFAULT 0;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'warpsync'
          AND table_name = 'yjs_documents'
          AND column_name = 'state_bytes'
    ) THEN
        ALTER TABLE warpsync.yjs_documents ADD COLUMN state_bytes INTEGER NOT NULL DEFAULT 0;
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS warpsync.yjs_updates (
    document_name TEXT NOT NULL,
    seq BIGSERIAL NOT NULL,
    update_data BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (document_name, seq)
);
DO $$
DECLARE
    seq_name text := pg_get_serial_sequence('warpsync.yjs_updates', 'seq');
    cur_val bigint;
    is_called_flag boolean;
    target_val bigint;
BEGIN
    IF seq_name IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(hashtextextended(seq_name, 0));
        EXECUTE format('SELECT last_value, is_called FROM %s', seq_name)
            INTO cur_val, is_called_flag;
        SELECT GREATEST(
            COALESCE(cur_val, 1),
            COALESCE((SELECT MAX(compacted_seq) FROM warpsync.yjs_documents), 1),
            COALESCE((SELECT MAX(seq) FROM warpsync.yjs_updates), 1),
            1
        ) INTO target_val;
        IF NOT is_called_flag OR target_val > cur_val THEN
            PERFORM setval(seq_name, target_val, true);
        END IF;
    END IF;
END $$;";

const SQL_DOC_XACT_LOCK: &str =
    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))";
// Single-RTT atomic document + delta load under one MVCC snapshot:
// row kind 0 carries the base snapshot once, followed by kind 1 delta rows ordered by `seq ASC`,
// preventing torn reads when `compact()` commits concurrently.
const SQL_LOAD_ATOMIC: &str =
    "SELECT 0 AS kind, d.generation::text AS generation, d.compacted_seq AS seq, d.state AS data \
     FROM warpsync.yjs_documents d \
     WHERE d.document_name = $1 \
     UNION ALL \
     SELECT 1 AS kind, NULL::text AS generation, u.seq AS seq, u.update_data AS data \
     FROM warpsync.yjs_updates u \
     WHERE u.document_name = $1 \
       AND EXISTS (SELECT 1 FROM warpsync.yjs_documents d WHERE d.document_name = $1) \
     ORDER BY kind ASC, seq ASC";
const SQL_SELECT_GENERATION: &str =
    "SELECT generation::text FROM warpsync.yjs_documents WHERE document_name = $1 LIMIT 1";
const SQL_SELECT_UNCOMPACTED_SIZE: &str =
    "SELECT count(*), coalesce(sum(octet_length(update_data)), 0)::bigint \
     FROM warpsync.yjs_updates WHERE document_name = $1";
const SQL_INSERT_IF_ABSENT: &str =
    "INSERT INTO warpsync.yjs_documents (document_name, state, compacted_seq, state_bytes, updated_at) \
     VALUES ($1, $2, 1, octet_length($2::bytea), now()) \
     ON CONFLICT (document_name) DO NOTHING \
     RETURNING generation::text";
// Single-RTT auto-commit writable CTE with inline transaction-scoped advisory lock:
// `lk` is materialized first (volatile function) before `doc` and `ins` execute, serializing
// per-document `seq` allocation and commit order in 1 network RTT (PgBouncer transaction-pool safe).
const SQL_APPEND_UPDATE_CTE: &str =
    "WITH lk AS (\
         SELECT pg_advisory_xact_lock(hashtextextended($1, 0)) AS locked\
     ), \
     doc AS (\
         INSERT INTO warpsync.yjs_documents (document_name, state, updated_at) \
         SELECT $1, ''::bytea, now() FROM lk \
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
         SELECT $1, $2 FROM lk \
         RETURNING seq\
     ) \
     SELECT ins.seq, (SELECT generation::text FROM gen LIMIT 1) FROM ins";
// Single-RTT atomic compaction with inline transaction-scoped advisory lock:
// upserts snapshot and prunes compacted deltas `<= through_seq` together in 1 network RTT,
// refusing to overwrite `state` if a newer compaction (`compacted_seq > through_seq`) already won.
const SQL_COMPACT_CTE: &str =
    "WITH lk AS (\
         SELECT pg_advisory_xact_lock(hashtextextended($1, 0)) AS locked\
     ), \
     up AS (\
         INSERT INTO warpsync.yjs_documents (document_name, state, compacted_seq, state_bytes, updated_at) \
         SELECT $1, $2, GREATEST($3::bigint, 1), octet_length($2::bytea), now() FROM lk \
         ON CONFLICT (document_name) DO UPDATE \
           SET state = CASE \
                 WHEN GREATEST($3::bigint, 1) >= warpsync.yjs_documents.compacted_seq \
                 THEN EXCLUDED.state \
                 ELSE warpsync.yjs_documents.state \
               END, \
               compacted_seq = GREATEST(warpsync.yjs_documents.compacted_seq, $3::bigint, 1), \
               state_bytes = CASE \
                 WHEN GREATEST($3::bigint, 1) >= warpsync.yjs_documents.compacted_seq \
                 THEN octet_length($2::bytea) \
                 ELSE warpsync.yjs_documents.state_bytes \
               END, \
               updated_at = now() \
         RETURNING generation\
     ), \
     del AS (\
         DELETE FROM warpsync.yjs_updates \
         USING lk \
         WHERE document_name = $1 AND $3::bigint > 0 AND seq <= $3::bigint\
     ) \
     SELECT generation::text FROM up";
// Atomic delete of both delta tail and snapshot row (executed inside a transaction after
// `SQL_DOC_XACT_LOCK` so its READ COMMITTED snapshot sees any concurrent `append_update` that
// committed before the advisory lock was granted, preventing orphaned `yjs_updates` rows).
const SQL_DELETE_CTE: &str =
    "WITH del_u AS (DELETE FROM warpsync.yjs_updates WHERE document_name = $1) \
     DELETE FROM warpsync.yjs_documents WHERE document_name = $1";
// Batched zero-TOAST metadata query for slice channel digests.
const SQL_METADATA_BATCH: &str =
    "SELECT \
         d.document_name, \
         d.generation::text, \
         GREATEST(d.compacted_seq, COALESCE(u.max_seq, 0), 1)::bigint AS seq, \
         ((CASE WHEN d.state_bytes > 0 THEN d.state_bytes ELSE octet_length(d.state) END)::bigint \
          + COALESCE(u.delta_bytes, 0))::bigint AS bytes \
     FROM warpsync.yjs_documents d \
     LEFT JOIN (\
         SELECT \
             document_name, \
             MAX(seq) AS max_seq, \
             COALESCE(SUM(octet_length(update_data)), 0)::bigint AS delta_bytes \
         FROM warpsync.yjs_updates \
         WHERE document_name = ANY($1) \
         GROUP BY document_name\
     ) u ON u.document_name = d.document_name \
     WHERE d.document_name = ANY($1)";
// Zero-TOAST single-doc metadata check used before loading full snapshots.
const SQL_SELECT_DOC_META: &str =
    "SELECT \
         d.generation::text, \
         d.compacted_seq, \
         ((CASE WHEN d.state_bytes > 0 THEN d.state_bytes ELSE octet_length(d.state) END)::bigint \
          + COALESCE((SELECT SUM(octet_length(update_data)) FROM warpsync.yjs_updates WHERE document_name = $1), 0))::bigint AS total_bytes \
     FROM warpsync.yjs_documents d \
     WHERE d.document_name = $1 \
     LIMIT 1";
// Single-MVCC-snapshot delta-only read + full-size metadata:
// - Never touches TOASTed `d.state` when `d.state_bytes > 0`
// - Folds all 3 `yjs_updates` aggregates into a single indexed `LEFT JOIN`
// - Requires `d.compacted_seq > 0` (or empty base `state`) so a legacy/v0.7.0-compacted row with
//   `compacted_seq = 0` safely falls back to a full snapshot
// - Only joins/transfers `u.update_data` when generation matches, `since_seq >= compacted_seq`,
//   and delta bytes fit within `$4` (`max_bytes`)
// - Returns `total_bytes` in the same row so a delta fast-path miss skips `SQL_SELECT_DOC_META`
const SQL_SELECT_DELTAS_SINCE: &str =
    "WITH doc AS (\
         SELECT \
             d.document_name, \
             d.generation::text AS generation, \
             d.compacted_seq, \
             (d.compacted_seq > 0 OR (d.state_bytes = 0 AND octet_length(d.state) = 0)) AS can_delta_base, \
             (CASE WHEN d.state_bytes > 0 THEN d.state_bytes ELSE octet_length(d.state) END)::bigint AS base_bytes, \
             COALESCE(agg.max_update_seq, 0)::bigint AS max_update_seq, \
             COALESCE(agg.all_delta_bytes, 0)::bigint AS all_delta_bytes, \
             COALESCE(agg.since_delta_bytes, 0)::bigint AS since_delta_bytes \
         FROM warpsync.yjs_documents d \
         LEFT JOIN (\
             SELECT \
                 document_name, \
                 MAX(seq) AS max_update_seq, \
                 COALESCE(SUM(octet_length(update_data)), 0)::bigint AS all_delta_bytes, \
                 COALESCE(SUM(octet_length(update_data)) FILTER (WHERE seq > $2), 0)::bigint AS since_delta_bytes \
             FROM warpsync.yjs_updates \
             WHERE document_name = $1 \
             GROUP BY document_name\
         ) agg ON agg.document_name = d.document_name \
         WHERE d.document_name = $1 \
         LIMIT 1\
     ) \
     SELECT \
         doc.generation, \
         doc.compacted_seq, \
         doc.can_delta_base, \
         GREATEST(doc.compacted_seq, doc.max_update_seq, 1)::bigint AS effective_seq, \
         (doc.base_bytes + doc.all_delta_bytes)::bigint AS total_bytes, \
         doc.since_delta_bytes, \
         u.seq, \
         u.update_data \
     FROM doc \
     LEFT JOIN warpsync.yjs_updates u \
       ON u.document_name = doc.document_name \
      AND u.seq > $2 \
      AND doc.generation = $3 \
      AND doc.can_delta_base \
      AND $2 >= doc.compacted_seq \
      AND doc.since_delta_bytes <= $4 \
     ORDER BY u.seq ASC";
// Single-MVCC-snapshot full-doc read: sends `d.state` only on row 1 so large snapshots are never duplicated across delta rows.
const SQL_SELECT_FULL_SNAPSHOT: &str =
    "SELECT \
         d.generation::text, \
         d.compacted_seq, \
         CASE WHEN row_number() OVER (ORDER BY u.seq ASC NULLS FIRST) = 1 THEN d.state ELSE ''::bytea END AS state, \
         u.seq, \
         u.update_data \
     FROM warpsync.yjs_documents d \
     LEFT JOIN warpsync.yjs_updates u \
       ON u.document_name = d.document_name \
     WHERE d.document_name = $1 \
     ORDER BY u.seq ASC";

async fn merge_non_empty_updates_async(parts: Vec<Vec<u8>>) -> Result<Bytes, YjsStoreError> {
    let mut non_empty: Vec<Vec<u8>> = parts.into_iter().filter(|s| !s.is_empty()).collect();
    match non_empty.len() {
        0 => Ok(Bytes::new()),
        1 => Ok(Bytes::from(non_empty.remove(0))),
        _ => tokio::task::spawn_blocking(move || {
            let refs: Vec<&[u8]> = non_empty.iter().map(Vec::as_slice).collect();
            merge_updates_v1(&refs)
                .map(Bytes::from)
                .map_err(|e| YjsStoreError::Other(format!("failed to merge Yjs updates: {e}")))
        })
        .await
        .map_err(|e| YjsStoreError::Other(format!("Yjs merge worker failed: {e}")))?,
    }
}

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
            let stmt = client.prepare_cached(SQL_LOAD_ATOMIC).await?;
            let rows = client.query(&stmt, &[&doc_name]).await?;
            let mut iter = rows.into_iter();
            let Some(first) = iter.next() else {
                return Ok(None);
            };
            let kind: i32 = first.get(0);
            if kind != 0 {
                return Ok(None);
            }
            let generation: String = first
                .get::<_, Option<String>>(1)
                .ok_or_else(|| YjsStoreError::Other("missing document generation".into()))?;
            let compacted_seq: i64 = first.get(2);
            let snapshot: Vec<u8> = first.get(3);

            let mut updates = Vec::with_capacity(iter.len());
            for r in iter {
                updates.push((r.get::<_, i64>(2), r.get::<_, Vec<u8>>(3)));
            }

            Ok(Some(StoredYjsDoc {
                generation,
                compacted_seq,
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
                    compacted_seq: 1,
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
            // Single-RTT auto-commit CTE: acquires per-doc `pg_advisory_xact_lock` inside `lk`
            // before inserting so commit order strictly matches `seq` order in 1 RTT.
            let row = client.query_one(&stmt, &[&doc_name, &update]).await?;
            let seq: i64 = row.get(0);
            let generation = match row.get::<_, Option<String>>(1) {
                Some(gen) => gen,
                None => {
                    // Concurrent cold create committed while `lk` waited, so our statement
                    // snapshot missed the winner row; fetch it under a fresh snapshot.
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
            Ok(row.get::<_, String>(0))
        })
    }

    fn delete<'a>(&'a self, doc_name: &'a str) -> BoxFuture<'a, Result<(), YjsStoreError>> {
        Box::pin(async move {
            let mut client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let lock_stmt = client.prepare_cached(SQL_DOC_XACT_LOCK).await?;
            let stmt = client.prepare_cached(SQL_DELETE_CTE).await?;
            // Take the per-doc advisory lock in a preceding statement so the subsequent
            // `SQL_DELETE_CTE` acquires a fresh READ COMMITTED snapshot after any concurrent
            // `append_update` finishes committing (preventing orphaned `yjs_updates` rows).
            let tx = client.transaction().await?;
            tx.execute(&lock_stmt, &[&doc_name]).await?;
            tx.execute(&stmt, &[&doc_name]).await?;
            tx.commit().await?;
            Ok(())
        })
    }

    fn metadata_batch<'a>(
        &'a self,
        doc_names: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<YjsDocMeta>, YjsStoreError>> {
        Box::pin(async move {
            if doc_names.is_empty() {
                return Ok(Vec::new());
            }
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let stmt = client.prepare_cached(SQL_METADATA_BATCH).await?;
            let rows = client.query(&stmt, &[&doc_names]).await?;
            let mut by_name: HashMap<String, YjsDocMeta> = HashMap::with_capacity(rows.len());
            for row in rows {
                let document_name: String = row.get(0);
                let generation: String = row.get(1);
                let seq: i64 = row.get(2);
                let bytes: i64 = row.get(3);
                by_name.insert(
                    document_name.clone(),
                    YjsDocMeta {
                        document_name,
                        generation,
                        seq,
                        bytes: u64::try_from(bytes.max(0)).unwrap_or(0),
                    },
                );
            }
            let mut ordered = Vec::with_capacity(by_name.len());
            let mut seen = HashSet::with_capacity(doc_names.len());
            for name in doc_names {
                if seen.insert(name.as_str()) {
                    if let Some(meta) = by_name.remove(name) {
                        ordered.push(meta);
                    }
                }
            }
            Ok(ordered)
        })
    }

    fn read_since<'a>(
        &'a self,
        doc_name: &'a str,
        generation: Option<&'a str>,
        since_seq: Option<i64>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<Option<YjsSyncRead>, YjsStoreError>> {
        Box::pin(async move {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| YjsStoreError::Pool(e.to_string()))?;
            let max_bytes_i64 = i64::try_from(max_bytes).unwrap_or(i64::MAX);
            let mut known_total_bytes: Option<u64> = None;

            // Delta-only fast path: single MVCC snapshot, zero TOAST on `d.state`, never transfers
            // `u.update_data` on fast-path miss or when delta bytes exceed `max_bytes`.
            if let (Some(req_gen), Some(s)) = (generation, since_seq) {
                if s > 0 {
                    let delta_stmt = client.prepare_cached(SQL_SELECT_DELTAS_SINCE).await?;
                    let rows = client
                        .query(&delta_stmt, &[&doc_name, &s, &req_gen, &max_bytes_i64])
                        .await?;
                    let Some(first) = rows.first() else {
                        return Ok(None);
                    };
                    let doc_gen: String = first.get(0);
                    let compacted_seq: i64 = first.get(1);
                    let can_delta_base: bool = first.get(2);
                    let effective_seq: i64 = first.get(3);
                    let total_bytes =
                        u64::try_from(first.get::<_, i64>(4).max(0)).unwrap_or(0);
                    let since_delta_bytes =
                        u64::try_from(first.get::<_, i64>(5).max(0)).unwrap_or(0);
                    known_total_bytes = Some(total_bytes);

                    if doc_gen == req_gen && can_delta_base && s >= compacted_seq {
                        if since_delta_bytes > max_bytes as u64 {
                            return Ok(Some(YjsSyncRead::TooLarge {
                                bytes: since_delta_bytes,
                            }));
                        }
                        let mut deltas: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
                        let mut max_seq = effective_seq;
                        for row in rows {
                            let seq_opt: Option<i64> = row.get(6);
                            let data_opt: Option<Vec<u8>> = row.get(7);
                            if let (Some(seq), Some(data)) = (seq_opt, data_opt) {
                                max_seq = max_seq.max(seq);
                                if !data.is_empty() {
                                    deltas.push(data);
                                }
                            }
                        }
                        drop(client);
                        if deltas.is_empty() {
                            return Ok(Some(YjsSyncRead::UpToDate {
                                generation: doc_gen,
                                seq: max_seq,
                            }));
                        }
                        let payload = merge_non_empty_updates_async(deltas).await?;
                        if payload.len() > max_bytes {
                            return Ok(Some(YjsSyncRead::TooLarge {
                                bytes: payload.len() as u64,
                            }));
                        }
                        return Ok(Some(YjsSyncRead::Data {
                            generation: doc_gen,
                            seq: max_seq,
                            is_full_snapshot: false,
                            payload,
                        }));
                    }
                }
            }

            // Full-snapshot path: reuse `total_bytes` if the delta probe already fetched it (saving
            // 1 RTT), otherwise run the zero-TOAST metadata pre-check before touching `d.state`.
            let total_bytes = match known_total_bytes {
                Some(tb) => tb,
                None => {
                    let meta_stmt = client.prepare_cached(SQL_SELECT_DOC_META).await?;
                    let Some(meta_row) = client.query_opt(&meta_stmt, &[&doc_name]).await? else {
                        return Ok(None);
                    };
                    u64::try_from(meta_row.get::<_, i64>(2).max(0)).unwrap_or(0)
                }
            };
            if total_bytes > max_bytes as u64 {
                return Ok(Some(YjsSyncRead::TooLarge { bytes: total_bytes }));
            }

            let full_stmt = client.prepare_cached(SQL_SELECT_FULL_SNAPSHOT).await?;
            let rows = client.query(&full_stmt, &[&doc_name]).await?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let doc_gen: String = first.get(0);
            let compacted_seq: i64 = first.get(1);
            let snapshot: Vec<u8> = first.get(2);
            let mut max_seq = compacted_seq.max(1);
            let mut raw_bytes: u64 = snapshot.len() as u64;
            let mut parts: Vec<Vec<u8>> = Vec::with_capacity(1 + rows.len());
            if !snapshot.is_empty() {
                parts.push(snapshot);
            }
            for row in rows {
                let seq_opt: Option<i64> = row.get(3);
                let data_opt: Option<Vec<u8>> = row.get(4);
                if let (Some(seq), Some(data)) = (seq_opt, data_opt) {
                    max_seq = max_seq.max(seq);
                    raw_bytes = raw_bytes.saturating_add(data.len() as u64);
                    if !data.is_empty() {
                        parts.push(data);
                    }
                }
            }
            drop(client);
            if raw_bytes > max_bytes as u64 {
                return Ok(Some(YjsSyncRead::TooLarge { bytes: raw_bytes }));
            }

            let payload = merge_non_empty_updates_async(parts).await?;
            if payload.len() > max_bytes {
                return Ok(Some(YjsSyncRead::TooLarge {
                    bytes: payload.len() as u64,
                }));
            }
            Ok(Some(YjsSyncRead::Data {
                generation: doc_gen,
                seq: max_seq,
                is_full_snapshot: true,
                payload,
            }))
        })
    }
}

/// Fast in-memory [`YjsStore`] for unit tests and non-Postgres embedded servers.
pub struct InMemoryYjsStore {
    inner: RwLock<InMemoryState>,
}

impl Default for InMemoryYjsStore {
    fn default() -> Self {
        Self::new()
    }
}

struct InMemoryState {
    next_seq: i64,
    docs: HashMap<String, StoredYjsDoc>,
}

impl InMemoryYjsStore {
    pub fn new() -> Self {
        // Start delta sequence numbers at 2 (after `next_seq += 1`) so the first appended delta
        // is strictly greater than `compacted_seq = 1` assigned by `create_if_absent`.
        Self {
            inner: RwLock::new(InMemoryState {
                next_seq: 1,
                docs: HashMap::new(),
            }),
        }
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
                    compacted_seq: 1,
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
                    compacted_seq: 0,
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
                    compacted_seq: 0,
                    snapshot: Vec::new(),
                    updates: Vec::new(),
                });
            let target_seq = through_seq.max(1);
            if target_seq >= entry.compacted_seq {
                entry.snapshot = snapshot.to_vec();
                entry.compacted_seq = target_seq;
            }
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

    fn metadata_batch<'a>(
        &'a self,
        doc_names: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<YjsDocMeta>, YjsStoreError>> {
        Box::pin(async move {
            if doc_names.is_empty() {
                return Ok(Vec::new());
            }
            let guard = self
                .inner
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut out = Vec::with_capacity(doc_names.len());
            let mut seen = HashSet::with_capacity(doc_names.len());
            for name in doc_names {
                if !seen.insert(name.as_str()) {
                    continue;
                }
                if let Some(doc) = guard.docs.get(name) {
                    let max_update_seq = doc.updates.last().map(|(seq, _)| *seq).unwrap_or(0);
                    let seq = doc.compacted_seq.max(max_update_seq).max(1);
                    let delta_bytes: u64 =
                        doc.updates.iter().map(|(_, u)| u.len() as u64).sum();
                    let bytes = (doc.snapshot.len() as u64).saturating_add(delta_bytes);
                    out.push(YjsDocMeta {
                        document_name: name.clone(),
                        generation: doc.generation.clone(),
                        seq,
                        bytes,
                    });
                }
            }
            Ok(out)
        })
    }

    fn read_since<'a>(
        &'a self,
        doc_name: &'a str,
        generation: Option<&'a str>,
        since_seq: Option<i64>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<Option<YjsSyncRead>, YjsStoreError>> {
        Box::pin(async move {
            let doc = {
                let guard = self
                    .inner
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let Some(doc) = guard.docs.get(doc_name) else {
                    return Ok(None);
                };
                doc.clone()
            };

            let max_update_seq = doc.updates.last().map(|(seq, _)| *seq).unwrap_or(0);
            let effective_seq = doc.compacted_seq.max(max_update_seq).max(1);
            let can_delta_base = doc.compacted_seq > 0 || doc.snapshot.is_empty();

            if let (Some(req_gen), Some(s)) = (generation, since_seq) {
                if req_gen == doc.generation && can_delta_base && s > 0 && s >= doc.compacted_seq {
                    let deltas: Vec<Vec<u8>> = doc
                        .updates
                        .iter()
                        .filter(|(seq, _)| *seq > s)
                        .filter(|(_, data)| !data.is_empty())
                        .map(|(_, data)| data.clone())
                        .collect();
                    if deltas.is_empty() {
                        return Ok(Some(YjsSyncRead::UpToDate {
                            generation: doc.generation,
                            seq: effective_seq,
                        }));
                    }
                    let delta_bytes: u64 = deltas.iter().map(|d| d.len() as u64).sum();
                    if delta_bytes > max_bytes as u64 {
                        return Ok(Some(YjsSyncRead::TooLarge { bytes: delta_bytes }));
                    }
                    let payload = merge_non_empty_updates_async(deltas).await?;
                    if payload.len() > max_bytes {
                        return Ok(Some(YjsSyncRead::TooLarge {
                            bytes: payload.len() as u64,
                        }));
                    }
                    return Ok(Some(YjsSyncRead::Data {
                        generation: doc.generation,
                        seq: effective_seq,
                        is_full_snapshot: false,
                        payload,
                    }));
                }
            }

            let delta_bytes: u64 = doc.updates.iter().map(|(_, u)| u.len() as u64).sum();
            let total_bytes = (doc.snapshot.len() as u64).saturating_add(delta_bytes);
            if total_bytes > max_bytes as u64 {
                return Ok(Some(YjsSyncRead::TooLarge { bytes: total_bytes }));
            }

            let mut parts: Vec<Vec<u8>> = Vec::with_capacity(1 + doc.updates.len());
            if !doc.snapshot.is_empty() {
                parts.push(doc.snapshot);
            }
            for (_, data) in doc.updates {
                parts.push(data);
            }
            let payload = merge_non_empty_updates_async(parts).await?;
            if payload.len() > max_bytes {
                return Ok(Some(YjsSyncRead::TooLarge {
                    bytes: payload.len() as u64,
                }));
            }
            Ok(Some(YjsSyncRead::Data {
                generation: doc.generation,
                seq: effective_seq,
                is_full_snapshot: true,
                payload,
            }))
        })
    }
}

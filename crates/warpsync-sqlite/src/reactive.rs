use crate::codec::SqlValue;
use crate::error::SqliteError;
use crate::schema::{SchemaDef, SchemaDiffReport};
use crate::store::{
    ApplyOutcome, ChannelCacheEntry, ChannelCacheRecord, ChannelCacheVersion, LocalWriteResult,
    OutgoingMutation, PendingMutation, RawCell, RawQueryResult, SqliteClientStore,
    SyncedChannelCacheWrite,
};
use rusqlite::Transaction;
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::mpsc::{self, Receiver};
use warpsync_protocol::{
    Cursor, RequestId, RowKey, RowMap, RowOp, ServerFrame, SliceId, SliceSubscription,
};

/// Opaque identifier for a registered reactive SQLite query subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(pub u64);

/// Event emitted to table-level change subscribers when one or more local SQLite tables change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableChangeEvent {
    pub tables: BTreeSet<String>,
}

/// Identifier for a registered table-level change listener.
pub type TableSubscriptionId = u64;

struct TableListener {
    filter: Option<BTreeSet<String>>,
    callback: Box<dyn FnMut(&TableChangeEvent) + Send + 'static>,
}

struct Subscription {
    sql: String,
    params: Vec<SqlValue>,
    watched_tables: BTreeSet<String>,
    prev_cells: Vec<RawCell>,
    prev_row_count: usize,
    prev_col_count: usize,
    callback: Box<dyn FnMut(Vec<RowMap>) -> bool + Send + 'static>,
}

/// Reactive local query wrapper around `SqliteClientStore`.
///
/// Tracks SQL subscriptions and re-evaluates only subscriptions whose watched tables
/// intersect the `dirty_tables` of each committed frame, optimistic mutation, or local write,
/// skipping emissions when result sets are unchanged and automatically pruning dropped receivers.
pub struct ReactiveSqliteClient {
    store: SqliteClientStore,
    next_id: u64,
    subscriptions: BTreeMap<SubscriptionId, Subscription>,
    next_table_sub_id: TableSubscriptionId,
    table_listeners: BTreeMap<TableSubscriptionId, TableListener>,
}

impl ReactiveSqliteClient {
    pub fn new(store: SqliteClientStore) -> Self {
        Self {
            store,
            next_id: 1,
            subscriptions: BTreeMap::new(),
            next_table_sub_id: 1,
            table_listeners: BTreeMap::new(),
        }
    }

    pub fn store(&self) -> &SqliteClientStore {
        &self.store
    }

    /// Registers a reactive SQL query subscription backed by a direct callback and immediately
    /// invokes `callback` with the initial result set.
    ///
    /// Returning `false` from `callback` signals that the consumer has disconnected, causing the
    /// subscription to be pruned automatically.
    ///
    /// If `watched_tables` is `None`, referenced table names (both synced schema tables and
    /// co-located local/virtual tables) are automatically extracted from `sql`.
    pub fn subscribe_with_callback(
        &mut self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        watched_tables: Option<Vec<String>>,
        mut callback: impl FnMut(Vec<RowMap>) -> bool + Send + 'static,
    ) -> Result<SubscriptionId, SqliteError> {
        let sql = sql.into();
        let watched: BTreeSet<String> = match watched_tables {
            Some(tables) => tables.into_iter().collect(),
            None => {
                let extra_tables = list_local_table_names(self.store.connection())?;
                extract_referenced_tables_with_extra(&sql, self.store.schema(), &extra_tables)
            }
        };

        let mut prev_cells = Vec::new();
        let mut prev_row_count = 0usize;
        let mut prev_col_count = usize::MAX;
        let initial_rows = self
            .store
            .query_rows_if_changed(
                &sql,
                &params,
                &mut prev_cells,
                &mut prev_row_count,
                &mut prev_col_count,
            )?
            .unwrap_or_default();

        let id = SubscriptionId(self.next_id);
        self.next_id += 1;

        if callback(initial_rows) {
            self.subscriptions.insert(
                id,
                Subscription {
                    sql,
                    params,
                    watched_tables: watched,
                    prev_cells,
                    prev_row_count,
                    prev_col_count,
                    callback: Box::new(callback),
                },
            );
        }

        Ok(id)
    }

    /// Registers a reactive SQL query subscription and immediately emits the initial result set.
    ///
    /// If `watched_tables` is `None`, referenced table names (both synced schema tables and
    /// co-located local/virtual tables) are automatically extracted from `sql`.
    pub fn subscribe(
        &mut self,
        sql: impl Into<String>,
        params: Vec<SqlValue>,
        watched_tables: Option<Vec<String>>,
    ) -> Result<(SubscriptionId, Receiver<Vec<RowMap>>), SqliteError> {
        let (tx, rx) = mpsc::channel();
        let id = self.subscribe_with_callback(sql, params, watched_tables, move |rows| {
            tx.send(rows).is_ok()
        })?;
        Ok((id, rx))
    }

    /// Removes all registered query subscriptions and table-level change listeners.
    pub fn clear_subscriptions(&mut self) {
        self.subscriptions.clear();
        self.table_listeners.clear();
    }

    /// Unregisters a subscription by ID. Returns `true` if it existed.
    pub fn unsubscribe(&mut self, id: SubscriptionId) -> bool {
        self.subscriptions.remove(&id).is_some()
    }

    /// Returns the number of currently active subscriptions.
    pub fn subscription_count(&self) -> usize {
        self.subscriptions.len()
    }

    /// Registers a table-level change listener.
    ///
    /// - If `filter` is `None`, `callback` fires whenever any local table changes, receiving all
    ///   touched local table names.
    /// - If `filter` is `Some(set)`, `callback` fires only when `touched ∩ set` is non-empty,
    ///   receiving the non-empty intersection.
    pub fn subscribe_tables(
        &mut self,
        filter: Option<BTreeSet<String>>,
        callback: impl FnMut(&TableChangeEvent) + Send + 'static,
    ) -> TableSubscriptionId {
        let id = self.next_table_sub_id;
        self.next_table_sub_id += 1;
        self.table_listeners.insert(
            id,
            TableListener {
                filter,
                callback: Box::new(callback),
            },
        );
        id
    }

    /// Unregisters a table-level change listener by ID. Returns `true` if it existed.
    pub fn unsubscribe_tables(&mut self, id: TableSubscriptionId) -> bool {
        self.table_listeners.remove(&id).is_some()
    }

    /// Returns the number of currently registered table-level change listeners.
    pub fn table_subscription_count(&self) -> usize {
        self.table_listeners.len()
    }

    pub fn apply_frame(&mut self, frame: ServerFrame) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.apply_frame(frame)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    pub fn apply_grants(
        &mut self,
        slices_granted: Vec<SliceId>,
    ) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.apply_grants(slices_granted)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    pub fn apply_frames_batch(
        &mut self,
        frames: Vec<ServerFrame>,
    ) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.apply_frames_batch(frames)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    pub fn mutate_optimistic(
        &mut self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
    ) -> Result<ApplyOutcome, SqliteError> {
        self.mutate(request_id, slice, ops, None)
    }

    /// See [`SqliteClientStore::mutate`].
    pub fn mutate(
        &mut self,
        request_id: RequestId,
        slice: SliceId,
        ops: Vec<RowOp>,
        payload: Option<JsonValue>,
    ) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.mutate(request_id, slice, ops, payload)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    pub fn pending_mutations(&self) -> Vec<PendingMutation> {
        self.store.pending_mutations()
    }

    /// See [`SqliteClientStore::next_sendable`].
    pub fn next_sendable(
        &self,
        synced: &[SliceId],
    ) -> Result<Option<OutgoingMutation>, SqliteError> {
        self.store.next_sendable(synced)
    }

    /// See [`SqliteClientStore::ack_mutation`].
    pub fn ack_mutation(&mut self, request_id: &RequestId) -> Result<bool, SqliteError> {
        self.store.ack_mutation(request_id)
    }

    pub fn reject_mutation(&mut self, request_id: &RequestId) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.reject_mutation(request_id)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    /// Cleanly evicts `slice` from local SQLite state (removing it from active slices, cursors,
    /// resync flags, pending mutations, and exclusively owned rows while preserving shared rows)
    /// and notifies any affected reactive queries and table listeners.
    pub fn evict_slice(&mut self, slice: &SliceId) -> Result<ApplyOutcome, SqliteError> {
        let outcome = self.store.evict_slice(slice)?;
        if !outcome.dirty_tables.is_empty() {
            self.notify_dirty(&outcome.dirty_tables)?;
        }
        Ok(outcome)
    }

    pub fn set_slice_tables(&mut self, slice_tables: Option<BTreeMap<String, Vec<String>>>) {
        self.store.set_slice_tables(slice_tables);
    }

    pub fn apply_schema(&mut self, schema: SchemaDef) -> Result<SchemaDiffReport, SqliteError> {
        let report = self.store.apply_schema(schema)?;
        let mut dirty: BTreeSet<String> = report.rebuilt_tables.iter().cloned().collect();
        for (table, _) in &report.added_columns {
            dirty.insert(table.clone());
        }
        if !dirty.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&dirty)?;
        }
        Ok(report)
    }

    pub fn apply_schema_sliced(
        &mut self,
        schema: SchemaDef,
        slice_tables: Option<&BTreeMap<String, Vec<String>>>,
    ) -> Result<SchemaDiffReport, SqliteError> {
        let report = self.store.apply_schema_sliced(schema, slice_tables)?;
        let mut dirty: BTreeSet<String> = report.rebuilt_tables.iter().cloned().collect();
        for (table, _) in &report.added_columns {
            dirty.insert(table.clone());
        }
        if !dirty.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&dirty)?;
        }
        Ok(report)
    }

    /// Executes a local SQL statement against co-located non-synced tables with authorizer
    /// protection, notifying matching reactive queries and table listeners when tables change
    /// (deferred until [`Self::commit_tx_and_notify`] when inside an explicit transaction).
    pub fn execute_local(
        &mut self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, SqliteError> {
        let result = self.store.execute_local(sql, params)?;
        if !result.touched_tables.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&result.touched_tables)?;
        }
        Ok(result)
    }

    /// Executes a local SQL batch against co-located non-synced tables with authorizer
    /// protection, notifying matching reactive queries and table listeners when tables change
    /// (deferred until [`Self::commit_tx_and_notify`] when inside an explicit transaction).
    pub fn execute_local_batch(&mut self, sql: &str) -> Result<LocalWriteResult, SqliteError> {
        let result = self.store.execute_local_batch(sql)?;
        if !result.touched_tables.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&result.touched_tables)?;
        }
        Ok(result)
    }

    /// Executes a parameterized local SQL statement once per row in `param_rows` with authorizer
    /// protection, notifying matching reactive queries and table listeners when not in an explicit
    /// transaction.
    pub fn execute_local_many(
        &mut self,
        sql: &str,
        param_rows: &[Vec<JsonValue>],
    ) -> Result<LocalWriteResult, SqliteError> {
        let result = self.store.execute_local_many(sql, param_rows)?;
        if !result.touched_tables.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&result.touched_tables)?;
        }
        Ok(result)
    }

    /// Executes a SQL statement without synced-table write denial (explicit test/migration escape
    /// hatch), notifying matching reactive queries and table listeners when not in an explicit
    /// transaction.
    pub fn execute_unchecked(
        &mut self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<LocalWriteResult, SqliteError> {
        let result = self.store.execute_unchecked(sql, params)?;
        if !result.touched_tables.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&result.touched_tables)?;
        }
        Ok(result)
    }

    /// Executes a parameterized SQL statement once per row in `param_rows` without synced-table
    /// write denial (explicit test/migration escape hatch), notifying matching reactive queries
    /// and table listeners when not in an explicit transaction.
    pub fn execute_unchecked_many(
        &mut self,
        sql: &str,
        param_rows: &[Vec<JsonValue>],
    ) -> Result<LocalWriteResult, SqliteError> {
        let result = self.store.execute_unchecked_many(sql, param_rows)?;
        if !result.touched_tables.is_empty() && !self.store.in_transaction() {
            self.notify_dirty(&result.touched_tables)?;
        }
        Ok(result)
    }

    /// Begins an `IMMEDIATE` interactive write transaction.
    pub fn begin_immediate(&mut self) -> Result<(), SqliteError> {
        self.store.begin_immediate()
    }

    /// Begins a `DEFERRED` interactive read transaction.
    pub fn begin_deferred(&mut self) -> Result<(), SqliteError> {
        self.store.begin_deferred()
    }

    /// Commits the active interactive transaction and notifies reactive queries and table
    /// listeners for all `touched_tables`.
    pub fn commit_tx_and_notify(
        &mut self,
        touched_tables: &BTreeSet<String>,
    ) -> Result<(), SqliteError> {
        self.store.commit_tx()?;
        if !touched_tables.is_empty() {
            self.notify_dirty(touched_tables)?;
        }
        Ok(())
    }

    /// Rolls back the active interactive transaction without emitting notifications.
    pub fn rollback_tx(&mut self) -> Result<(), SqliteError> {
        self.store.rollback_tx()
    }

    /// Returns `true` if the underlying store is currently inside an explicit transaction.
    pub fn in_transaction(&self) -> bool {
        self.store.in_transaction()
    }

    /// Runs `f` inside an `IMMEDIATE` transaction with authorizer protection, notifying matching
    /// reactive queries and table listeners when local tables are modified.
    pub fn with_local_tx<F, T>(&mut self, f: F) -> Result<(T, BTreeSet<String>), SqliteError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T, SqliteError>,
    {
        let (val, touched) = self.store.with_local_tx(f)?;
        if !touched.is_empty() {
            self.notify_dirty(&touched)?;
        }
        Ok((val, touched))
    }

    pub fn build_subscriptions(
        &self,
        desired_slices: &[SliceId],
    ) -> Result<Vec<SliceSubscription>, SqliteError> {
        self.store.build_subscriptions(desired_slices)
    }

    pub fn cursor(&self, slice: &SliceId) -> Result<Option<Cursor>, SqliteError> {
        self.store.cursor(slice)
    }

    pub fn pending_count(&self) -> Result<usize, SqliteError> {
        self.store.pending_count()
    }

    pub fn active_slices(&self) -> Result<Vec<SliceId>, SqliteError> {
        self.store.active_slices()
    }

    pub fn query_rows(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<RowMap>, SqliteError> {
        self.store.query_rows(sql, params)
    }

    pub fn query_rows_json(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<Vec<RowMap>, SqliteError> {
        self.store.query_rows_json(sql, params)
    }

    pub fn query_raw(
        &self,
        sql: &str,
        params: &[JsonValue],
    ) -> Result<RawQueryResult, SqliteError> {
        self.store.query_raw(sql, params)
    }

    pub fn read_all_rows(&self) -> Result<BTreeMap<RowKey, RowMap>, SqliteError> {
        self.store.read_all_rows()
    }

    pub fn channel_cache_max_bytes(&self) -> u64 {
        self.store.channel_cache_max_bytes()
    }

    pub fn set_channel_cache_max_bytes(&mut self, max_bytes: u64) {
        self.store.set_channel_cache_max_bytes(max_bytes);
    }

    pub fn read_channel_cache(
        &self,
        channel: &str,
    ) -> Result<Option<ChannelCacheEntry>, SqliteError> {
        self.store.read_channel_cache(channel)
    }

    pub fn read_channel_cache_record(
        &self,
        channel: &str,
    ) -> Result<Option<ChannelCacheRecord>, SqliteError> {
        self.store.read_channel_cache_record(channel)
    }

    pub fn channel_cache_versions(
        &self,
        channels: &[String],
    ) -> Result<HashMap<String, ChannelCacheVersion>, SqliteError> {
        self.store.channel_cache_versions(channels)
    }

    pub fn prepare_channel_sync_digests(
        &self,
        slice: Option<&str>,
        digests: &[(String, String, i64)],
    ) -> Result<HashMap<String, ChannelCacheVersion>, SqliteError> {
        self.store.prepare_channel_sync_digests(slice, digests)
    }

    pub fn tag_channel_slice(&self, channel: &str, slice: &str) -> Result<(), SqliteError> {
        self.store.tag_channel_slice(channel, slice)
    }

    pub fn touch_channel_cache(&self, channel: &str) -> Result<(), SqliteError> {
        self.store.touch_channel_cache(channel)
    }

    pub fn write_channel_cache(
        &self,
        channel: &str,
        generation: &str,
        state: &[u8],
    ) -> Result<(), SqliteError> {
        self.store.write_channel_cache(channel, generation, state)
    }

    pub fn write_synced_channel_cache(
        &self,
        channel: &str,
        owner_slice: Option<&str>,
        generation: &str,
        seq: i64,
        state: &[u8],
    ) -> Result<bool, SqliteError> {
        self.store
            .write_synced_channel_cache(channel, owner_slice, generation, seq, state)
    }

    pub fn write_synced_channel_cache_checked(
        &self,
        channel: &str,
        owner_slice: Option<&str>,
        generation: &str,
        seq: i64,
        state: &[u8],
        expected_used_at: Option<Option<i64>>,
    ) -> Result<SyncedChannelCacheWrite, SqliteError> {
        self.store.write_synced_channel_cache_checked(
            channel,
            owner_slice,
            generation,
            seq,
            state,
            expected_used_at,
        )
    }

    pub fn remove_channels_for_slice(&self, slice: &str) -> Result<Vec<String>, SqliteError> {
        self.store.remove_channels_for_slice(slice)
    }

    pub fn remove_channel_cache(&self, channel: &str) -> Result<(), SqliteError> {
        self.store.remove_channel_cache(channel)
    }

    pub fn remove_channel_caches(&self, channels: &[String]) -> Result<(), SqliteError> {
        self.store.remove_channel_caches(channels)
    }

    pub fn clear_channel_cache(&self) -> Result<(), SqliteError> {
        self.store.clear_channel_cache()
    }

    fn notify_dirty(&mut self, dirty_tables: &BTreeSet<String>) -> Result<(), SqliteError> {
        let mut dead_ids = Vec::new();

        for (&id, sub) in &mut self.subscriptions {
            let should_eval = sub.watched_tables.is_empty()
                || !sub.watched_tables.is_disjoint(dirty_tables);
            if !should_eval {
                continue;
            }

            if let Some(new_rows) = self.store.query_rows_if_changed(
                &sub.sql,
                &sub.params,
                &mut sub.prev_cells,
                &mut sub.prev_row_count,
                &mut sub.prev_col_count,
            )? {
                if !(sub.callback)(new_rows) {
                    dead_ids.push(id);
                }
            }
        }

        for id in dead_ids {
            self.subscriptions.remove(&id);
        }

        self.notify_table_listeners(dirty_tables);

        Ok(())
    }

    fn notify_table_listeners(&mut self, dirty_tables: &BTreeSet<String>) {
        if dirty_tables.is_empty() || self.table_listeners.is_empty() {
            return;
        }
        let mut full_event: Option<TableChangeEvent> = None;
        for listener in self.table_listeners.values_mut() {
            match &listener.filter {
                None => {
                    let event = full_event.get_or_insert_with(|| TableChangeEvent {
                        tables: dirty_tables.clone(),
                    });
                    (listener.callback)(event);
                }
                Some(filter) => {
                    if !filter.is_disjoint(dirty_tables) {
                        let matched: BTreeSet<String> =
                            dirty_tables.intersection(filter).cloned().collect();
                        let event = TableChangeEvent { tables: matched };
                        (listener.callback)(&event);
                    }
                }
            }
        }
    }
}

fn list_local_table_names(conn: &rusqlite::Connection) -> Result<Vec<String>, SqliteError> {
    let mut stmt = conn.prepare_cached(
        "SELECT name FROM sqlite_master
         WHERE type IN ('table', 'view')
           AND name NOT LIKE 'sqlite_%'
           AND name NOT LIKE '_sync_%'
           AND name NOT LIKE '__warpsync_%'",
    )?;
    let iter = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let mut names = Vec::new();
    for item in iter {
        names.push(item?);
    }
    Ok(names)
}

/// Extracts schema table names referenced as SQL identifiers in `sql`, ignoring comments
/// and single-quoted string literals.
pub fn extract_referenced_tables(sql: &str, schema: &SchemaDef) -> BTreeSet<String> {
    extract_referenced_tables_with_extra(sql, schema, &[])
}

fn extract_referenced_tables_with_extra(
    sql: &str,
    schema: &SchemaDef,
    extra_tables: &[String],
) -> BTreeSet<String> {
    let mut matched = BTreeSet::new();
    if schema.tables.is_empty() && extra_tables.is_empty() {
        return matched;
    }

    let lookup_table = |ident: &str| -> Option<&str> {
        if let Some(t) = schema
            .tables
            .iter()
            .find(|t| t.name.eq_ignore_ascii_case(ident))
        {
            return Some(t.name.as_str());
        }
        extra_tables
            .iter()
            .find(|name| name.eq_ignore_ascii_case(ident))
            .map(String::as_str)
    };

    let bytes = sql.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];

        // Single-quoted string literal ('...'), skipping escaped '' pairs.
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }

        // Line comment: -- ... \n
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        // Block comment: /* ... */
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }

        // Quoted identifier: "...", `...`, or [...]
        if b == b'"' || b == b'`' || b == b'[' {
            let close = if b == b'[' { b']' } else { b };
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i] != close {
                i += 1;
            }
            if let Ok(ident) = std::str::from_utf8(&bytes[start..i]) {
                if let Some(canonical) = lookup_table(ident) {
                    if !matched.contains(canonical) {
                        matched.insert(canonical.to_string());
                    }
                }
            }
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }

        // Unquoted identifier: [a-zA-Z_][a-zA-Z0-9_]*
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            if let Ok(ident) = std::str::from_utf8(&bytes[start..i]) {
                if let Some(canonical) = lookup_table(ident) {
                    if !matched.contains(canonical) {
                        matched.insert(canonical.to_string());
                    }
                }
            }
            continue;
        }

        i += 1;
    }

    matched
}

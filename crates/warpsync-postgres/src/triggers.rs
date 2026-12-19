use crate::error::PgSyncError;
use crate::snapshot::{format_row_id_expr, SnapshotSchema, TableSnapshotSpec};
use std::collections::{BTreeMap, BTreeSet};
use warpsync_protocol::SliceId;

/// Postgres `LISTEN`/`NOTIFY` channel signaled by capture triggers whenever new outbox rows commit.
pub const WAKEUP_CHANNEL: &str = "warpsync_wakeup";

const META_KEY_SCHEMA_HASH: &str = "schema_hash";
const META_KEY_MANAGED_TABLES: &str = "managed_tables";
const TRIGGER_GENERATOR_VERSION: &str = "warpsync-triggers-v4";
const PG_MAX_IDENT_LEN: usize = 63;

/// Options controlling generated Postgres capture triggers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TriggerOptions {
    /// When `true` (default), triggers call `pg_notify('warpsync_wakeup', '')` after inserting
    /// outbox rows for sub-millisecond `LISTEN/NOTIFY` wakeups. Set to `false` on very high
    /// concurrent write clusters to avoid Postgres's global `NotifyQueueLock` and rely on
    /// `/internal/wakeup` or tailer polling instead.
    pub notify_on_write: bool,
}

impl Default for TriggerOptions {
    fn default() -> Self {
        Self {
            notify_on_write: true,
        }
    }
}

/// Summary returned by [`apply_capture_triggers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerReport {
    /// `true` when triggers/functions were installed or updated; `false` when already up to date.
    pub applied: bool,
    /// Deterministic SHA-256 hex digest of the generated trigger DDL for this schema.
    pub hash: String,
    /// Sorted list of physical Postgres tables now configured with capture triggers.
    pub tables_configured: Vec<String>,
    /// Trigger names dropped (e.g. from tables removed from the schema since the previous apply).
    pub triggers_dropped: Vec<String>,
}

#[derive(Debug, Clone)]
enum SliceTarget {
    Prefix(String),
    Exact(SliceId),
}

#[derive(Debug, Clone)]
struct TableTriggerRule {
    target: SliceTarget,
    spec: TableSnapshotSpec,
}

struct TableTriggerPlan {
    table: String,
    ins_trigger: String,
    upd_trigger: String,
    del_trigger: String,
    ddl_sql: String,
}

struct TriggerPlan {
    tables: Vec<TableTriggerPlan>,
    hash: String,
}

fn trigger_names_for_table(table: &str) -> (String, String, String, String, String, String) {
    (
        format!("warpsync_cap_ins_{table}"),
        format!("warpsync_cap_upd_{table}"),
        format!("warpsync_cap_del_{table}"),
        format!("warpsync_cap_ins_fn_{table}"),
        format!("warpsync_cap_upd_fn_{table}"),
        format!("warpsync_cap_del_fn_{table}"),
    )
}

fn sql_escape_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn format_row_jsonb_expr(
    alias: &str,
    columns: &[String],
    column_expressions: &BTreeMap<String, String>,
) -> String {
    // Postgres variadic functions allow at most 100 arguments (50 key/value pairs).
    columns
        .chunks(50)
        .map(|chunk| {
            let pairs = chunk
                .iter()
                .map(|col| match column_expressions.get(col) {
                    Some(expr) => format!("'{col}', ({expr})"),
                    None => format!("'{col}', {alias}.\"{col}\""),
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("jsonb_build_object({pairs})")
        })
        .collect::<Vec<_>>()
        .join(" || ")
}

fn build_rule_slice_and_where(rule: &TableTriggerRule) -> Result<(String, String), PgSyncError> {
    let slice_cols = rule.spec.effective_slice_columns();
    let mut conditions = Vec::new();

    let slice_expr = match &rule.target {
        SliceTarget::Prefix(prefix) => {
            if slice_cols.is_empty() {
                let static_val = rule
                    .spec
                    .static_slice_value
                    .as_deref()
                    .unwrap_or("global");
                let full_slice = format!("{prefix}:{static_val}");
                format!("'{}'::text", sql_escape_literal(&full_slice))
            } else {
                for col in &slice_cols {
                    conditions.push(format!("r.\"{col}\" IS NOT NULL"));
                }
                let col_exprs = slice_cols
                    .iter()
                    .map(|col| format!("(r.\"{col}\")::text"))
                    .collect::<Vec<_>>()
                    .join(" || ':' || ");
                format!("('{}:' || {col_exprs})", sql_escape_literal(prefix))
            }
        }
        SliceTarget::Exact(slice_id) => {
            if slice_cols.len() == 1 {
                conditions.push(format!(
                    "(r.\"{}\")::text = '{}'",
                    slice_cols[0],
                    sql_escape_literal(&slice_id.0)
                ));
            } else if slice_cols.len() > 1 {
                let parts: Vec<&str> = slice_id.0.split(':').collect();
                if parts.len() != slice_cols.len() {
                    return Err(PgSyncError::InvalidSlice(format!(
                        "exact slice {:?} for table {:?} expects {} composite slice parts separated by ':', got {}",
                        slice_id.0,
                        rule.spec.table,
                        slice_cols.len(),
                        parts.len()
                    )));
                }
                for (col, part) in slice_cols.iter().zip(parts.iter()) {
                    conditions.push(format!(
                        "(r.\"{col}\")::text = '{}'",
                        sql_escape_literal(part)
                    ));
                }
            }
            format!("'{}'::text", sql_escape_literal(&slice_id.0))
        }
    };

    if let Some(ref filter) = rule.spec.filter_sql {
        conditions.push(format!("({filter})"));
    }

    let where_clause = if conditions.is_empty() {
        String::new()
    } else {
        format!("\n        WHERE {}", conditions.join(" AND "))
    };

    Ok((slice_expr, where_clause))
}

fn generate_insert_fn(
    fn_name: &str,
    rules: &[TableTriggerRule],
    options: TriggerOptions,
) -> Result<String, PgSyncError> {
    let mut blocks = Vec::with_capacity(rules.len());
    for rule in rules {
        let (slice_expr, where_clause) = build_rule_slice_and_where(rule)?;
        let id_cols = rule.spec.effective_id_columns();
        let id_expr = format_row_id_expr("r", &id_cols);
        let row_json_expr =
            format_row_jsonb_expr("r", &rule.spec.columns, &rule.spec.column_expressions);
        let table_lit = sql_escape_literal(rule.spec.effective_target_table());
        blocks.push(format!(
            r#"    WITH matched AS (
        SELECT
            {slice_expr} AS slice,
            {id_expr} AS id,
            {row_json_expr} AS row_json
        FROM new_rows AS r{where_clause}
    ),
    ins AS (
        INSERT INTO sync_outbox (xid, slice, write_seq, ops, request_id)
        SELECT
            v_xid,
            slice,
            nextval('sync_outbox_write_seq'),
            jsonb_agg(
                jsonb_build_object(
                    'op', 'upsert',
                    'table', '{table_lit}',
                    'id', id,
                    'row', row_json
                )
                ORDER BY id
            ),
            v_req_id
        FROM matched
        GROUP BY slice
        ON CONFLICT (xid, slice) DO UPDATE
        SET ops = sync_outbox.ops || EXCLUDED.ops,
            write_seq = nextval('sync_outbox_write_seq'),
            request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id)
        RETURNING slice
    ),
    settled AS (
        INSERT INTO sync_settled_requests (slice, request_id, xid)
        SELECT slice, v_req_id, v_xid
        FROM ins
        WHERE v_req_id IS NOT NULL
        ON CONFLICT (slice, request_id) DO NOTHING
    )
    SELECT count(*) INTO v_rows FROM ins;
    IF v_rows > 0 THEN
        v_any_inserted := TRUE;
    END IF;"#
        ));
    }

    let notify_block = if options.notify_on_write {
        format!("\n    IF v_any_inserted THEN\n        PERFORM pg_notify('{WAKEUP_CHANNEL}', '');\n    END IF;")
    } else {
        String::new()
    };
    let body = blocks.join("\n\n");
    Ok(format!(
        r#"CREATE OR REPLACE FUNCTION "{fn_name}"()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $warpsync_fn$
DECLARE
    v_req_id TEXT;
    v_xid BIGINT;
    v_rows BIGINT;
    v_any_inserted BOOLEAN := FALSE;
BEGIN
    IF current_setting('warpsync.suppress_outbox', true) = '1'
       OR current_setting('warpsync.manual_outbox', true) = '1' THEN
        RETURN NULL;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM new_rows) THEN
        RETURN NULL;
    END IF;

    v_req_id := NULLIF(current_setting('warpsync.request_id', true), '');
    v_xid := pg_current_xact_id()::text::bigint;

{body}{notify_block}
    RETURN NULL;
END;
$warpsync_fn$;"#
    ))
}

fn generate_delete_fn(
    fn_name: &str,
    rules: &[TableTriggerRule],
    options: TriggerOptions,
) -> Result<String, PgSyncError> {
    let mut blocks = Vec::with_capacity(rules.len());
    for rule in rules {
        let (slice_expr, where_clause) = build_rule_slice_and_where(rule)?;
        let id_cols = rule.spec.effective_id_columns();
        let id_expr = format_row_id_expr("r", &id_cols);
        let table_lit = sql_escape_literal(rule.spec.effective_target_table());
        blocks.push(format!(
            r#"    WITH matched AS (
        SELECT
            {slice_expr} AS slice,
            {id_expr} AS id
        FROM old_rows AS r{where_clause}
    ),
    ins AS (
        INSERT INTO sync_outbox (xid, slice, write_seq, ops, request_id)
        SELECT
            v_xid,
            slice,
            nextval('sync_outbox_write_seq'),
            jsonb_agg(
                jsonb_build_object(
                    'op', 'delete',
                    'table', '{table_lit}',
                    'id', id
                )
                ORDER BY id
            ),
            v_req_id
        FROM matched
        GROUP BY slice
        ON CONFLICT (xid, slice) DO UPDATE
        SET ops = sync_outbox.ops || EXCLUDED.ops,
            write_seq = nextval('sync_outbox_write_seq'),
            request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id)
        RETURNING slice
    ),
    settled AS (
        INSERT INTO sync_settled_requests (slice, request_id, xid)
        SELECT slice, v_req_id, v_xid
        FROM ins
        WHERE v_req_id IS NOT NULL
        ON CONFLICT (slice, request_id) DO NOTHING
    )
    SELECT count(*) INTO v_rows FROM ins;
    IF v_rows > 0 THEN
        v_any_inserted := TRUE;
    END IF;"#
        ));
    }

    let notify_block = if options.notify_on_write {
        format!("\n    IF v_any_inserted THEN\n        PERFORM pg_notify('{WAKEUP_CHANNEL}', '');\n    END IF;")
    } else {
        String::new()
    };
    let body = blocks.join("\n\n");
    Ok(format!(
        r#"CREATE OR REPLACE FUNCTION "{fn_name}"()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $warpsync_fn$
DECLARE
    v_req_id TEXT;
    v_xid BIGINT;
    v_rows BIGINT;
    v_any_inserted BOOLEAN := FALSE;
BEGIN
    IF current_setting('warpsync.suppress_outbox', true) = '1'
       OR current_setting('warpsync.manual_outbox', true) = '1' THEN
        RETURN NULL;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN
        RETURN NULL;
    END IF;

    v_req_id := NULLIF(current_setting('warpsync.request_id', true), '');
    v_xid := pg_current_xact_id()::text::bigint;

{body}{notify_block}
    RETURN NULL;
END;
$warpsync_fn$;"#
    ))
}

fn generate_update_fn(
    fn_name: &str,
    rules: &[TableTriggerRule],
    options: TriggerOptions,
) -> Result<String, PgSyncError> {
    let mut blocks = Vec::with_capacity(rules.len());
    for rule in rules {
        let (slice_expr, where_clause) = build_rule_slice_and_where(rule)?;
        let id_cols = rule.spec.effective_id_columns();
        let id_expr = format_row_id_expr("r", &id_cols);
        let row_json_expr =
            format_row_jsonb_expr("r", &rule.spec.columns, &rule.spec.column_expressions);
        let table_lit = sql_escape_literal(rule.spec.effective_target_table());
        blocks.push(format!(
            r#"    WITH old_matched AS (
        SELECT
            {slice_expr} AS slice,
            {id_expr} AS id
        FROM old_rows AS r{where_clause}
    ),
    new_matched AS (
        SELECT
            {slice_expr} AS slice,
            {id_expr} AS id,
            {row_json_expr} AS row_json
        FROM new_rows AS r{where_clause}
    ),
    deletes AS (
        SELECT
            o.slice,
            0 AS sort_ord,
            o.id,
            jsonb_build_object(
                'op', 'delete',
                'table', '{table_lit}',
                'id', o.id
            ) AS op_obj
        FROM old_matched o
        WHERE NOT EXISTS (
            SELECT 1
            FROM new_matched n
            WHERE n.slice = o.slice AND n.id = o.id
        )
    ),
    upserts AS (
        SELECT
            n.slice,
            1 AS sort_ord,
            n.id,
            jsonb_build_object(
                'op', 'upsert',
                'table', '{table_lit}',
                'id', n.id,
                'row', n.row_json
            ) AS op_obj
        FROM new_matched n
    ),
    combined AS (
        SELECT slice, sort_ord, id, op_obj FROM deletes
        UNION ALL
        SELECT slice, sort_ord, id, op_obj FROM upserts
    ),
    ins AS (
        INSERT INTO sync_outbox (xid, slice, write_seq, ops, request_id)
        SELECT
            v_xid,
            slice,
            nextval('sync_outbox_write_seq'),
            jsonb_agg(op_obj ORDER BY sort_ord, id),
            v_req_id
        FROM combined
        GROUP BY slice
        ON CONFLICT (xid, slice) DO UPDATE
        SET ops = sync_outbox.ops || EXCLUDED.ops,
            write_seq = nextval('sync_outbox_write_seq'),
            request_id = COALESCE(sync_outbox.request_id, EXCLUDED.request_id)
        RETURNING slice
    ),
    settled AS (
        INSERT INTO sync_settled_requests (slice, request_id, xid)
        SELECT slice, v_req_id, v_xid
        FROM ins
        WHERE v_req_id IS NOT NULL
        ON CONFLICT (slice, request_id) DO NOTHING
    )
    SELECT count(*) INTO v_rows FROM ins;
    IF v_rows > 0 THEN
        v_any_inserted := TRUE;
    END IF;"#
        ));
    }

    let notify_block = if options.notify_on_write {
        format!("\n    IF v_any_inserted THEN\n        PERFORM pg_notify('{WAKEUP_CHANNEL}', '');\n    END IF;")
    } else {
        String::new()
    };
    let body = blocks.join("\n\n");
    Ok(format!(
        r#"CREATE OR REPLACE FUNCTION "{fn_name}"()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $warpsync_fn$
DECLARE
    v_req_id TEXT;
    v_xid BIGINT;
    v_rows BIGINT;
    v_any_inserted BOOLEAN := FALSE;
BEGIN
    IF current_setting('warpsync.suppress_outbox', true) = '1'
       OR current_setting('warpsync.manual_outbox', true) = '1' THEN
        RETURN NULL;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM old_rows) AND NOT EXISTS (SELECT 1 FROM new_rows) THEN
        RETURN NULL;
    END IF;

    v_req_id := NULLIF(current_setting('warpsync.request_id', true), '');
    v_xid := pg_current_xact_id()::text::bigint;

{body}{notify_block}
    RETURN NULL;
END;
$warpsync_fn$;"#
    ))
}

fn build_trigger_plan(
    schema: &SnapshotSchema,
    options: TriggerOptions,
) -> Result<TriggerPlan, PgSyncError> {
    let mut by_table: BTreeMap<String, Vec<TableTriggerRule>> = BTreeMap::new();

    for (slice_id, specs) in schema.exact_entries() {
        for spec in specs {
            spec.validate()?;
            by_table
                .entry(spec.table.clone())
                .or_default()
                .push(TableTriggerRule {
                    target: SliceTarget::Exact(slice_id.clone()),
                    spec: spec.clone(),
                });
        }
    }

    for (prefix, specs) in schema.prefix_entries() {
        for spec in specs {
            spec.validate()?;
            by_table
                .entry(spec.table.clone())
                .or_default()
                .push(TableTriggerRule {
                    target: SliceTarget::Prefix(prefix.clone()),
                    spec: spec.clone(),
                });
        }
    }

    let mut tables = Vec::with_capacity(by_table.len());
    let mut hash_input = String::from(TRIGGER_GENERATOR_VERSION);
    hash_input.push('\n');

    for (table, rules) in by_table {
        let (ins_trigger, upd_trigger, del_trigger, ins_fn, upd_fn, del_fn) =
            trigger_names_for_table(&table);
        if ins_fn.len() > PG_MAX_IDENT_LEN {
            return Err(PgSyncError::InvalidSpec(format!(
                "table name {table:?} is too long for capture trigger function name (max {} chars)",
                PG_MAX_IDENT_LEN - "warpsync_cap_ins_fn_".len()
            )));
        }

        let ins_fn_sql = generate_insert_fn(&ins_fn, &rules, options)?;
        let upd_fn_sql = generate_update_fn(&upd_fn, &rules, options)?;
        let del_fn_sql = generate_delete_fn(&del_fn, &rules, options)?;

        let ddl_sql = format!(
            r#"{ins_fn_sql}
DROP TRIGGER IF EXISTS "{ins_trigger}" ON "{table}";
CREATE TRIGGER "{ins_trigger}"
    AFTER INSERT ON "{table}"
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION "{ins_fn}"();

{upd_fn_sql}
DROP TRIGGER IF EXISTS "{upd_trigger}" ON "{table}";
CREATE TRIGGER "{upd_trigger}"
    AFTER UPDATE ON "{table}"
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION "{upd_fn}"();

{del_fn_sql}
DROP TRIGGER IF EXISTS "{del_trigger}" ON "{table}";
CREATE TRIGGER "{del_trigger}"
    AFTER DELETE ON "{table}"
    REFERENCING OLD TABLE AS old_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION "{del_fn}"();"#
        );

        hash_input.push_str(&ddl_sql);
        hash_input.push('\n');

        tables.push(TableTriggerPlan {
            table,
            ins_trigger,
            upd_trigger,
            del_trigger,
            ddl_sql,
        });
    }

    let hash = sha256_hex(hash_input.as_bytes());
    Ok(TriggerPlan { tables, hash })
}

async fn read_meta_value(
    client: &tokio_postgres::Client,
    key: &str,
) -> Result<Option<String>, PgSyncError> {
    let row = client
        .query_opt("SELECT value FROM sync_trigger_meta WHERE key = $1", &[&key])
        .await?;
    Ok(row.map(|r| r.get::<_, String>(0)))
}

async fn query_installed_triggers(
    client: &tokio_postgres::Client,
) -> Result<BTreeMap<(String, String), String>, PgSyncError> {
    let rows = client
        .query(
            "SELECT c.relname, t.tgname, t.tgenabled::text \
             FROM pg_trigger t \
             JOIN pg_class c ON c.oid = t.tgrelid \
             WHERE NOT t.tgisinternal \
               AND pg_table_is_visible(c.oid) \
               AND t.tgname LIKE 'warpsync\\_cap\\_%' ESCAPE '\\'",
            &[],
        )
        .await?;
    let mut map = BTreeMap::new();
    for row in rows {
        let relname: String = row.get(0);
        let tgname: String = row.get(1);
        let enabled: String = row.get(2);
        map.insert((relname, tgname), enabled);
    }
    Ok(map)
}

fn check_expected_triggers_present(
    plan: &TriggerPlan,
    installed: &BTreeMap<(String, String), String>,
) -> Result<(), String> {
    for t in &plan.tables {
        for tg in [&t.ins_trigger, &t.upd_trigger, &t.del_trigger] {
            match installed.get(&(t.table.clone(), tg.clone())) {
                None => {
                    return Err(format!(
                        "missing capture trigger {tg:?} on table {:?}",
                        t.table
                    ));
                }
                Some(enabled) if enabled == "D" => {
                    return Err(format!(
                        "capture trigger {tg:?} on table {:?} is disabled",
                        t.table
                    ));
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}

async fn drop_table_triggers_and_fns(
    client: &tokio_postgres::Client,
    table: &str,
) -> Result<Vec<String>, PgSyncError> {
    crate::error::validate_identifier(table)?;
    let (ins_tg, upd_tg, del_tg, ins_fn, upd_fn, del_fn) = trigger_names_for_table(table);

    let table_exists: bool = client
        .query_one(
            "SELECT EXISTS ( \
                 SELECT 1 FROM pg_class c \
                 WHERE c.relname = $1 AND pg_table_is_visible(c.oid) \
             )",
            &[&table],
        )
        .await?
        .get(0);

    let mut dropped = Vec::new();
    if table_exists {
        let tg_names: &[&str] = &[ins_tg.as_str(), upd_tg.as_str(), del_tg.as_str()];
        let existing_rows = client
            .query(
                "SELECT t.tgname \
                 FROM pg_trigger t \
                 JOIN pg_class c ON c.oid = t.tgrelid \
                 WHERE NOT t.tgisinternal \
                   AND c.relname = $1 \
                   AND pg_table_is_visible(c.oid) \
                   AND t.tgname = ANY($2)",
                &[&table, &tg_names],
            )
            .await?;
        let existing: BTreeSet<String> = existing_rows
            .into_iter()
            .map(|r| r.get::<_, String>(0))
            .collect();

        for tg in [&ins_tg, &upd_tg, &del_tg] {
            client
                .batch_execute(&format!("DROP TRIGGER IF EXISTS \"{tg}\" ON \"{table}\";"))
                .await?;
            if existing.contains(tg) {
                dropped.push(tg.clone());
            }
        }
    }

    for func in [&ins_fn, &upd_fn, &del_fn] {
        client
            .batch_execute(&format!("DROP FUNCTION IF EXISTS \"{func}\"();"))
            .await?;
    }

    Ok(dropped)
}

/// Idempotently installs or updates statement-level Postgres outbox capture triggers for all
/// tables declared in `schema`.
///
/// Fast-paths without running DDL when `sync_trigger_meta` matches the schema hash and every
/// expected trigger is present and enabled in `pg_trigger`.
pub async fn apply_capture_triggers(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
) -> Result<TriggerReport, PgSyncError> {
    apply_capture_triggers_with_options(client, schema, TriggerOptions::default()).await
}

/// Idempotently installs or updates statement-level Postgres outbox capture triggers using
/// explicit [`TriggerOptions`] (e.g., disabling `pg_notify` on high write-concurrency clusters).
pub async fn apply_capture_triggers_with_options(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
    options: TriggerOptions,
) -> Result<TriggerReport, PgSyncError> {
    let plan = build_trigger_plan(schema, options)?;
    let tables_configured: Vec<String> = plan.tables.iter().map(|t| t.table.clone()).collect();

    // Ensure metadata table exists (idempotent alongside `migrate_client`).
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS sync_trigger_meta (\
                 key TEXT PRIMARY KEY, \
                 value TEXT NOT NULL\
             );",
        )
        .await?;

    let stored_hash = read_meta_value(client, META_KEY_SCHEMA_HASH).await?;
    let prev_tables: Vec<String> = match read_meta_value(client, META_KEY_MANAGED_TABLES).await? {
        Some(raw) => serde_json::from_str(&raw)?,
        None => Vec::new(),
    };

    if stored_hash.as_deref() == Some(plan.hash.as_str()) && prev_tables == tables_configured {
        let installed = query_installed_triggers(client).await?;
        if check_expected_triggers_present(&plan, &installed).is_ok() {
            return Ok(TriggerReport {
                applied: false,
                hash: plan.hash,
                tables_configured,
                triggers_dropped: Vec::new(),
            });
        }
    }

    let current_set: BTreeSet<&str> = tables_configured.iter().map(String::as_str).collect();
    let removed_tables: Vec<String> = prev_tables
        .into_iter()
        .filter(|t| !current_set.contains(t.as_str()))
        .collect();

    client.batch_execute("BEGIN").await?;
    let apply_res: Result<Vec<String>, PgSyncError> = async {
        let mut triggers_dropped = Vec::new();
        for old_table in &removed_tables {
            let dropped = drop_table_triggers_and_fns(client, old_table).await?;
            triggers_dropped.extend(dropped);
        }

        for t in &plan.tables {
            client.batch_execute(&t.ddl_sql).await?;
        }

        let managed_json = serde_json::to_string(&tables_configured)?;
        client
            .execute(
                "INSERT INTO sync_trigger_meta (key, value) VALUES ($1, $2) \
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                &[&META_KEY_SCHEMA_HASH, &plan.hash],
            )
            .await?;
        client
            .execute(
                "INSERT INTO sync_trigger_meta (key, value) VALUES ($1, $2) \
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                &[&META_KEY_MANAGED_TABLES, &managed_json],
            )
            .await?;

        Ok(triggers_dropped)
    }
    .await;

    match apply_res {
        Ok(triggers_dropped) => {
            client.batch_execute("COMMIT").await?;
            Ok(TriggerReport {
                applied: true,
                hash: plan.hash,
                tables_configured,
                triggers_dropped,
            })
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK").await;
            Err(err)
        }
    }
}

/// Idempotently installs or updates capture triggers while holding
/// [`crate::schema::ADVISORY_LOCK_MIGRATE`] so concurrent HA boots never deadlock on trigger DDL.
pub async fn apply_capture_triggers_with_options_locked(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
    options: TriggerOptions,
) -> Result<TriggerReport, PgSyncError> {
    client
        .execute(
            "SELECT pg_advisory_lock($1)",
            &[&crate::schema::ADVISORY_LOCK_MIGRATE],
        )
        .await?;
    let res = apply_capture_triggers_with_options(client, schema, options).await;
    let _ = client
        .execute(
            "SELECT pg_advisory_unlock($1)",
            &[&crate::schema::ADVISORY_LOCK_MIGRATE],
        )
        .await;
    res
}

/// Verifies that `sync_trigger_meta` matches `schema` and that every expected capture trigger
/// exists and is enabled (`tgenabled != 'D'`) in `pg_trigger`.
pub async fn verify_capture_triggers(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
) -> Result<(), PgSyncError> {
    verify_capture_triggers_with_options(client, schema, TriggerOptions::default()).await
}

/// Verifies capture triggers against explicit [`TriggerOptions`].
pub async fn verify_capture_triggers_with_options(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
    options: TriggerOptions,
) -> Result<(), PgSyncError> {
    let plan = build_trigger_plan(schema, options)?;
    let stored_hash = read_meta_value(client, META_KEY_SCHEMA_HASH).await?;
    match stored_hash {
        None => {
            return Err(PgSyncError::TriggerVerification(
                "sync_trigger_meta has no schema_hash; capture triggers have not been applied"
                    .into(),
            ));
        }
        Some(ref actual) if actual != &plan.hash => {
            return Err(PgSyncError::TriggerVerification(format!(
                "capture trigger schema_hash mismatch: database has {actual}, expected {}",
                plan.hash
            )));
        }
        Some(_) => {}
    }

    let installed = query_installed_triggers(client).await?;
    if let Err(msg) = check_expected_triggers_present(&plan, &installed) {
        return Err(PgSyncError::TriggerVerification(msg));
    }
    Ok(())
}

/// Drops all capture triggers and trigger functions for tables declared in `schema`, updating
/// `sync_trigger_meta`, and returns the names of the triggers that were dropped.
pub async fn drop_capture_triggers(
    client: &tokio_postgres::Client,
    schema: &SnapshotSchema,
) -> Result<Vec<String>, PgSyncError> {
    let plan = build_trigger_plan(schema, TriggerOptions::default())?;
    let target_tables: BTreeSet<String> = plan.tables.iter().map(|t| t.table.clone()).collect();

    client.batch_execute("BEGIN").await?;
    let drop_res: Result<Vec<String>, PgSyncError> = async {
        let mut triggers_dropped = Vec::new();
        for table in &target_tables {
            let dropped = drop_table_triggers_and_fns(client, table).await?;
            triggers_dropped.extend(dropped);
        }

        // Invalidate stored schema_hash and prune dropped tables from managed_tables if table exists.
        let meta_exists: bool = client
            .query_one(
                "SELECT EXISTS ( \
                     SELECT 1 FROM pg_class c \
                     WHERE c.relname = 'sync_trigger_meta' AND pg_table_is_visible(c.oid) \
                 )",
                &[],
            )
            .await?
            .get(0);

        if meta_exists {
            client
                .execute(
                    "DELETE FROM sync_trigger_meta WHERE key = $1",
                    &[&META_KEY_SCHEMA_HASH],
                )
                .await?;
            if let Some(raw) = read_meta_value(client, META_KEY_MANAGED_TABLES).await? {
                let mut managed: Vec<String> = serde_json::from_str(&raw)?;
                managed.retain(|t| !target_tables.contains(t));
                let updated = serde_json::to_string(&managed)?;
                client
                    .execute(
                        "INSERT INTO sync_trigger_meta (key, value) VALUES ($1, $2) \
                         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                        &[&META_KEY_MANAGED_TABLES, &updated],
                    )
                    .await?;
            }
        }

        Ok(triggers_dropped)
    }
    .await;

    match drop_res {
        Ok(dropped) => {
            client.batch_execute("COMMIT").await?;
            Ok(dropped)
        }
        Err(err) => {
            let _ = client.batch_execute("ROLLBACK").await;
            Err(err)
        }
    }
}

/// Pure-Rust FIPS 180-4 SHA-256 hex digest (zero external dependencies, zero `unsafe`).
fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9 + 63) & !63);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use std::fmt::Write;
        let _ = write!(&mut out, "{word:08x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn trigger_plan_groups_multi_slice_tables_and_hashes_deterministically() {
        let mut schema = SnapshotSchema::new();
        let active_tasks = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["id".into(), "space_id".into(), "title".into()],
            "space_id",
        )
        .unwrap()
        .with_filter_sql("deleted_at IS NULL")
        .unwrap();
        let trash_tasks = TableSnapshotSpec::new(
            "tasks",
            "id",
            vec!["id".into(), "workspace_id".into(), "title".into()],
            "workspace_id",
        )
        .unwrap()
        .with_filter_sql("deleted_at IS NOT NULL")
        .unwrap();

        schema.register_prefix("space", vec![active_tasks]).unwrap();
        schema.register_prefix("trash", vec![trash_tasks]).unwrap();

        let plan1 = build_trigger_plan(&schema, TriggerOptions::default()).unwrap();
        let plan2 = build_trigger_plan(&schema, TriggerOptions::default()).unwrap();
        assert_eq!(plan1.hash, plan2.hash);
        assert_eq!(plan1.tables.len(), 1);
        assert_eq!(plan1.tables[0].table, "tasks");
        assert!(plan1.tables[0].ddl_sql.contains("warpsync_cap_ins_tasks"));
        assert!(plan1.tables[0].ddl_sql.contains("warpsync_cap_upd_tasks"));
        assert!(plan1.tables[0].ddl_sql.contains("warpsync_cap_del_tasks"));
        assert!(plan1.tables[0].ddl_sql.contains("deleted_at IS NULL"));
        assert!(plan1.tables[0].ddl_sql.contains("deleted_at IS NOT NULL"));
        assert!(plan1.tables[0]
            .ddl_sql
            .contains("pg_notify('warpsync_wakeup', '')"));

        let no_notify = build_trigger_plan(
            &schema,
            TriggerOptions {
                notify_on_write: false,
            },
        )
        .unwrap();
        assert_ne!(plan1.hash, no_notify.hash);
        assert!(!no_notify.tables[0].ddl_sql.contains("pg_notify"));
    }

    #[test]
    fn trigger_plan_supports_target_table_and_column_expressions_on_shared_physical_table() {
        let mut schema = SnapshotSchema::new();
        let meta = TableSnapshotSpec::new(
            "items",
            "id",
            vec!["id".into(), "workspace_id".into(), "title".into()],
            "workspace_id",
        )
        .unwrap();
        let contents = TableSnapshotSpec::new(
            "items",
            "id",
            vec!["id".into(), "workspace_id".into(), "body".into()],
            "workspace_id",
        )
        .unwrap()
        .with_target_table("item_contents")
        .unwrap()
        .with_column_expression("body", r#"substring("body", 1, 500)"#)
        .unwrap();

        schema
            .register_prefix("workspace", vec![meta, contents])
            .unwrap();

        let plan = build_trigger_plan(&schema, TriggerOptions::default()).unwrap();
        assert_eq!(plan.tables.len(), 1);
        assert_eq!(plan.tables[0].table, "items");
        let ddl = &plan.tables[0].ddl_sql;
        assert!(ddl.contains("'table', 'items'"));
        assert!(ddl.contains("'table', 'item_contents'"));
        assert!(ddl.contains(r#"'body', (substring("body", 1, 500))"#));
    }
}

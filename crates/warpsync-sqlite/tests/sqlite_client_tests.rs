use rusqlite::Connection;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use warpsync_core::ClientEngine;
use warpsync_protocol::{
    CommittedTx, RequestId, RowKey, RowMap, RowOp, ServerFrame, SliceId,
};
use warpsync_sqlite::{
    apply_schema, apply_schema_sliced, extract_referenced_tables, validate_schema, ColumnDef,
    ColumnType, IndexDef, ReactiveSqliteClient, SchemaDef, SqlValue, SqliteClientStore,
    SqliteError, TableChangeEvent, TableDef,
};

fn row(pairs: &[(&str, Value)]) -> RowMap {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

fn ready(slices: &[&str]) -> ServerFrame {
    ServerFrame::Ready {
        slices_granted: slices.iter().map(|s| SliceId::new(*s)).collect(),
        expires_at_ms: 9_999_999,
    }
}

fn snapshot_frames(
    slice: &str,
    cursor: u64,
    table: &str,
    rows: Vec<(&str, RowMap)>,
    settled: Vec<&str>,
) -> Vec<ServerFrame> {
    vec![
        ServerFrame::SnapshotBegin {
            slice: SliceId::new(slice),
            cursor,
            resumed: false,
        },
        ServerFrame::SnapshotChunk {
            slice: SliceId::new(slice),
            table: table.to_string(),
            rows: rows
                .into_iter()
                .map(|(id, r)| (id.to_string(), r))
                .collect(),
        },
        ServerFrame::SnapshotEnd {
            slice: SliceId::new(slice),
            cursor,
            settled_request_ids: settled.into_iter().map(RequestId::new).collect(),
        },
    ]
}

fn basic_schema() -> SchemaDef {
    SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("counter", ColumnType::Integer, false),
                ColumnDef::new("done", ColumnType::Boolean, true),
                ColumnDef::new("notes", ColumnType::Text, true),
            ],
            vec![IndexDef::new("idx_tasks_counter", vec!["counter".into()], false)],
        ),
        TableDef::new(
            "comments",
            vec![
                ColumnDef::new("task_id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![IndexDef::new("idx_comments_task_id", vec!["task_id".into()], false)],
        ),
    ])
}

// ============================================================================
// 1. Declarative Schema Validation & Auto-Diff
// ============================================================================

#[test]
fn schema_validation_rejects_invalid_definitions() {
    // Reserved table prefix `_sync_`
    let s1 = SchemaDef::new(vec![TableDef::new("_sync_evil", vec![], vec![])]);
    assert!(matches!(validate_schema(&s1), Err(SqliteError::InvalidSchema(_))));

    // Reserved table prefix `sqlite_`
    let s2 = SchemaDef::new(vec![TableDef::new("sqlite_custom", vec![], vec![])]);
    assert!(matches!(validate_schema(&s2), Err(SqliteError::InvalidSchema(_))));

    // Invalid identifier characters
    let s3 = SchemaDef::new(vec![TableDef::new("bad-name", vec![], vec![])]);
    assert!(matches!(validate_schema(&s3), Err(SqliteError::InvalidSchema(_))));

    // Duplicate table names (case-insensitive)
    let s4 = SchemaDef::new(vec![
        TableDef::new("tasks", vec![], vec![]),
        TableDef::new("Tasks", vec![], vec![]),
    ]);
    assert!(matches!(validate_schema(&s4), Err(SqliteError::InvalidSchema(_))));

    // Duplicate column names
    let s5 = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, true),
        ],
        vec![],
    )]);
    assert!(matches!(validate_schema(&s5), Err(SqliteError::InvalidSchema(_))));

    // Invalid `id` column type / nullable `id`
    let s6 = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![ColumnDef::new("id", ColumnType::Integer, false)],
        vec![],
    )]);
    assert!(matches!(validate_schema(&s6), Err(SqliteError::InvalidSchema(_))));

    let s7 = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![ColumnDef::new("id", ColumnType::Text, true)],
        vec![],
    )]);
    assert!(matches!(validate_schema(&s7), Err(SqliteError::InvalidSchema(_))));

    // Valid explicit non-null Text `id` is accepted cleanly
    let s_ok = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
        ],
        vec![IndexDef::new("idx_tasks_id_title", vec!["id".into(), "title".into()], false)],
    )]);
    assert!(validate_schema(&s_ok).is_ok());

    // Index referencing unknown column
    let s8 = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![ColumnDef::new("title", ColumnType::Text, false)],
        vec![IndexDef::new("idx_bad", vec!["missing".into()], false)],
    )]);
    assert!(matches!(validate_schema(&s8), Err(SqliteError::InvalidSchema(_))));

    // Duplicate index name across tables
    let s9 = SchemaDef::new(vec![
        TableDef::new(
            "t1",
            vec![ColumnDef::new("a", ColumnType::Text, true)],
            vec![IndexDef::new("idx_dup", vec!["a".into()], false)],
        ),
        TableDef::new(
            "t2",
            vec![ColumnDef::new("b", ColumnType::Text, true)],
            vec![IndexDef::new("idx_dup", vec!["b".into()], false)],
        ),
    ]);
    assert!(matches!(validate_schema(&s9), Err(SqliteError::InvalidSchema(_))));
}

#[test]
fn schema_auto_diff_lifecycle_and_idempotence() {
    let conn = Connection::open_in_memory().unwrap();
    let v1 = basic_schema();

    // 1. Initial apply creates both tables & indexes, no resync.
    let r1 = apply_schema(&conn, &v1).unwrap();
    assert_eq!(r1.created_tables, vec!["tasks", "comments"]);
    assert_eq!(r1.created_indexes, vec!["idx_tasks_counter", "idx_comments_task_id"]);
    assert!(r1.rebuilt_tables.is_empty());
    assert!(r1.dropped_tables.is_empty());
    assert!(!r1.resync_triggered);

    // 2. Re-applying exact same schema is completely idempotent.
    let r2 = apply_schema(&conn, &v1).unwrap();
    assert!(r2.is_empty(), "expected idempotent empty diff, got {r2:?}");

    // Seed a synced row, cursor, and active slice to verify additive vs breaking behavior.
    let mut store = SqliteClientStore::open_in_memory(v1.clone()).unwrap();
    store.apply_frame(ready(&["slice:a"])).unwrap();
    for f in snapshot_frames(
        "slice:a",
        10,
        "tasks",
        vec![("t1", row(&[("title", json!("hello")), ("counter", json!(1))]))],
        vec![],
    ) {
        store.apply_frame(f).unwrap();
    }
    assert_eq!(store.cursor(&SliceId::new("slice:a")).unwrap(), Some(10));

    // 3. Additive migration: add column + add index + drop old index.
    let v2 = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("counter", ColumnType::Integer, false),
                ColumnDef::new("done", ColumnType::Boolean, true),
                ColumnDef::new("notes", ColumnType::Text, true),
                ColumnDef::new("priority", ColumnType::Integer, false).with_default("0"),
            ],
            vec![IndexDef::new("idx_tasks_priority", vec!["priority".into()], false)],
        ),
        TableDef::new(
            "comments",
            vec![
                ColumnDef::new("task_id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![IndexDef::new("idx_comments_task_id", vec!["task_id".into()], false)],
        ),
    ]);

    let r3 = store.apply_schema(v2.clone()).unwrap();
    assert!(r3.created_tables.is_empty());
    assert!(r3.rebuilt_tables.is_empty());
    assert_eq!(r3.added_columns, vec![("tasks".into(), "priority".into())]);
    assert_eq!(r3.dropped_indexes, vec!["idx_tasks_counter"]);
    assert_eq!(r3.created_indexes, vec!["idx_tasks_priority"]);
    // Additive column on a synced slice preserves existing rows offline while clearing the
    // slice cursor so the next snapshot backfills server values for the new column.
    assert!(r3.resync_triggered);
    assert_eq!(store.cursor(&SliceId::new("slice:a")).unwrap(), None);
    let subs = store.build_subscriptions(&[SliceId::new("slice:a")]).unwrap();
    assert_eq!(subs[0].cursor, None);
    let rows = store
        .query_rows("SELECT id, title, priority FROM tasks", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["priority"], json!(0));

    // Re-snapshot populates the newly added column cleanly and advances the cursor.
    for f in snapshot_frames(
        "slice:a",
        11,
        "tasks",
        vec![(
            "t1",
            row(&[("title", json!("hello")), ("counter", json!(1)), ("priority", json!(5))]),
        )],
        vec![],
    ) {
        store.apply_frame(f).unwrap();
    }
    assert_eq!(store.cursor(&SliceId::new("slice:a")).unwrap(), Some(11));
    let rows = store
        .query_rows("SELECT id, title, priority FROM tasks", &[])
        .unwrap();
    assert_eq!(rows[0]["priority"], json!(5));

    // Index-only migration does NOT trigger resync or clear cursors.
    let v2_idx = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("counter", ColumnType::Integer, false),
                ColumnDef::new("done", ColumnType::Boolean, true),
                ColumnDef::new("notes", ColumnType::Text, true),
                ColumnDef::new("priority", ColumnType::Integer, false).with_default("0"),
            ],
            vec![IndexDef::new("idx_tasks_done", vec!["done".into()], false)],
        ),
        TableDef::new(
            "comments",
            vec![
                ColumnDef::new("task_id", ColumnType::Text, false),
                ColumnDef::new("body", ColumnType::Text, false),
            ],
            vec![IndexDef::new("idx_comments_task_id", vec!["task_id".into()], false)],
        ),
    ]);
    let r_idx = store.apply_schema(v2_idx.clone()).unwrap();
    assert!(r_idx.added_columns.is_empty());
    assert!(r_idx.rebuilt_tables.is_empty());
    assert_eq!(r_idx.dropped_indexes, vec!["idx_tasks_priority"]);
    assert_eq!(r_idx.created_indexes, vec!["idx_tasks_done"]);
    assert!(!r_idx.resync_triggered);
    assert_eq!(store.cursor(&SliceId::new("slice:a")).unwrap(), Some(11));

    // Idempotent check on v2_idx
    assert!(store.apply_schema(v2_idx).unwrap().is_empty());

    // 4. Breaking column type change (`counter`: Integer -> Text) AND drop `comments` table.
    let v3 = SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("counter", ColumnType::Text, false),
            ColumnDef::new("done", ColumnType::Boolean, true),
            ColumnDef::new("notes", ColumnType::Text, true),
            ColumnDef::new("priority", ColumnType::Integer, false).with_default("0"),
        ],
        vec![IndexDef::new("idx_tasks_priority", vec!["priority".into()], false)],
    )]);

    let r4 = store.apply_schema(v3.clone()).unwrap();
    assert_eq!(r4.rebuilt_tables, vec!["tasks"]);
    assert_eq!(r4.dropped_tables, vec!["comments"]);
    assert!(r4.resync_triggered);
    // Cursor is cleared and subscription requests a fresh cold snapshot (`cursor: None`).
    assert_eq!(store.cursor(&SliceId::new("slice:a")).unwrap(), None);
    let subs = store.build_subscriptions(&[SliceId::new("slice:a")]).unwrap();
    assert_eq!(subs[0].cursor, None);
    // Rebuilt table is clean and ready for resync.
    assert!(store.read_all_rows().unwrap().is_empty());
    // Dropped table no longer exists in sqlite_master.
    let comments_exists: i64 = store
        .connection()
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='comments'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(comments_exists, 0);

    // Re-applying v3 is idempotent.
    assert!(store.apply_schema(v3).unwrap().is_empty());
}

// ============================================================================
// 2. Typed SQLite Queries, Round-Tripping, Indexes, & Forward Compatibility
// ============================================================================

#[test]
fn typed_queries_all_column_types_joins_indexes_and_unknown_columns() {
    let schema = SchemaDef::new(vec![
        TableDef::new(
            "items",
            vec![
                ColumnDef::new("name", ColumnType::Text, false),
                ColumnDef::new("count", ColumnType::Integer, false),
                ColumnDef::new("score", ColumnType::Real, true),
                ColumnDef::new("active", ColumnType::Boolean, false),
                ColumnDef::new("meta", ColumnType::Json, true),
                ColumnDef::new("raw", ColumnType::Blob, true),
                ColumnDef::new("optional_note", ColumnType::Text, true),
            ],
            vec![IndexDef::new("idx_items_active_count", vec!["active".into(), "count".into()], false)],
        ),
        TableDef::new(
            "tags",
            vec![
                ColumnDef::new("item_id", ColumnType::Text, false),
                ColumnDef::new("label", ColumnType::Text, false),
            ],
            vec![IndexDef::new("idx_tags_item_id", vec!["item_id".into()], false)],
        ),
    ]);

    let mut store = SqliteClientStore::open_in_memory(schema).unwrap();
    store.apply_frame(ready(&["ws:1"])).unwrap();

    // Include unknown columns (`future_col`) and unknown table (`future_table`) for expand/contract tolerance.
    store
        .apply_frame(ServerFrame::SnapshotBegin {
            slice: SliceId::new("ws:1"),
            cursor: 1,
            resumed: false,
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: SliceId::new("ws:1"),
            table: "items".into(),
            rows: vec![
                (
                    "i1".into(),
                    row(&[
                        ("name", json!("alpha")),
                        ("count", json!(10)),
                        ("score", json!(3.5)),
                        ("active", json!(true)),
                        ("meta", json!({"nested": [1, "two", true]})),
                        ("raw", json!("aGVsbG8=")), // base64("hello")
                        ("optional_note", Value::Null),
                        ("future_col", json!("ignored cleanly")),
                    ]),
                ),
                (
                    "i2".into(),
                    row(&[
                        ("name", json!("beta")),
                        ("count", json!(5)),
                        ("score", Value::Null),
                        ("active", json!(false)),
                        ("meta", json!([10, 20])),
                        ("raw", json!([0, 1, 2, 255])), // byte array form for Blob
                        ("optional_note", json!("has note")),
                    ]),
                ),
            ],
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: SliceId::new("ws:1"),
            table: "tags".into(),
            rows: vec![
                ("t1".into(), row(&[("item_id", json!("i1")), ("label", json!("urgent"))])),
                ("t2".into(), row(&[("item_id", json!("i1")), ("label", json!("backend"))])),
            ],
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: SliceId::new("ws:1"),
            table: "future_table".into(),
            rows: vec![("x1".into(), row(&[("foo", json!("bar"))]))],
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotEnd {
            slice: SliceId::new("ws:1"),
            cursor: 1,
            settled_request_ids: vec![],
        })
        .unwrap();

    // Verify typed SELECT with WHERE + ORDER BY + Boolean param.
    let active_rows = store
        .query_rows(
            "SELECT id, name, count, score, active, meta, raw, optional_note
             FROM items WHERE active = ?1 ORDER BY count DESC",
            &[SqlValue::Boolean(true)],
        )
        .unwrap();
    assert_eq!(active_rows.len(), 1);
    assert_eq!(active_rows[0]["id"], json!("i1"));
    assert_eq!(active_rows[0]["name"], json!("alpha"));
    assert_eq!(active_rows[0]["count"], json!(10));
    assert_eq!(active_rows[0]["score"], json!(3.5));
    assert_eq!(active_rows[0]["active"], json!(1));
    assert_eq!(
        serde_json::from_str::<Value>(active_rows[0]["meta"].as_str().unwrap()).unwrap(),
        json!({"nested": [1, "two", true]})
    );
    assert_eq!(active_rows[0]["raw"], json!("aGVsbG8="));
    assert_eq!(active_rows[0]["optional_note"], Value::Null);

    // Verify byte-array blob round-tripped to standard base64 ("AAEC/w==").
    let inactive_rows = store
        .query_rows(
            "SELECT id, active, score, meta, raw, optional_note FROM items WHERE active = ?1",
            &[SqlValue::Boolean(false)],
        )
        .unwrap();
    assert_eq!(inactive_rows.len(), 1);
    assert_eq!(inactive_rows[0]["active"], json!(0));
    assert_eq!(inactive_rows[0]["score"], Value::Null);
    assert_eq!(inactive_rows[0]["meta"], json!("[10,20]"));
    assert_eq!(inactive_rows[0]["raw"], json!("AAEC/w=="));
    assert_eq!(inactive_rows[0]["optional_note"], json!("has note"));

    // Verify JOIN query.
    let joined = store
        .query_rows(
            "SELECT i.name, t.label FROM items i
             INNER JOIN tags t ON t.item_id = i.id
             ORDER BY t.label ASC",
            &[],
        )
        .unwrap();
    assert_eq!(joined.len(), 2);
    assert_eq!(joined[0]["name"], json!("alpha"));
    assert_eq!(joined[0]["label"], json!("backend"));
    assert_eq!(joined[1]["label"], json!("urgent"));

    // Verify SQLite uses our secondary index (`idx_items_active_count`).
    let plan = store
        .query_rows(
            "EXPLAIN QUERY PLAN SELECT id FROM items WHERE active = 1 AND count > 3",
            &[],
        )
        .unwrap();
    let plan_text = format!("{plan:?}");
    assert!(
        plan_text.contains("idx_items_active_count"),
        "expected query plan to use idx_items_active_count, got {plan_text}"
    );

    // Verify Patch on an existing row with NOT NULL columns does not fail constraint checks.
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Patch {
                table: "items".into(),
                id: "i1".into(),
                fields: row(&[("count", json!(99)), ("unknown_field", json!(123))]),
            }],
        }))
        .unwrap();
    let patched = store
        .query_rows("SELECT name, count, active FROM items WHERE id = ?1", &[SqlValue::Text("i1".into())])
        .unwrap();
    assert_eq!(patched[0]["name"], json!("alpha"));
    assert_eq!(patched[0]["count"], json!(99));
    assert_eq!(patched[0]["active"], json!(1));
}

// ============================================================================
// 3. Multi-Slice Ownership & Revocation
// ============================================================================

#[test]
fn multi_slice_ownership_survives_single_slice_revocation_and_delete() {
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    store.apply_frame(ready(&["slice:a", "slice:b"])).unwrap();

    let shared_row = row(&[
        ("title", json!("shared")),
        ("counter", json!(42)),
        ("done", json!(false)),
        ("notes", Value::Null),
    ]);
    let only_a_row = row(&[
        ("title", json!("only-a")),
        ("counter", json!(1)),
        ("done", json!(false)),
        ("notes", Value::Null),
    ]);

    for f in snapshot_frames(
        "slice:a",
        1,
        "tasks",
        vec![("shared-1", shared_row.clone()), ("only-a", only_a_row)],
        vec![],
    ) {
        store.apply_frame(f).unwrap();
    }
    for f in snapshot_frames(
        "slice:b",
        1,
        "tasks",
        vec![("shared-1", shared_row.clone())],
        vec![],
    ) {
        store.apply_frame(f).unwrap();
    }

    assert_eq!(store.read_all_rows().unwrap().len(), 2);

    // Revoking `slice:a` removes `only-a`, but `shared-1` MUST survive because `slice:b` owns it!
    store
        .apply_frame(ServerFrame::SliceRevoked {
            slice: SliceId::new("slice:a"),
        })
        .unwrap();
    let after_a = store.read_all_rows().unwrap();
    assert_eq!(after_a.len(), 1);
    assert_eq!(
        after_a.get(&RowKey::new("tasks", "shared-1")),
        Some(&shared_row)
    );

    // Re-grant `slice:a` with `shared-1` again, then delete `shared-1` from `slice:a` via Tx.
    store.apply_frame(ready(&["slice:a", "slice:b"])).unwrap();
    for f in snapshot_frames("slice:a", 2, "tasks", vec![("shared-1", shared_row.clone())], vec![]) {
        store.apply_frame(f).unwrap();
    }
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 3,
            tx_id: 3,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "tasks".into(),
                id: "shared-1".into(),
            }],
        }))
        .unwrap();
    // Still owned by `slice:b`!
    assert_eq!(store.read_all_rows().unwrap().len(), 1);

    // Now revoke `slice:b`: `shared-1` has zero owners left and disappears!
    store
        .apply_frame(ServerFrame::SliceRevoked {
            slice: SliceId::new("slice:b"),
        })
        .unwrap();
    assert!(store.read_all_rows().unwrap().is_empty());
}

// ============================================================================
// 4. Optimistic Overlay & Crash Recovery Across Reopen
// ============================================================================

#[test]
fn optimistic_overlay_crash_recovery_confirm_and_reject() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    let schema = basic_schema();

    {
        let mut store = SqliteClientStore::open(&db_path, schema.clone()).unwrap();
        store.apply_frame(ready(&["ws:1"])).unwrap();
        for f in snapshot_frames(
            "ws:1",
            5,
            "tasks",
            vec![
                (
                    "t1",
                    row(&[
                        ("title", json!("base-1")),
                        ("counter", json!(1)),
                        ("done", json!(false)),
                        ("notes", Value::Null),
                    ]),
                ),
                (
                    "t2",
                    row(&[
                        ("title", json!("base-2")),
                        ("counter", json!(2)),
                        ("done", json!(false)),
                        ("notes", Value::Null),
                    ]),
                ),
            ],
            vec![],
        ) {
            store.apply_frame(f).unwrap();
        }

        // Optimistic mutation 1: patch t1 & insert t3 (will be confirmed by server).
        store
            .mutate_optimistic(
                RequestId::new("req-confirm"),
                SliceId::new("ws:1"),
                vec![
                    RowOp::Patch {
                        table: "tasks".into(),
                        id: "t1".into(),
                        fields: row(&[("title", json!("opt-1")), ("done", json!(true))]),
                    },
                    RowOp::Upsert {
                        table: "tasks".into(),
                        id: "t3".into(),
                        row: row(&[
                            ("title", json!("opt-3")),
                            ("counter", json!(3)),
                            ("done", json!(false)),
                            ("notes", Value::Null),
                        ]),
                    },
                ],
            )
            .unwrap();

        // Optimistic mutation 2: patch t1 again AND delete t2 (will be rejected!).
        store
            .mutate_optimistic(
                RequestId::new("req-reject"),
                SliceId::new("ws:1"),
                vec![
                    RowOp::Patch {
                        table: "tasks".into(),
                        id: "t1".into(),
                        fields: row(&[("counter", json!(999))]),
                    },
                    RowOp::Delete {
                        table: "tasks".into(),
                        id: "t2".into(),
                    },
                ],
            )
            .unwrap();

        assert_eq!(store.pending_count().unwrap(), 2);
        let q = store
            .query_rows("SELECT id, title, counter FROM tasks ORDER BY id ASC", &[])
            .unwrap();
        assert_eq!(q.len(), 2); // t1, t3 (t2 optimistically deleted)
        assert_eq!(q[0]["id"], json!("t1"));
        assert_eq!(q[0]["title"], json!("opt-1"));
        assert_eq!(q[0]["counter"], json!(999));
        assert_eq!(q[1]["id"], json!("t3"));
        // Drop store here to simulate app restart / crash!
    }

    // Reopen DB from disk and verify everything survived intact!
    let mut store = SqliteClientStore::open(&db_path, schema).unwrap();
    assert_eq!(store.pending_count().unwrap(), 2);
    assert_eq!(store.cursor(&SliceId::new("ws:1")).unwrap(), Some(5));
    assert_eq!(store.active_slices().unwrap(), vec![SliceId::new("ws:1")]);

    let after_reopen = store
        .query_rows("SELECT id, title, counter, done FROM tasks ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(after_reopen.len(), 2);
    assert_eq!(after_reopen[0]["title"], json!("opt-1"));
    assert_eq!(after_reopen[0]["counter"], json!(999));
    assert_eq!(after_reopen[0]["done"], json!(1));
    assert_eq!(after_reopen[1]["id"], json!("t3"));

    // 1. Server confirms `req-confirm` with authoritative server values (counter=10, title="auth-1").
    //    `req-reject` is still pending, so its patch (`counter=999`) and delete (`t2`) rebase on top!
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 6,
            tx_id: 6,
            request_id: Some(RequestId::new("req-confirm")),
            ops: vec![
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t1".into(),
                    row: row(&[
                        ("title", json!("auth-1")),
                        ("counter", json!(10)),
                        ("done", json!(true)),
                        ("notes", json!("from server")),
                    ]),
                },
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t3".into(),
                    row: row(&[
                        ("title", json!("auth-3")),
                        ("counter", json!(30)),
                        ("done", json!(false)),
                        ("notes", Value::Null),
                    ]),
                },
            ],
        }))
        .unwrap();

    assert_eq!(store.pending_count().unwrap(), 1);
    let mid = store
        .query_rows("SELECT id, title, counter, notes FROM tasks ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(mid.len(), 2);
    assert_eq!(mid[0]["title"], json!("auth-1"));
    assert_eq!(mid[0]["counter"], json!(999)); // rebased pending patch from req-reject
    assert_eq!(mid[0]["notes"], json!("from server"));
    assert_eq!(mid[1]["title"], json!("auth-3"));

    // 2. Server permanently rejects `req-reject` -> exact rollback!
    store.reject_mutation(&RequestId::new("req-reject")).unwrap();
    assert_eq!(store.pending_count().unwrap(), 0);

    // `_sync_base_backup` MUST be completely empty in steady state.
    let backup_count: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM _sync_base_backup", [], |r| r.get(0))
        .unwrap();
    assert_eq!(backup_count, 0);

    let final_rows = store
        .query_rows("SELECT id, title, counter FROM tasks ORDER BY id ASC", &[])
        .unwrap();
    assert_eq!(final_rows.len(), 3);
    assert_eq!(final_rows[0]["id"], json!("t1"));
    assert_eq!(final_rows[0]["title"], json!("auth-1"));
    assert_eq!(final_rows[0]["counter"], json!(10));
    assert_eq!(final_rows[1]["id"], json!("t2"));
    assert_eq!(final_rows[1]["title"], json!("base-2")); // restored from optimistic delete!
    assert_eq!(final_rows[2]["id"], json!("t3"));
    assert_eq!(final_rows[2]["title"], json!("auth-3"));
}

// ============================================================================
// 5. Reactive Local Query Subscriptions
// ============================================================================

#[test]
fn reactive_subscriptions_emissions_dedup_and_auto_cleanup() {
    let schema = basic_schema();

    // Verify table reference extractor ignores string literals and comments.
    let extracted = extract_referenced_tables(
        "SELECT id, title FROM \"tasks\" -- comments\n WHERE title != 'comments' /* comments */",
        &schema,
    );
    assert_eq!(extracted, BTreeSet::from(["tasks".to_string()]));

    let store = SqliteClientStore::open_in_memory(schema).unwrap();
    let mut client = ReactiveSqliteClient::new(store);
    client.apply_frame(ready(&["ws:1"])).unwrap();
    for f in snapshot_frames("ws:1", 1, "tasks", vec![], vec![]) {
        client.apply_frame(f).unwrap();
    }

    // Subscribe to high-priority tasks (counter >= 10).
    let (sub_id, rx) = client
        .subscribe(
            "SELECT id, title, counter FROM tasks WHERE counter >= ?1 ORDER BY id ASC",
            vec![SqlValue::Integer(10)],
            None,
        )
        .unwrap();
    assert_eq!(client.subscription_count(), 1);

    // 1. Initial emission (empty).
    assert_eq!(rx.try_recv().unwrap(), vec![]);

    // 2. Unrelated table (`comments`) changes -> ZERO emission!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "comments".into(),
                id: "c1".into(),
                row: row(&[("task_id", json!("t1")), ("body", json!("hello"))]),
            }],
        }))
        .unwrap();
    assert!(rx.try_recv().is_err(), "unrelated table should not emit");

    // 3. Non-matching row (`counter = 5 < 10`) in watched table -> ZERO emission (deduped)!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 3,
            tx_id: 3,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "low".into(),
                row: row(&[("title", json!("low")), ("counter", json!(5))]),
            }],
        }))
        .unwrap();
    assert!(rx.try_recv().is_err(), "unchanged query result should not emit");

    // 4. Matching Tx -> emits updated rows!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 4,
            tx_id: 4,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: row(&[("title", json!("important")), ("counter", json!(15))]),
            }],
        }))
        .unwrap();
    let v1 = rx.try_recv().unwrap();
    assert_eq!(v1.len(), 1);
    assert_eq!(v1[0]["id"], json!("t1"));
    assert_eq!(v1[0]["title"], json!("important"));

    // 5. Instant update on `mutate_optimistic`!
    client
        .mutate_optimistic(
            RequestId::new("opt-1"),
            SliceId::new("ws:1"),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t2".into(),
                row: row(&[("title", json!("optimistic-high")), ("counter", json!(20))]),
            }],
        )
        .unwrap();
    let v2 = rx.try_recv().unwrap();
    assert_eq!(v2.len(), 2);
    assert_eq!(v2[1]["id"], json!("t2"));

    // 6. Rollback update on `reject_mutation`!
    client.reject_mutation(&RequestId::new("opt-1")).unwrap();
    let v3 = rx.try_recv().unwrap();
    assert_eq!(v3.len(), 1);
    assert_eq!(v3[0]["id"], json!("t1"));

    // 7. Automatic cleanup when receiver is dropped!
    let (_sub2, rx2) = client
        .subscribe("SELECT id FROM tasks ORDER BY id ASC", vec![], None)
        .unwrap();
    assert_eq!(client.subscription_count(), 2);
    drop(rx2);

    // Next change to `tasks` prunes the dropped subscription automatically.
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("ws:1"),
            cursor: 5,
            tx_id: 5,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t3".into(),
                row: row(&[("title", json!("prune-trigger")), ("counter", json!(30))]),
            }],
        }))
        .unwrap();
    assert_eq!(client.subscription_count(), 1);
    assert_eq!(rx.try_recv().unwrap().len(), 2);

    // Manual unsubscribe works cleanly.
    assert!(client.unsubscribe(sub_id));
    assert!(!client.unsubscribe(sub_id));
    assert_eq!(client.subscription_count(), 0);
}

#[test]
fn optimistic_mutation_before_ready_and_unrelated_tx_while_pending() {
    let store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    let (_sub, rx) = client
        .subscribe("SELECT id, title FROM tasks ORDER BY id ASC", vec![], None)
        .unwrap();
    assert_eq!(rx.try_recv().unwrap(), vec![]);

    // Queue optimistic mutations BEFORE Ready arrives: persisted in `_sync_pending`, not visible yet.
    client
        .mutate_optimistic(
            RequestId::new("pre-ready-granted"),
            SliceId::new("slice:a"),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-a".into(),
                row: row(&[("title", json!("from-a")), ("counter", json!(1))]),
            }],
        )
        .unwrap();
    client
        .mutate_optimistic(
            RequestId::new("pre-ready-denied"),
            SliceId::new("slice:denied"),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t-denied".into(),
                row: row(&[("title", json!("denied")), ("counter", json!(2))]),
            }],
        )
        .unwrap();
    assert_eq!(client.pending_count().unwrap(), 2);
    assert!(client.read_all_rows().unwrap().is_empty());
    assert!(rx.try_recv().is_err());

    // Ready grants only `slice:a`: `slice:denied`'s pending mutation is dropped, `slice:a`'s appears!
    client.apply_frame(ready(&["slice:a"])).unwrap();
    assert_eq!(client.pending_count().unwrap(), 1);
    let emitted = rx.try_recv().unwrap();
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0]["id"], json!("t-a"));

    // Snapshot for `slice:a` completes; optimistic `t-a` stays overlaid.
    for f in snapshot_frames("slice:a", 1, "tasks", vec![], vec![]) {
        client.apply_frame(f).unwrap();
    }

    // Now an unrelated Tx on `comments` arrives while `tasks` has a pending optimistic mutation:
    // `tasks` subscription MUST NOT receive a spurious emission!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "comments".into(),
                id: "c1".into(),
                row: row(&[("task_id", json!("t-a")), ("body", json!("hi"))]),
            }],
        }))
        .unwrap();
    assert!(rx.try_recv().is_err());
}

#[test]
fn base64_codec_roundtrip_and_invalid_rejection() {
    use warpsync_sqlite::codec::{base64_decode, base64_encode};

    for len in 0..=16usize {
        let data: Vec<u8> = (0..len).map(|i| (i * 37 + 11) as u8).collect();
        let enc = base64_encode(&data);
        let dec = base64_decode(&enc).expect("valid base64 must decode");
        assert_eq!(dec, data);
    }

    assert_eq!(base64_decode("not-valid!"), None);
    assert_eq!(base64_decode("abc"), None);
    assert_eq!(base64_decode("====AAAA"), None);
}

// ============================================================================
// 6. Randomized Equivalence Test against `warpsync_core::ClientEngine`
// ============================================================================

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e3779b97f4a7c15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    fn bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }
}

fn fuzz_schema() -> SchemaDef {
    SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, true),
                ColumnDef::new("counter", ColumnType::Integer, true),
                ColumnDef::new("done", ColumnType::Boolean, true),
                ColumnDef::new("meta", ColumnType::Json, true),
            ],
            vec![IndexDef::new("idx_fuzz_tasks_counter", vec!["counter".into()], false)],
        ),
        TableDef::new(
            "notes",
            vec![
                ColumnDef::new("body", ColumnType::Text, true),
                ColumnDef::new("rating", ColumnType::Integer, true),
            ],
            vec![],
        ),
    ])
}

fn gen_full_row(rng: &mut Rng, table: &str, step: usize) -> RowMap {
    match table {
        "tasks" => {
            let title = if rng.usize(5) == 0 {
                Value::Null
            } else {
                json!(format!("t-{step}-{}", rng.usize(50)))
            };
            let counter = if rng.usize(6) == 0 {
                Value::Null
            } else {
                json!(rng.usize(1000) as i64)
            };
            let done = if rng.usize(6) == 0 {
                Value::Null
            } else {
                json!(rng.bool())
            };
            let meta = if rng.usize(4) == 0 {
                Value::Null
            } else {
                json!({"s": step, "tags": [rng.usize(10), rng.bool()]})
            };
            row(&[
                ("title", title),
                ("counter", counter),
                ("done", done),
                ("meta", meta),
            ])
        }
        _ => {
            let body = if rng.usize(5) == 0 {
                Value::Null
            } else {
                json!(format!("n-{step}-{}", rng.usize(50)))
            };
            let rating = if rng.usize(5) == 0 {
                Value::Null
            } else {
                json!(rng.usize(5) as i64)
            };
            row(&[("body", body), ("rating", rating)])
        }
    }
}

fn gen_patch_fields(rng: &mut Rng, table: &str, step: usize, exists_in_view: bool) -> RowMap {
    if !exists_in_view {
        // When creating a brand-new row via Patch, provide all schema columns so SQLite's
        // typed NULL columns match ClientEngine's untyped RowMap keys identically.
        return gen_full_row(rng, table, step);
    }
    match table {
        "tasks" => {
            let mut m = RowMap::new();
            match rng.usize(3) {
                0 => {
                    m.insert("counter".into(), json!(step as i64));
                }
                1 => {
                    m.insert("done".into(), json!(rng.bool()));
                    m.insert("title".into(), json!(format!("patched-{step}")));
                }
                _ => {
                    m.insert("meta".into(), json!({"patched": step}));
                }
            }
            m
        }
        _ => {
            let mut m = RowMap::new();
            if rng.bool() {
                m.insert("body".into(), json!(format!("pb-{step}")));
            } else {
                m.insert("rating".into(), json!(rng.usize(5) as i64));
            }
            m
        }
    }
}

/// Projects `ClientEngine`'s untyped `RowMap` onto the typed `SchemaDef` by filling omitted
/// declared columns with `Value::Null` (matching typed SQLite row semantics when a `Patch`
/// rebases onto a deleted or non-existent row).
fn normalize_to_schema(
    view: BTreeMap<RowKey, RowMap>,
    schema: &SchemaDef,
) -> BTreeMap<RowKey, RowMap> {
    view.into_iter()
        .filter_map(|(key, row_map)| {
            let table = schema.table(&key.table)?;
            let mut normalized = RowMap::new();
            for col in &table.columns {
                if col.name.eq_ignore_ascii_case("id") {
                    normalized.insert("id".into(), Value::String(key.id.clone()));
                } else {
                    let val = row_map.get(&col.name).cloned().unwrap_or(Value::Null);
                    normalized.insert(col.name.clone(), val);
                }
            }
            Some((key, normalized))
        })
        .collect()
}

#[test]
fn randomized_equivalence_with_client_engine_25_seeds() {
    let slices: Vec<SliceId> = (0..3).map(|i| SliceId::new(format!("slice:{i}"))).collect();
    let tables = ["tasks", "notes"];
    let schema = fuzz_schema();

    for seed in 1..=25u64 {
        let mut rng = Rng::new(seed);
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join(format!("fuzz_{seed}.sqlite"));

        let mut core = ClientEngine::new();
        let mut sqlite = SqliteClientStore::open(&db_path, schema.clone()).unwrap();

        let mut next_cursor: BTreeMap<SliceId, u64> = slices.iter().map(|s| (s.clone(), 1)).collect();
        let mut next_req_id: u64 = 1;
        let mut pending_rids: Vec<(RequestId, SliceId)> = Vec::new();
        let mut staging_slices: BTreeSet<SliceId> = BTreeSet::new();

        for step in 0..150usize {
            let action = rng.usize(100);
            match action {
                // 0..11: Ready frame granting a random subset of slices.
                0..12 => {
                    let mut granted = Vec::new();
                    for s in &slices {
                        if rng.bool() {
                            granted.push(s.clone());
                        }
                    }
                    let granted_set: BTreeSet<SliceId> = granted.iter().cloned().collect();
                    staging_slices.retain(|s| granted_set.contains(s));
                    pending_rids.retain(|(_, s)| granted_set.contains(s));

                    let frame = ServerFrame::Ready {
                        slices_granted: granted,
                        expires_at_ms: 9_999_999,
                    };
                    core.apply_frame(frame.clone());
                    sqlite.apply_frame(frame).unwrap();
                }

                // 12..31: Full multi-chunk snapshot (Begin -> 1..3 Chunks -> End) or mismatched cursor.
                12..32 => {
                    let slice = slices[rng.usize(slices.len())].clone();
                    let c = *next_cursor.get(&slice).unwrap();
                    next_cursor.insert(slice.clone(), c + 1);

                    let begin = ServerFrame::SnapshotBegin {
                        slice: slice.clone(),
                        cursor: c,
                        resumed: false,
                    };
                    core.apply_frame(begin.clone());
                    sqlite.apply_frame(begin).unwrap();
                    if core.active_slices().contains(&slice) {
                        staging_slices.insert(slice.clone());
                    }

                    let chunk_count = 1 + rng.usize(3);
                    for _ in 0..chunk_count {
                        let table = tables[rng.usize(tables.len())];
                        let mut rows = Vec::new();
                        let row_count = rng.usize(4);
                        for _ in 0..row_count {
                            let id = format!("{}-r{}", slice.0, rng.usize(5));
                            rows.push((id, gen_full_row(&mut rng, table, step)));
                        }
                        let chunk = ServerFrame::SnapshotChunk {
                            slice: slice.clone(),
                            table: table.to_string(),
                            rows,
                        };
                        core.apply_frame(chunk.clone());
                        sqlite.apply_frame(chunk).unwrap();
                    }

                    // Occasionally leave snapshot incomplete (simulate interrupted snapshot) or mismatched cursor.
                    if rng.usize(10) != 0 {
                        let end_cursor = if rng.usize(12) == 0 { c + 99 } else { c };
                        let mut settled = Vec::new();
                        if end_cursor == c && rng.bool() {
                            if let Some(pos) = pending_rids.iter().position(|(_, s)| s == &slice) {
                                let (rid, _) = pending_rids.remove(pos);
                                settled.push(rid);
                            }
                        }
                        let end = ServerFrame::SnapshotEnd {
                            slice: slice.clone(),
                            cursor: end_cursor,
                            settled_request_ids: settled,
                        };
                        core.apply_frame(end.clone());
                        sqlite.apply_frame(end).unwrap();
                        staging_slices.remove(&slice);
                    }
                }

                // 32..61: Server Tx (normal, stale/duplicate cursor, or settling a pending request_id).
                32..62 => {
                    let slice = slices[rng.usize(slices.len())].clone();
                    let cur = *next_cursor.get(&slice).unwrap();
                    let tx_cursor = if rng.usize(6) == 0 {
                        // Stale or duplicate cursor (must be ignored idempotently!).
                        cur.saturating_sub(1)
                    } else {
                        next_cursor.insert(slice.clone(), cur + 1);
                        cur
                    };

                    let existing_view = core.view();
                    let op_count = 1 + rng.usize(3);
                    let mut ops = Vec::with_capacity(op_count);
                    for _ in 0..op_count {
                        let table = tables[rng.usize(tables.len())];
                        let id = format!("{}-r{}", slice.0, rng.usize(5));
                        let key = RowKey::new(table, id.clone());
                        let op = match rng.usize(3) {
                            0 => RowOp::Upsert {
                                table: table.into(),
                                id,
                                row: gen_full_row(&mut rng, table, step),
                            },
                            1 => RowOp::Patch {
                                table: table.into(),
                                id,
                                fields: gen_patch_fields(
                                    &mut rng,
                                    table,
                                    step,
                                    existing_view.contains_key(&key),
                                ),
                            },
                            _ => RowOp::Delete {
                                table: table.into(),
                                id,
                            },
                        };
                        ops.push(op);
                    }

                    let settle_rid = if rng.usize(3) == 0 {
                        pending_rids
                            .iter()
                            .position(|(_, s)| s == &slice)
                            .map(|idx| pending_rids[idx].0.clone())
                    } else {
                        None
                    };

                    let frame = ServerFrame::Tx(CommittedTx {
                        slice: slice.clone(),
                        cursor: tx_cursor,
                        tx_id: step as u64 + 1,
                        request_id: settle_rid.clone(),
                        ops,
                    });

                    core.apply_frame(frame.clone());
                    sqlite.apply_frame(frame.clone()).unwrap();

                    // Randomly send a duplicate copy of the exact same Tx frame!
                    if rng.usize(5) == 0 {
                        core.apply_frame(frame.clone());
                        sqlite.apply_frame(frame).unwrap();
                    }

                    // Keep our local tracker roughly aligned when settled.
                    if let Some(ref rid) = settle_rid {
                        if core.pending_count() < pending_rids.len() {
                            pending_rids.retain(|(r, _)| r != rid);
                        }
                    }
                }

                // 62..76: Optimistic mutation (including on inactive slices!).
                62..77 => {
                    let slice = slices[rng.usize(slices.len())].clone();
                    let rid = RequestId::new(format!("s{seed}-req-{next_req_id}"));
                    next_req_id += 1;

                    let existing_view = core.view();
                    let table = tables[rng.usize(tables.len())];
                    let id = format!("{}-r{}", slice.0, rng.usize(5));
                    let key = RowKey::new(table, id.clone());
                    let op = match rng.usize(3) {
                        0 => RowOp::Upsert {
                            table: table.into(),
                            id,
                            row: gen_full_row(&mut rng, table, step),
                        },
                        1 => RowOp::Patch {
                            table: table.into(),
                            id,
                            fields: gen_patch_fields(
                                &mut rng,
                                table,
                                step,
                                existing_view.contains_key(&key),
                            ),
                        },
                        _ => RowOp::Delete {
                            table: table.into(),
                            id,
                        },
                    };

                    core.mutate_optimistic(rid.clone(), slice.clone(), vec![op.clone()]);
                    sqlite
                        .mutate_optimistic(rid.clone(), slice.clone(), vec![op])
                        .unwrap();
                    pending_rids.push((rid, slice));
                }

                // 77..85: Reject a random pending optimistic mutation (or unknown request_id).
                77..86 => {
                    let rid = if !pending_rids.is_empty() && rng.usize(5) != 0 {
                        let idx = rng.usize(pending_rids.len());
                        pending_rids.remove(idx).0
                    } else {
                        RequestId::new("non-existent-req")
                    };
                    core.reject_mutation(&rid);
                    sqlite.reject_mutation(&rid).unwrap();
                }

                // 86..90: ResyncRequired.
                86..91 => {
                    let slice = slices[rng.usize(slices.len())].clone();
                    staging_slices.remove(&slice);
                    let frame = ServerFrame::ResyncRequired { slice };
                    core.apply_frame(frame.clone());
                    sqlite.apply_frame(frame).unwrap();
                }

                // 91..95: SliceRevoked.
                91..96 => {
                    let slice = slices[rng.usize(slices.len())].clone();
                    staging_slices.remove(&slice);
                    pending_rids.retain(|(_, s)| s != &slice);
                    let frame = ServerFrame::SliceRevoked { slice };
                    core.apply_frame(frame.clone());
                    sqlite.apply_frame(frame).unwrap();
                }

                // 96..98: Server Error frame (no-op).
                96..98 => {
                    let frame = ServerFrame::Error {
                        code: "ERR".into(),
                        message: "transient".into(),
                    };
                    core.apply_frame(frame.clone());
                    sqlite.apply_frame(frame).unwrap();
                }

                // 98..100: Close & reopen SQLite DB on disk (when no multi-chunk snapshot is mid-flight).
                _ => {
                    if staging_slices.is_empty() {
                        drop(sqlite);
                        sqlite = SqliteClientStore::open(&db_path, schema.clone()).unwrap();
                    }
                }
            }

            // Assert exact equivalence after EVERY SINGLE STEP!
            assert_eq!(
                sqlite.active_slices().unwrap(),
                core.active_slices(),
                "seed={seed} step={step}: active_slices mismatch"
            );
            assert_eq!(
                sqlite.pending_count().unwrap(),
                core.pending_count(),
                "seed={seed} step={step}: pending_count mismatch"
            );
            assert_eq!(
                sqlite.build_subscriptions(&slices).unwrap(),
                core.build_subscriptions(&slices),
                "seed={seed} step={step}: build_subscriptions mismatch"
            );
            assert_eq!(
                sqlite.read_all_rows().unwrap(),
                normalize_to_schema(core.view(), &schema),
                "seed={seed} step={step}: read_all_rows != ClientEngine::view()"
            );

            // Steady-state invariant: when no pending mutations exist, `_sync_base_backup` is empty.
            if sqlite.pending_count().unwrap() == 0 {
                let backup_rows: i64 = sqlite
                    .connection()
                    .query_row("SELECT COUNT(*) FROM _sync_base_backup", [], |r| r.get(0))
                    .unwrap();
                assert_eq!(
                    backup_rows, 0,
                    "seed={seed} step={step}: _sync_base_backup must be empty when pending_count == 0"
                );
            }
        }
    }
}

#[test]
fn cached_upsert_preserves_column_defaults_and_rolled_back_optimistic_flags() {
    let schema = SchemaDef::new(vec![TableDef::new(
        "items",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("count", ColumnType::Integer, false).with_default("7"),
            ColumnDef::new("note", ColumnType::Text, true),
        ],
        vec![],
    )]);

    let mut store = SqliteClientStore::open_in_memory(schema).unwrap();
    let slice = SliceId::new("workspace:defaults");

    store
        .apply_frame(ServerFrame::Ready {
            slices_granted: vec![slice.clone()],
            expires_at_ms: 9_999_999,
        })
        .unwrap();

    // Snapshot with 1 row omitting `count` (must trigger subset fallback -> DEFAULT 7)
    // and 1 row providing `count` explicitly (uses full precomputed upsert_sql).
    store
        .apply_frame(ServerFrame::SnapshotBegin {
            slice: slice.clone(),
            cursor: 1,
            resumed: false,
        })
        .unwrap();
    let mut row_omitted_default = RowMap::new();
    row_omitted_default.insert("title".into(), json!("from-default"));
    let mut row_explicit = RowMap::new();
    row_explicit.insert("title".into(), json!("explicit"));
    row_explicit.insert("count".into(), json!(42));
    store
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: slice.clone(),
            table: "items".into(),
            rows: vec![
                ("i1".into(), row_omitted_default),
                ("i2".into(), row_explicit),
            ],
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotEnd {
            slice: slice.clone(),
            cursor: 1,
            settled_request_ids: vec![],
        })
        .unwrap();

    let rows = store
        .query_rows("SELECT id, title, count, note FROM items ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["count"], json!(7));
    assert_eq!(rows[0]["note"], json!(null));
    assert_eq!(rows[1]["count"], json!(42));
    assert_eq!(rows[1]["note"], json!(null));

    // Tx upsert omitting `count` also applies DEFAULT 7.
    let mut tx_row = RowMap::new();
    tx_row.insert("title".into(), json!("tx-default"));
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "items".into(),
                id: "i3".into(),
                row: tx_row,
            }],
        }))
        .unwrap();
    let i3 = store
        .query_rows("SELECT count FROM items WHERE id = ?1", &[SqlValue::Text("i3".into())])
        .unwrap();
    assert_eq!(i3[0]["count"], json!(7));

    // A failed optimistic mutation (type mismatch) rolls back cleanly without poisoning cached flags.
    let mut bad_fields = RowMap::new();
    bad_fields.insert("count".into(), json!("not-an-int"));
    let err = store
        .mutate_optimistic(
            RequestId::new("req-bad"),
            slice.clone(),
            vec![RowOp::Patch {
                table: "items".into(),
                id: "i1".into(),
                fields: bad_fields,
            }],
        )
        .unwrap_err();
    assert!(matches!(err, SqliteError::TypeMismatch { .. }));
    assert_eq!(store.pending_count().unwrap(), 0);
    // Rejecting non-existent request while steady-state is a clean no-op.
    assert!(!store.reject_mutation(&RequestId::new("req-bad")).unwrap().changed);

    // Reusing `req-bad` with valid ops succeeds, duplicate fails, reject clears back to steady state.
    let mut good_fields = RowMap::new();
    good_fields.insert("count".into(), json!(99));
    store
        .mutate_optimistic(
            RequestId::new("req-bad"),
            slice.clone(),
            vec![RowOp::Patch {
                table: "items".into(),
                id: "i1".into(),
                fields: good_fields.clone(),
            }],
        )
        .unwrap();
    let dup = store
        .mutate_optimistic(
            RequestId::new("req-bad"),
            slice.clone(),
            vec![RowOp::Patch {
                table: "items".into(),
                id: "i1".into(),
                fields: good_fields,
            }],
        )
        .unwrap_err();
    assert!(matches!(dup, SqliteError::DuplicateRequestId(_)));

    let rej = store.reject_mutation(&RequestId::new("req-bad")).unwrap();
    assert!(rej.changed);
    assert_eq!(store.pending_count().unwrap(), 0);
    let i1 = store
        .query_rows("SELECT count FROM items WHERE id = ?1", &[SqlValue::Text("i1".into())])
        .unwrap();
    assert_eq!(i1[0]["count"], json!(7));
}

#[test]
fn cold_bulk_snapshot_rebuilds_indexes_handles_duplicates_and_revokes_cleanly() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cold_bulk.db");
    let schema = SchemaDef::new(vec![TableDef::new(
        "items",
        vec![
            ColumnDef::new("id", ColumnType::Text, false),
            ColumnDef::new("code", ColumnType::Text, false),
            ColumnDef::new("rank", ColumnType::Integer, false),
            ColumnDef::new("meta", ColumnType::Json, true),
        ],
        vec![
            IndexDef::new("idx_items_code_unique", vec!["code".into()], true),
            IndexDef::new("idx_items_rank", vec!["rank".into()], false),
        ],
    )]);

    let mut store = SqliteClientStore::open(&db_path, schema.clone()).unwrap();
    let slice = SliceId::new("slice:bulk");
    store.apply_frame(ready(&["slice:bulk"])).unwrap();
    store
        .apply_frame(ServerFrame::SnapshotBegin {
            slice: slice.clone(),
            cursor: 1,
            resumed: false,
        })
        .unwrap();

    // Emit 1,200 rows (>= COLD_INDEX_DROP_THRESHOLD) across 3 chunks, plus a duplicate ID override.
    let mut chunk1 = Vec::new();
    for i in 0..600usize {
        chunk1.push((
            format!("item-{i:04}"),
            row(&[
                ("id", json!(format!("item-{i:04}"))),
                ("code", json!(format!("C-{i:04}"))),
                ("rank", json!(i as i64)),
                ("meta", json!({"v": i, "tags": ["a", "b"]})),
            ]),
        ));
    }
    let mut chunk2 = Vec::new();
    for i in 600..1200usize {
        chunk2.push((
            format!("item-{i:04}"),
            row(&[
                ("id", json!(format!("item-{i:04}"))),
                ("code", json!(format!("C-{i:04}"))),
                ("rank", json!(i as i64)),
                ("meta", json!({"v": i})),
            ]),
        ));
    }
    // Duplicate of item-0005 in chunk3 must win (last-write-wins).
    let chunk3 = vec![(
        "item-0005".to_string(),
        row(&[
            ("id", json!("item-0005")),
            ("code", json!("C-0005-UPDATED")),
            ("rank", json!(9999)),
            ("meta", json!({"v": 9999, "updated": true})),
        ]),
    )];

    for chunk in [chunk1, chunk2, chunk3] {
        store
            .apply_frame(ServerFrame::SnapshotChunk {
                slice: slice.clone(),
                table: "items".into(),
                rows: chunk,
            })
            .unwrap();
    }
    store
        .apply_frame(ServerFrame::SnapshotEnd {
            slice: slice.clone(),
            cursor: 1,
            settled_request_ids: vec![],
        })
        .unwrap();

    // Exactly 1,200 distinct rows in typed table and `_sync_slice_rows`.
    let cnt: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cnt, 1200);
    let own_cnt: i64 = store
        .connection()
        .query_row(
            "SELECT COUNT(*) FROM _sync_slice_rows WHERE slice = 'slice:bulk'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(own_cnt, 1200);

    // Last-write-wins applied for duplicate ID.
    let updated = store
        .query_rows(
            "SELECT code, rank, meta FROM items WHERE id = ?1",
            &[SqlValue::Text("item-0005".into())],
        )
        .unwrap();
    assert_eq!(updated.len(), 1);
    assert_eq!(updated[0]["code"], json!("C-0005-UPDATED"));
    assert_eq!(updated[0]["rank"], json!(9999));
    assert_eq!(
        serde_json::from_str::<Value>(updated[0]["meta"].as_str().unwrap()).unwrap(),
        json!({"v": 9999, "updated": true})
    );

    // Both secondary indexes exist and schema diff remains idempotent.
    assert!(store.apply_schema(schema).unwrap().is_empty());

    // Revoking the slice deletes every single row cleanly.
    store
        .apply_frame(ServerFrame::SliceRevoked { slice })
        .unwrap();
    assert!(store.read_all_rows().unwrap().is_empty());
}

#[test]
fn reactive_raw_cell_diffing_handles_grow_shrink_and_schema_col_count_change() {
    let v1 = SchemaDef::new(vec![TableDef::new(
        "metrics",
        vec![
            ColumnDef::new("label", ColumnType::Text, false),
            ColumnDef::new("val", ColumnType::Real, true),
            ColumnDef::new("meta", ColumnType::Json, true),
        ],
        vec![],
    )]);

    let store = SqliteClientStore::open_in_memory(v1).unwrap();
    let mut client = ReactiveSqliteClient::new(store);
    let slice = SliceId::new("slice:m");
    client.apply_frame(ready(&["slice:m"])).unwrap();
    for f in snapshot_frames("slice:m", 1, "metrics", vec![], vec![]) {
        client.apply_frame(f).unwrap();
    }

    let (_id, rx) = client
        .subscribe("SELECT * FROM metrics ORDER BY id ASC", vec![], None)
        .unwrap();
    // Initial empty emission.
    assert_eq!(rx.try_recv().unwrap().len(), 0);

    // Grow 0 -> 2 rows.
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![
                RowOp::Upsert {
                    table: "metrics".into(),
                    id: "m1".into(),
                    row: row(&[("label", json!("cpu")), ("val", json!(1.5)), ("meta", json!({"ok": true}))]),
                },
                RowOp::Upsert {
                    table: "metrics".into(),
                    id: "m2".into(),
                    row: row(&[("label", json!("mem")), ("val", json!(2.5)), ("meta", json!(null))]),
                },
            ],
        }))
        .unwrap();
    let e1 = rx.try_recv().unwrap();
    assert_eq!(e1.len(), 2);
    assert_eq!(e1[0]["val"], json!(1.5));

    // No-op upsert (identical values) must NOT emit!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 3,
            tx_id: 3,
            request_id: None,
            ops: vec![RowOp::Upsert {
                table: "metrics".into(),
                id: "m2".into(),
                row: row(&[("label", json!("mem")), ("val", json!(2.5)), ("meta", json!(null))]),
            }],
        }))
        .unwrap();
    assert!(rx.try_recv().is_err());

    // Change last cell of last row -> must emit.
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 4,
            tx_id: 4,
            request_id: None,
            ops: vec![RowOp::Patch {
                table: "metrics".into(),
                id: "m2".into(),
                fields: row(&[("meta", json!({"changed": 1}))]),
            }],
        }))
        .unwrap();
    let e2 = rx.try_recv().unwrap();
    assert_eq!(e2[1]["meta"], json!(r#"{"changed":1}"#));

    // Shrink 2 -> 1 row -> must emit.
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 5,
            tx_id: 5,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "metrics".into(),
                id: "m2".into(),
            }],
        }))
        .unwrap();
    let e3 = rx.try_recv().unwrap();
    assert_eq!(e3.len(), 1);
    assert_eq!(e3[0]["label"], json!("cpu"));

    // Additive schema change adds column -> `SELECT *` col_count changes -> must emit!
    let v2 = SchemaDef::new(vec![TableDef::new(
        "metrics",
        vec![
            ColumnDef::new("label", ColumnType::Text, false),
            ColumnDef::new("val", ColumnType::Real, true),
            ColumnDef::new("meta", ColumnType::Json, true),
            ColumnDef::new("unit", ColumnType::Text, false).with_default("'pct'"),
        ],
        vec![],
    )]);
    client.apply_schema(v2).unwrap();
    let e4 = rx.try_recv().unwrap();
    assert_eq!(e4.len(), 1);
    assert_eq!(e4[0]["unit"], json!("pct"));
}

#[test]
fn multi_slice_delete_restores_optimistic_row_when_other_slice_still_owns_it() {
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let slice_a = SliceId::new("slice:a");
    store.apply_frame(ready(&["slice:a", "slice:b"])).unwrap();

    // Both slices own `t1` with original base value `title = "base", counter = 10`.
    let base_row = row(&[("title", json!("base")), ("counter", json!(10))]);
    for f in snapshot_frames("slice:a", 1, "tasks", vec![("t1", base_row.clone())], vec![]) {
        store.apply_frame(f).unwrap();
    }
    for f in snapshot_frames("slice:b", 1, "tasks", vec![("t1", base_row)], vec![]) {
        store.apply_frame(f).unwrap();
    }

    // Optimistic mutation on slice:a modifies `t1` to `title = "optimistic"`.
    let req_id = RequestId::new("req-opt-1");
    store
        .mutate_optimistic(
            req_id.clone(),
            slice_a.clone(),
            vec![RowOp::Patch {
                table: "tasks".into(),
                id: "t1".into(),
                fields: row(&[("title", json!("optimistic"))]),
            }],
        )
        .unwrap();
    assert_eq!(
        store
            .query_rows("SELECT title FROM tasks WHERE id = 't1'", &[])
            .unwrap()[0]["title"],
        json!("optimistic")
    );

    // Server confirms `req-opt-1` as a Delete on slice:a. Because slice:b still owns `t1`,
    // `t1` MUST survive with its restored base value `"base"`, NOT the stale `"optimistic"` value!
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice_a,
            cursor: 2,
            tx_id: 2,
            request_id: Some(req_id),
            ops: vec![RowOp::Delete {
                table: "tasks".into(),
                id: "t1".into(),
            }],
        }))
        .unwrap();

    assert_eq!(store.pending_count().unwrap(), 0);
    let rows = store
        .query_rows("SELECT title, counter FROM tasks WHERE id = 't1'", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["title"], json!("base"));
    assert_eq!(rows[0]["counter"], json!(10));
}

// ============================================================================
// 8. Phase 6: source_name Aliasing (Postgres snake_case -> SQLite camelCase)
// ============================================================================

fn aliased_schema() -> SchemaDef {
    SchemaDef::new(vec![
        TableDef::new(
            "todoItems",
            vec![
                ColumnDef::new("taskTitle", ColumnType::Text, false).with_source_name("task_title"),
                ColumnDef::new("createdAt", ColumnType::Integer, false)
                    .with_source_name("created_at"),
                ColumnDef::new("isDone", ColumnType::Boolean, false)
                    .with_source_name("is_done")
                    .with_default("0"),
                ColumnDef::new("metaJson", ColumnType::Json, true).with_source_name("meta_json"),
                ColumnDef::new("notes", ColumnType::Text, true),
            ],
            vec![IndexDef::new(
                "idx_todoItems_createdAt",
                vec!["createdAt".into()],
                false,
            )],
        ),
        TableDef::new(
            "taskComments",
            vec![
                ColumnDef::new("todoId", ColumnType::Text, false).with_source_name("todo_id"),
                ColumnDef::new("bodyText", ColumnType::Text, false).with_source_name("body_text"),
            ],
            vec![],
        ),
    ])
}

#[test]
fn source_name_validation_rejects_invalid_and_duplicate_aliases() {
    // Invalid identifier in column source_name
    let s1 = SchemaDef::new(vec![TableDef::new(
        "todoItems",
        vec![ColumnDef::new("taskTitle", ColumnType::Text, false).with_source_name("bad col")],
        vec![],
    )]);
    assert!(matches!(validate_schema(&s1), Err(SqliteError::InvalidSchema(_))));

    // Duplicate column source_name (case-insensitive)
    let s2 = SchemaDef::new(vec![TableDef::new(
        "todoItems",
        vec![
            ColumnDef::new("aCol", ColumnType::Text, true).with_source_name("same_wire"),
            ColumnDef::new("bCol", ColumnType::Text, true).with_source_name("SAME_WIRE"),
        ],
        vec![],
    )]);
    assert!(matches!(validate_schema(&s2), Err(SqliteError::InvalidSchema(_))));

    // Valid aliased schema passes and getters return expected names
    let valid = aliased_schema();
    assert!(validate_schema(&valid).is_ok());
    assert_eq!(valid.tables[0].name, "todoItems");
    assert_eq!(valid.tables[0].columns[0].source_name(), "task_title");
    assert_eq!(valid.tables[0].columns[4].source_name(), "notes");
}

#[test]
fn source_name_aliasing_cold_bulk_incremental_tx_optimistic_and_schema_change() {
    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("aliased.db");
    let schema = aliased_schema();

    let mut store = SqliteClientStore::open(&db_path, schema.clone()).unwrap();
    let slice = SliceId::new("workspace:w1");
    store.apply_frame(ready(&["workspace:w1"])).unwrap();

    // 1. Cold bulk snapshot (> 1,000 rows to exercise index drop/rebuild & raw_bind fast path)
    // matching server `target_table` ("todoItems") 1:1 with wire snake_case column names
    // (including omitted defaulted `is_done` on row 0).
    let mut bulk_rows = Vec::with_capacity(1_050);
    for i in 0..1_050 {
        let mut r = row(&[
            ("task_title", json!(format!("Item {i}"))),
            ("created_at", json!(1000 + i)),
            ("meta_json", json!({"idx": i, "tags": ["a"]})),
            ("notes", json!(format!("note-{i}"))),
            ("unknown_wire_col", json!("ignored")),
        ]);
        if i > 0 {
            r.insert("is_done".into(), json!(i % 2 == 0));
        }
        bulk_rows.push((format!("id-{i:04}"), r));
    }
    let bulk_refs: Vec<(&str, RowMap)> = bulk_rows
        .iter()
        .map(|(id, r)| (id.as_str(), r.clone()))
        .collect();
    let outcome = store
        .apply_frames_batch(snapshot_frames(
            "workspace:w1",
            10,
            "todoItems",
            bulk_refs,
            vec![],
        ))
        .unwrap();
    assert_eq!(outcome.dirty_tables, BTreeSet::from(["todoItems".to_string()]));

    // Verify local SQLite table & camelCase columns, including default on id-0000.
    let rows = store
        .query_rows(
            "SELECT id, taskTitle, createdAt, isDone, metaJson, notes FROM todoItems WHERE id IN ('id-0000', 'id-0002') ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["taskTitle"], json!("Item 0"));
    assert_eq!(rows[0]["createdAt"], json!(1000));
    assert_eq!(rows[0]["isDone"], json!(0));
    assert_eq!(
        serde_json::from_str::<Value>(rows[0]["metaJson"].as_str().unwrap()).unwrap(),
        json!({"idx": 0, "tags": ["a"]})
    );
    assert_eq!(rows[1]["isDone"], json!(1));

    // Verify `_sync_slice_rows` stores canonical LOCAL table name (`todoItems`).
    let slice_row_tables: Vec<String> = store
        .connection()
        .prepare("SELECT DISTINCT table_name FROM _sync_slice_rows")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(slice_row_tables, vec!["todoItems".to_string()]);

    // 2. Incremental snapshot (non-empty table): keeps only 2 rows and removes the rest.
    let inc_outcome = store
        .apply_frames_batch(snapshot_frames(
            "workspace:w1",
            20,
            "todoItems",
            vec![
                (
                    "id-0000",
                    row(&[
                        ("task_title", json!("Updated 0")),
                        ("created_at", json!(2000)),
                        ("is_done", json!(false)),
                    ]),
                ),
                (
                    "id-0001",
                    row(&[
                        ("task_title", json!("Kept 1")),
                        ("created_at", json!(2001)),
                        ("is_done", json!(true)),
                    ]),
                ),
            ],
            vec![],
        ))
        .unwrap();
    assert_eq!(
        inc_outcome.dirty_tables,
        BTreeSet::from(["todoItems".to_string()])
    );
    let count: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM todoItems", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);

    // 3. Live delta Tx: Upsert, Patch, Delete using 1:1 target_table and wire snake_case column names.
    let tx_outcome = store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 21,
            tx_id: 21,
            request_id: None,
            ops: vec![
                RowOp::Upsert {
                    table: "todoItems".into(),
                    id: "id-0002".into(),
                    row: row(&[
                        ("task_title", json!("Live 2")),
                        ("created_at", json!(2002)),
                        ("is_done", json!(false)),
                        ("meta_json", json!({"live": true})),
                    ]),
                },
                RowOp::Patch {
                    table: "todoItems".into(),
                    id: "id-0000".into(),
                    fields: row(&[("task_title", json!("Patched 0")), ("is_done", json!(true))]),
                },
                RowOp::Delete {
                    table: "todoItems".into(),
                    id: "id-0001".into(),
                },
            ],
        }))
        .unwrap();
    assert_eq!(
        tx_outcome.dirty_tables,
        BTreeSet::from(["todoItems".to_string()])
    );
    let after_tx = store
        .query_rows(
            "SELECT id, taskTitle, isDone FROM todoItems ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(after_tx.len(), 2);
    assert_eq!(after_tx[0]["id"], json!("id-0000"));
    assert_eq!(after_tx[0]["taskTitle"], json!("Patched 0"));
    assert_eq!(after_tx[0]["isDone"], json!(1));
    assert_eq!(after_tx[1]["id"], json!("id-0002"));
    assert_eq!(after_tx[1]["taskTitle"], json!("Live 2"));

    // 4. Optimistic mutations:
    //    - req-local uses LOCAL column names (normal app usage)
    //    - req-wire uses SOURCE column names (fallback)
    let opt1 = store
        .mutate_optimistic(
            RequestId::new("req-local"),
            slice.clone(),
            vec![RowOp::Patch {
                table: "todoItems".into(),
                id: "id-0000".into(),
                fields: row(&[("taskTitle", json!("Optimistic Local"))]),
            }],
        )
        .unwrap();
    assert_eq!(opt1.dirty_tables, BTreeSet::from(["todoItems".to_string()]));

    let opt2 = store
        .mutate_optimistic(
            RequestId::new("req-wire"),
            slice.clone(),
            vec![RowOp::Patch {
                table: "todoItems".into(),
                id: "id-0002".into(),
                fields: row(&[("task_title", json!("Optimistic Wire Fallback"))]),
            }],
        )
        .unwrap();
    assert_eq!(opt2.dirty_tables, BTreeSet::from(["todoItems".to_string()]));

    // Verify `_sync_base_backup` stores canonical LOCAL table name & LOCAL column keys in `row_json`.
    let backups: Vec<(String, String, Option<String>)> = store
        .connection()
        .prepare("SELECT table_name, row_id, row_json FROM _sync_base_backup ORDER BY row_id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(backups.len(), 2);
    assert_eq!(backups[0].0, "todoItems");
    let backup_json: Value = serde_json::from_str(backups[0].2.as_deref().unwrap()).unwrap();
    assert_eq!(backup_json["taskTitle"], json!("Patched 0"));
    assert!(backup_json.get("task_title").is_none());

    // Simulate crash & reopen from disk: optimistic state survives, rejection restores cleanly,
    // and wire confirmation reconciles cleanly!
    drop(store);
    let mut store = SqliteClientStore::open(&db_path, schema.clone()).unwrap();
    assert_eq!(store.pending_count().unwrap(), 2);
    assert_eq!(
        store
            .query_rows("SELECT taskTitle FROM todoItems WHERE id = 'id-0000'", &[])
            .unwrap()[0]["taskTitle"],
        json!("Optimistic Local")
    );
    assert_eq!(
        store
            .query_rows("SELECT taskTitle FROM todoItems WHERE id = 'id-0002'", &[])
            .unwrap()[0]["taskTitle"],
        json!("Optimistic Wire Fallback")
    );

    // Reject `req-wire` -> `id-0002` reverts to `"Live 2"`, `id-0000` stays `"Optimistic Local"`.
    let rej = store.reject_mutation(&RequestId::new("req-wire")).unwrap();
    assert_eq!(rej.dirty_tables, BTreeSet::from(["todoItems".to_string()]));
    assert_eq!(
        store
            .query_rows("SELECT taskTitle FROM todoItems WHERE id = 'id-0002'", &[])
            .unwrap()[0]["taskTitle"],
        json!("Live 2")
    );
    assert_eq!(
        store
            .query_rows("SELECT taskTitle FROM todoItems WHERE id = 'id-0000'", &[])
            .unwrap()[0]["taskTitle"],
        json!("Optimistic Local")
    );

    // Confirm `req-local` with server wire Tx (`todoItems` / `task_title`).
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor: 22,
            tx_id: 22,
            request_id: Some(RequestId::new("req-local")),
            ops: vec![RowOp::Patch {
                table: "todoItems".into(),
                id: "id-0000".into(),
                fields: row(&[("task_title", json!("Confirmed Local"))]),
            }],
        }))
        .unwrap();
    assert_eq!(store.pending_count().unwrap(), 0);
    assert_eq!(
        store
            .query_rows("SELECT taskTitle FROM todoItems WHERE id = 'id-0000'", &[])
            .unwrap()[0]["taskTitle"],
        json!("Confirmed Local")
    );

    // 5. `apply_schema` detects column `source_name` change as breaking -> rebuilds table + triggers resync.
    let mut col_changed_schema = schema.clone();
    col_changed_schema.tables[0].columns[0] =
        ColumnDef::new("taskTitle", ColumnType::Text, false).with_source_name("headline");
    let diff = store.apply_schema(col_changed_schema.clone()).unwrap();
    assert_eq!(diff.rebuilt_tables, vec!["todoItems".to_string()]);
    assert!(diff.resync_triggered);
    assert_eq!(store.cursor(&slice).unwrap(), None);

    // Re-applying unchanged aliased schema is idempotent.
    assert!(store.apply_schema(col_changed_schema).unwrap().is_empty());
}

// ============================================================================
// 9. Phase 6: Sliced Resync on Breaking Table Rebuild
// ============================================================================

#[test]
fn sliced_resync_rebuilds_only_affected_slices_leaving_others_intact() {
    let v1 = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("priority", ColumnType::Integer, false),
            ],
            vec![],
        ),
        TableDef::new(
            "payloads",
            vec![ColumnDef::new("body", ColumnType::Text, false)],
            vec![],
        ),
    ]);

    let slice_tables = BTreeMap::from([
        ("workspace".to_string(), vec!["tasks".to_string()]),
        ("turn_payload".to_string(), vec!["payloads".to_string()]),
    ]);

    let mut store =
        SqliteClientStore::open_in_memory_with_slice_tables(v1, slice_tables.clone()).unwrap();

    let ws1 = SliceId::new("workspace:ws1");
    let ws2_empty = SliceId::new("workspace:ws2");
    let tp1 = SliceId::new("turn_payload:t1");
    let rogue_slice = SliceId::new("custom:r1");

    store
        .apply_frame(ready(&[
            "workspace:ws1",
            "workspace:ws2",
            "turn_payload:t1",
            "custom:r1",
        ]))
        .unwrap();

    // Populate `workspace:ws1` -> `tasks`, `workspace:ws2` -> empty snapshot,
    // `turn_payload:t1` -> `payloads`, and `custom:r1` -> also owns a row in `tasks` (not in slice_tables).
    store
        .apply_frames_batch(snapshot_frames(
            "workspace:ws1",
            10,
            "tasks",
            vec![("t1", row(&[("title", json!("Task 1")), ("priority", json!(1))]))],
            vec![],
        ))
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames("workspace:ws2", 5, "tasks", vec![], vec![]))
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "turn_payload:t1",
            42,
            "payloads",
            vec![("p1", row(&[("body", json!("big tool output"))]))],
            vec![],
        ))
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "custom:r1",
            7,
            "tasks",
            vec![("t2", row(&[("title", json!("Task 2")), ("priority", json!(2))]))],
            vec![],
        ))
        .unwrap();

    assert_eq!(store.cursor(&ws1).unwrap(), Some(10));
    assert_eq!(store.cursor(&ws2_empty).unwrap(), Some(5));
    assert_eq!(store.cursor(&tp1).unwrap(), Some(42));
    assert_eq!(store.cursor(&rogue_slice).unwrap(), Some(7));

    // Breaking change ONLY on `tasks` (`priority`: Integer -> Text).
    let v2 = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("priority", ColumnType::Text, false),
            ],
            vec![],
        ),
        TableDef::new(
            "payloads",
            vec![ColumnDef::new("body", ColumnType::Text, false)],
            vec![],
        ),
    ]);

    let report = store.apply_schema(v2.clone()).unwrap();
    assert_eq!(report.rebuilt_tables, vec!["tasks".to_string()]);
    assert!(report.resync_triggered);

    // Affected slices (`workspace:ws1`, empty `workspace:ws2`, and `custom:r1` via `_sync_slice_rows`)
    // lose their cursors and are marked for resync!
    assert_eq!(store.cursor(&ws1).unwrap(), None);
    assert_eq!(store.cursor(&ws2_empty).unwrap(), None);
    assert_eq!(store.cursor(&rogue_slice).unwrap(), None);

    // Unaffected slice (`turn_payload:t1`) keeps its cursor AND all its rows completely untouched!
    assert_eq!(store.cursor(&tp1).unwrap(), Some(42));
    let subs = store
        .build_subscriptions(&[ws1.clone(), ws2_empty.clone(), tp1.clone(), rogue_slice.clone()])
        .unwrap();
    assert_eq!(subs[0].cursor, None);
    assert_eq!(subs[1].cursor, None);
    assert_eq!(subs[2].cursor, Some(42));
    assert_eq!(subs[3].cursor, None);

    let payload_rows = store.query_rows("SELECT id, body FROM payloads", &[]).unwrap();
    assert_eq!(payload_rows.len(), 1);
    assert_eq!(payload_rows[0]["body"], json!("big tool output"));

    // Verify `apply_schema_sliced(..., None)` keeps the safe global fallback.
    let v3 = SchemaDef::new(vec![
        TableDef::new(
            "tasks",
            vec![
                ColumnDef::new("title", ColumnType::Text, false),
                ColumnDef::new("priority", ColumnType::Real, false),
            ],
            vec![],
        ),
        TableDef::new(
            "payloads",
            vec![ColumnDef::new("body", ColumnType::Text, false)],
            vec![],
        ),
    ]);
    let report_global = apply_schema_sliced(store.connection(), &v3, None).unwrap();
    assert_eq!(report_global.rebuilt_tables, vec!["tasks".to_string()]);
    let remaining_cursors: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM _sync_cursors", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining_cursors, 0);
}

#[test]
fn sliced_resync_on_added_column_and_new_table_backfills_only_affected_slices() {
    let v1 = SchemaDef::new(vec![
        TableDef::new(
            "items",
            vec![
                ColumnDef::new("kind", ColumnType::Text, false),
                ColumnDef::new("name", ColumnType::Text, true),
            ],
            vec![],
        ),
        TableDef::new(
            "payloads",
            vec![ColumnDef::new("body", ColumnType::Text, false)],
            vec![],
        ),
    ]);

    let slice_tables = BTreeMap::from([
        ("space".to_string(), vec!["items".to_string(), "space_meta".to_string()]),
        ("turn_payload".to_string(), vec!["payloads".to_string()]),
        ("brand_new".to_string(), vec!["brand_new_rows".to_string()]),
    ]);

    let mut store =
        SqliteClientStore::open_in_memory_with_slice_tables(v1, slice_tables).unwrap();

    let sp1 = SliceId::new("space:s1");
    let sp2_partial = SliceId::new("space:s2");
    let tp1 = SliceId::new("turn_payload:t1");

    store
        .apply_frame(ready(&["space:s1", "space:s2", "turn_payload:t1"]))
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "space:s1",
            10,
            "items",
            vec![("i1", row(&[("kind", json!("custom")), ("name", json!(""))]))],
            vec![],
        ))
        .unwrap();
    // Simulate an interrupted partial snapshot on `space:s2` captured under v1.
    store.apply_frame(begin(&sp2_partial, 8, false)).unwrap();
    store
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: sp2_partial.clone(),
            table: "items".into(),
            rows: vec![(
                "i2".into(),
                row(&[("kind", json!("custom")), ("name", json!("Partial"))]),
            )],
        })
        .unwrap();
    store
        .apply_frame(ServerFrame::SnapshotPart {
            slice: sp2_partial.clone(),
            position: "part-1".into(),
        })
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "turn_payload:t1",
            42,
            "payloads",
            vec![("p1", row(&[("body", json!("big payload"))]))],
            vec![],
        ))
        .unwrap();

    // 1. Add nullable `fileType` (`file_type`) to `items`.
    let v2 = SchemaDef::new(vec![
        TableDef::new(
            "items",
            vec![
                ColumnDef::new("kind", ColumnType::Text, false),
                ColumnDef::new("name", ColumnType::Text, true),
                ColumnDef::new("fileType", ColumnType::Text, true).with_source_name("file_type"),
            ],
            vec![],
        ),
        TableDef::new(
            "payloads",
            vec![ColumnDef::new("body", ColumnType::Text, false)],
            vec![],
        ),
    ]);
    let r2 = store.apply_schema(v2.clone()).unwrap();
    assert_eq!(r2.added_columns, vec![("items".into(), "fileType".into())]);
    assert!(r2.rebuilt_tables.is_empty());
    assert!(r2.resync_triggered);

    // Existing row in `items` stays immediately readable offline (no blank flash),
    // while `space:s1` and `space:s2` reset for a fresh snapshot (clearing stale partial state)
    // and `turn_payload:t1` keeps its cursor untouched.
    let pre_resync = store
        .query_rows("SELECT id, kind, fileType FROM items WHERE id = 'i1'", &[])
        .unwrap();
    assert_eq!(pre_resync.len(), 1);
    assert_eq!(pre_resync[0]["kind"], json!("custom"));
    assert_eq!(pre_resync[0]["fileType"], json!(null));

    assert_eq!(store.cursor(&sp1).unwrap(), None);
    assert_eq!(store.cursor(&tp1).unwrap(), Some(42));
    let subs = store
        .build_subscriptions(&[sp1.clone(), sp2_partial.clone(), tp1.clone()])
        .unwrap();
    assert_eq!(subs[0].cursor, None);
    assert_eq!(subs[0].snapshot_position, None);
    assert_eq!(subs[1].cursor, None);
    assert_eq!(subs[1].snapshot_position, None);
    assert_eq!(subs[2].cursor, Some(42));

    // Fresh snapshot backfills `fileType` on `i1`.
    store
        .apply_frames_batch(snapshot_frames(
            "space:s1",
            10,
            "items",
            vec![(
                "i1",
                row(&[
                    ("kind", json!("custom")),
                    ("name", json!("")),
                    ("file_type", json!("matter/sheet")),
                ]),
            )],
            vec![],
        ))
        .unwrap();
    let post_resync = store
        .query_rows("SELECT id, fileType FROM items WHERE id = 'i1'", &[])
        .unwrap();
    assert_eq!(post_resync[0]["fileType"], json!("matter/sheet"));
    assert_eq!(store.cursor(&sp1).unwrap(), Some(10));

    // 2. Add a brand-new table owned by an existing slice (`space:s1` -> `space_meta`):
    //    marks only `space:*` for resync, leaving `turn_payload:t1` untouched.
    let mut v3 = v2;
    v3.tables.push(TableDef::new(
        "space_meta",
        vec![ColumnDef::new("label", ColumnType::Text, true)],
        vec![],
    ));
    let r3 = store.apply_schema(v3.clone()).unwrap();
    assert_eq!(r3.created_tables, vec!["space_meta".to_string()]);
    assert!(r3.resync_triggered);
    assert_eq!(store.cursor(&sp1).unwrap(), None);
    assert_eq!(store.cursor(&tp1).unwrap(), Some(42));

    // 3. Add a brand-new table owned by a brand-new, unsynced slice (`brand_new`):
    //    does NOT trigger resync on any existing slice.
    let mut v4 = v3;
    v4.tables.push(TableDef::new(
        "brand_new_rows",
        vec![ColumnDef::new("val", ColumnType::Text, true)],
        vec![],
    ));
    let r4 = store.apply_schema(v4.clone()).unwrap();
    assert_eq!(r4.created_tables, vec!["brand_new_rows".to_string()]);
    assert!(!r4.resync_triggered);
    assert_eq!(store.cursor(&tp1).unwrap(), Some(42));

    assert!(store.apply_schema(v4).unwrap().is_empty());
}

// ============================================================================
// 10. Phase 6: Co-Located Local Tables, FTS5 Trigram & Authorizer Guard
// ============================================================================

#[test]
fn colocated_local_tables_fts5_joins_reactive_and_authorizer_guard() {
    let store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    client.apply_frame(ready(&["slice:a"])).unwrap();
    client
        .apply_frames_batch(snapshot_frames(
            "slice:a",
            1,
            "tasks",
            vec![
                (
                    "t1",
                    row(&[("title", json!("Ship WarpSync")), ("counter", json!(1))]),
                ),
                (
                    "t2",
                    row(&[("title", json!("Write Docs")), ("counter", json!(2))]),
                ),
            ],
            vec![],
        ))
        .unwrap();

    // 1. Create a co-located normal local table (`local_commands`) AND an FTS5 trigram table.
    let batch_res = client
        .execute_local_batch(
            "CREATE TABLE local_commands (
                id TEXT PRIMARY KEY NOT NULL,
                task_id TEXT NOT NULL,
                status TEXT NOT NULL
             );
             CREATE VIRTUAL TABLE search_fts USING fts5(title, tokenize='trigram');",
        )
        .unwrap();
    assert!(batch_res.touched_tables.contains("local_commands"));
    assert!(batch_res.touched_tables.contains("search_fts"));

    // 2. Insert into both via `execute_local` with JSON params.
    let ins_cmd = client
        .execute_local(
            "INSERT INTO local_commands (id, task_id, status) VALUES (?1, ?2, ?3)",
            &[json!("cmd-1"), json!("t1"), json!("queued")],
        )
        .unwrap();
    assert_eq!(ins_cmd.rows_affected, 1);
    assert_eq!(
        ins_cmd.touched_tables,
        BTreeSet::from(["local_commands".to_string()])
    );

    let ins_fts = client
        .execute_local(
            "INSERT INTO search_fts (title) VALUES (?1)",
            &[json!("Ship WarpSync Engine")],
        )
        .unwrap();
    assert!(ins_fts.touched_tables.contains("search_fts"));

    // Verify FTS5 trigram substring query works!
    let fts_hits = client
        .query_rows(
            "SELECT title FROM search_fts WHERE search_fts MATCH ?1",
            &[SqlValue::Text("arpSyn".into())],
        )
        .unwrap();
    assert_eq!(fts_hits.len(), 1);
    assert_eq!(fts_hits[0]["title"], json!("Ship WarpSync Engine"));

    // 3. Atomic SQL JOIN between synced `tasks` and local `local_commands` + reactive subscription!
    let (_sub_id, rx) = client
        .subscribe(
            "SELECT tasks.id AS task_id, tasks.title, local_commands.status
             FROM tasks
             JOIN local_commands ON local_commands.task_id = tasks.id
             ORDER BY tasks.id",
            vec![],
            None,
        )
        .unwrap();
    let initial = rx.try_recv().unwrap();
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0]["task_id"], json!("t1"));
    assert_eq!(initial[0]["status"], json!("queued"));

    // Updating `local_commands` via `execute_local` immediately updates the reactive JOIN query!
    client
        .execute_local(
            "UPDATE local_commands SET status = ?1 WHERE id = ?2",
            &[json!("done"), json!("cmd-1")],
        )
        .unwrap();
    let updated = rx.try_recv().unwrap();
    assert_eq!(updated.len(), 1);
    assert_eq!(updated[0]["status"], json!("done"));

    // Updating synced `tasks` via delta Tx also updates the same reactive JOIN query!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Patch {
                table: "tasks".into(),
                id: "t1".into(),
                fields: row(&[("title", json!("Shipped WarpSync"))]),
            }],
        }))
        .unwrap();
    let after_sync_tx = rx.try_recv().unwrap();
    assert_eq!(after_sync_tx[0]["title"], json!("Shipped WarpSync"));
    assert_eq!(after_sync_tx[0]["status"], json!("done"));

    // 4. `with_local_tx`: atomic multi-statement local transaction.
    let (inserted_count, tx_touched) = client
        .with_local_tx(|tx| {
            let n = tx.execute(
                "INSERT INTO local_commands (id, task_id, status) VALUES ('cmd-2', 't2', 'running')",
                [],
            )?;
            Ok(n)
        })
        .unwrap();
    assert_eq!(inserted_count, 1);
    assert_eq!(tx_touched, BTreeSet::from(["local_commands".to_string()]));
    let after_local_tx = rx.try_recv().unwrap();
    assert_eq!(after_local_tx.len(), 2);

    // 5. Authorizer safety guard: MUST deny all writes/DDL against synced tables & `_sync_*`!
    let forbidden_sqls = [
        "INSERT INTO tasks (id, title, counter) VALUES ('evil', 'x', 1)",
        "UPDATE tasks SET title = 'hacked' WHERE id = 't1'",
        "DELETE FROM tasks WHERE id = 't1'",
        "DELETE FROM TASKS WHERE id = 't1'",
        "DROP TABLE tasks",
        "ALTER TABLE tasks ADD COLUMN evil TEXT",
        "CREATE INDEX idx_evil ON tasks (title)",
        "DROP INDEX idx_tasks_counter",
        "CREATE TRIGGER trig_evil AFTER INSERT ON tasks BEGIN UPDATE tasks SET title = 'hacked' WHERE id = NEW.id; END",
        "CREATE TRIGGER _sync_evil AFTER INSERT ON tasks BEGIN SELECT 1; END",
        "CREATE TRIGGER warpsync_evil AFTER INSERT ON tasks BEGIN SELECT 1; END",
        "CREATE TRIGGER trig_meta AFTER INSERT ON _sync_cursors BEGIN SELECT 1; END",
        "DELETE FROM _sync_cursors",
        "INSERT INTO _sync_cursors (slice, cursor, updated_at) VALUES ('x', 1, 0)",
        "UPDATE _sync_meta SET value = 'bad'",
        "ATTACH DATABASE ':memory:' AS other",
        "PRAGMA writable_schema = ON",
    ];
    for bad_sql in forbidden_sqls {
        let err = client.execute_local(bad_sql, &[]).unwrap_err();
        assert!(
            matches!(err, SqliteError::ProtectedTableWrite { .. }),
            "expected ProtectedTableWrite for `{bad_sql}`, got {err:?}"
        );
    }

    // Also denied inside `with_local_tx` and rolls back earlier local writes in that tx!
    let tx_err = client
        .with_local_tx(|tx| {
            tx.execute(
                "INSERT INTO local_commands (id, task_id, status) VALUES ('cmd-rollback', 't2', 'tmp')",
                [],
            )?;
            tx.execute("DELETE FROM tasks WHERE id = 't1'", [])?;
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(tx_err, SqliteError::ProtectedTableWrite { .. }));
    let rollback_check = client
        .query_rows(
            "SELECT id FROM local_commands WHERE id = 'cmd-rollback'",
            &[],
        )
        .unwrap();
    assert!(rollback_check.is_empty(), "rolled back local tx must not persist");

    // Verify authorizer drop guard uninstalled cleanly after errors AND after panics!
    let mut panic_store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = panic_store.with_local_tx(|_tx| -> Result<(), SqliteError> {
            panic!("simulated panic inside with_local_tx");
        });
    }));
    // Normal sync writes still work cleanly after panic (authorizer was uninstalled on Drop).
    panic_store.apply_frame(ready(&["slice:p"])).unwrap();
    panic_store
        .apply_frames_batch(snapshot_frames(
            "slice:p",
            1,
            "tasks",
            vec![("p1", row(&[("title", json!("ok")), ("counter", json!(1))]))],
            vec![],
        ))
        .unwrap();
    assert_eq!(
        panic_store
            .query_rows("SELECT id FROM tasks", &[])
            .unwrap()
            .len(),
        1
    );
}

// ============================================================================
// 11. Phase 6: Table-Level Change Notifications (`subscribe_tables`)
// ============================================================================

#[test]
fn table_level_change_notifications_filtered_unfiltered_and_noops() {
    // Use aliased schema to verify TableChangeEvent ALWAYS reports canonical LOCAL table names!
    let store = SqliteClientStore::open_in_memory(aliased_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    let all_events: Arc<Mutex<Vec<BTreeSet<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let todo_events: Arc<Mutex<Vec<BTreeSet<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let comment_or_local_events: Arc<Mutex<Vec<BTreeSet<String>>>> =
        Arc::new(Mutex::new(Vec::new()));

    let all_cb = Arc::clone(&all_events);
    let sub_all = client.subscribe_tables(None, move |ev: &TableChangeEvent| {
        all_cb.lock().unwrap().push(ev.tables.clone());
    });

    let todo_cb = Arc::clone(&todo_events);
    let sub_todo = client.subscribe_tables(
        Some(BTreeSet::from(["todoItems".to_string()])),
        move |ev: &TableChangeEvent| {
            todo_cb.lock().unwrap().push(ev.tables.clone());
        },
    );

    let cl_cb = Arc::clone(&comment_or_local_events);
    let sub_cl = client.subscribe_tables(
        Some(BTreeSet::from([
            "taskComments".to_string(),
            "local_cache".to_string(),
        ])),
        move |ev: &TableChangeEvent| {
            cl_cb.lock().unwrap().push(ev.tables.clone());
        },
    );
    assert_eq!(client.table_subscription_count(), 3);

    let take = |buf: &Arc<Mutex<Vec<BTreeSet<String>>>>| -> Vec<BTreeSet<String>> {
        std::mem::take(&mut *buf.lock().unwrap())
    };

    // 1. Ready / SnapshotBegin / SnapshotChunk / Error / ResyncRequired -> NO fire!
    client.apply_frame(ready(&["slice:a", "slice:b"])).unwrap();
    client
        .apply_frame(ServerFrame::SnapshotBegin {
            slice: SliceId::new("slice:a"),
            cursor: 1,
            resumed: false,
        })
        .unwrap();
    client
        .apply_frame(ServerFrame::SnapshotChunk {
            slice: SliceId::new("slice:a"),
            table: "todoItems".into(),
            rows: vec![(
                "t1".into(),
                row(&[
                    ("task_title", json!("First")),
                    ("created_at", json!(1)),
                    ("is_done", json!(false)),
                ]),
            )],
        })
        .unwrap();
    client
        .apply_frame(ServerFrame::Error {
            code: "test".into(),
            message: "ignored".into(),
        })
        .unwrap();
    assert!(take(&all_events).is_empty());
    assert!(take(&todo_events).is_empty());
    assert!(take(&comment_or_local_events).is_empty());

    // 2. SnapshotEnd -> fires with local name `"todoItems"`; unrelated filter does NOT fire.
    client
        .apply_frame(ServerFrame::SnapshotEnd {
            slice: SliceId::new("slice:a"),
            cursor: 1,
            settled_request_ids: vec![],
        })
        .unwrap();
    assert_eq!(
        take(&all_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );
    assert_eq!(
        take(&todo_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );
    assert!(take(&comment_or_local_events).is_empty());

    // 3. Multi-table delta Tx (`todoItems` + `taskComments`):
    //    unfiltered gets both table names; filtered listeners get ONLY their intersections.
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![
                RowOp::Patch {
                    table: "todoItems".into(),
                    id: "t1".into(),
                    fields: row(&[("task_title", json!("Updated"))]),
                },
                RowOp::Upsert {
                    table: "taskComments".into(),
                    id: "c1".into(),
                    row: row(&[("todo_id", json!("t1")), ("body_text", json!("hi"))]),
                },
            ],
        }))
        .unwrap();
    assert_eq!(
        take(&all_events),
        vec![BTreeSet::from([
            "todoItems".to_string(),
            "taskComments".to_string(),
        ])]
    );
    assert_eq!(
        take(&todo_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );
    assert_eq!(
        take(&comment_or_local_events),
        vec![BTreeSet::from(["taskComments".to_string()])]
    );

    // 4. Stale cursor Tx (no-op) -> NO fire!
    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 2,
            tx_id: 2,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "todoItems".into(),
                id: "t1".into(),
            }],
        }))
        .unwrap();
    assert!(take(&all_events).is_empty());

    // 5. Optimistic mutate + unknown reject (no-op) + real reject -> fires on mutate & real reject only.
    client
        .mutate_optimistic(
            RequestId::new("req-1"),
            SliceId::new("slice:a"),
            vec![RowOp::Patch {
                table: "todoItems".into(),
                id: "t1".into(),
                fields: row(&[("taskTitle", json!("Opt"))]),
            }],
        )
        .unwrap();
    assert_eq!(
        take(&todo_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );
    assert!(take(&comment_or_local_events).is_empty());
    let _ = take(&all_events);

    client
        .reject_mutation(&RequestId::new("unknown-req"))
        .unwrap();
    assert!(take(&all_events).is_empty());

    client.reject_mutation(&RequestId::new("req-1")).unwrap();
    assert_eq!(
        take(&todo_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );
    let _ = take(&all_events);

    // 6. SliceRevoked -> fires with all local tables whose rows were evicted!
    client
        .apply_frames_batch(snapshot_frames(
            "slice:b",
            1,
            "taskComments",
            vec![(
                "c2",
                row(&[("todo_id", json!("t1")), ("body_text", json!("b-only"))]),
            )],
            vec![],
        ))
        .unwrap();
    let _ = take(&all_events);
    let _ = take(&comment_or_local_events);

    client
        .apply_frame(ServerFrame::SliceRevoked {
            slice: SliceId::new("slice:b"),
        })
        .unwrap();
    assert_eq!(
        take(&all_events),
        vec![BTreeSet::from(["taskComments".to_string()])]
    );
    assert_eq!(
        take(&comment_or_local_events),
        vec![BTreeSet::from(["taskComments".to_string()])]
    );
    assert!(take(&todo_events).is_empty());

    // 7. `execute_local` DDL/DML fires listeners; read-only `SELECT` does NOT fire.
    client
        .execute_local(
            "CREATE TABLE local_cache (k TEXT PRIMARY KEY, v TEXT)",
            &[],
        )
        .unwrap();
    let _ = take(&all_events);
    let _ = take(&comment_or_local_events);

    client
        .execute_local(
            "INSERT INTO local_cache (k, v) VALUES (?1, ?2)",
            &[json!("theme"), json!("dark")],
        )
        .unwrap();
    assert_eq!(
        take(&all_events),
        vec![BTreeSet::from(["local_cache".to_string()])]
    );
    assert_eq!(
        take(&comment_or_local_events),
        vec![BTreeSet::from(["local_cache".to_string()])]
    );
    assert!(take(&todo_events).is_empty());

    // Read-only SELECT via `execute_local` touches no tables -> NO fire!
    let sel = client
        .execute_local("SELECT * FROM local_cache WHERE k = ?1", &[json!("theme")])
        .unwrap();
    assert!(sel.touched_tables.is_empty());
    assert!(take(&all_events).is_empty());

    // 8. `unsubscribe_tables` stops further deliveries.
    assert!(client.unsubscribe_tables(sub_todo));
    assert!(!client.unsubscribe_tables(sub_todo));
    assert_eq!(client.table_subscription_count(), 2);

    client
        .apply_frame(ServerFrame::Tx(CommittedTx {
            slice: SliceId::new("slice:a"),
            cursor: 3,
            tx_id: 3,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "todoItems".into(),
                id: "t1".into(),
            }],
        }))
        .unwrap();
    assert!(take(&todo_events).is_empty());
    assert_eq!(
        take(&all_events),
        vec![BTreeSet::from(["todoItems".to_string()])]
    );

    assert!(client.unsubscribe_tables(sub_all));
    assert!(client.unsubscribe_tables(sub_cl));
    assert_eq!(client.table_subscription_count(), 0);
}

// ============================================================================
// 12. Explicit `evict_slice` (Multi-Slice Shared-Row Preservation & Reactivity)
// ============================================================================

#[test]
fn evict_slice_cleans_exclusive_rows_pending_and_metadata_while_preserving_shared_rows() {
    let store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    let slice_a = SliceId::new("slice:a");
    let slice_b = SliceId::new("slice:b");
    let slice_unknown = SliceId::new("slice:unknown");

    client.apply_frame(ready(&["slice:a", "slice:b"])).unwrap();

    let shared_task = row(&[
        ("title", json!("Shared Task")),
        ("counter", json!(10)),
        ("done", json!(false)),
        ("notes", Value::Null),
    ]);
    let only_a_task = row(&[
        ("title", json!("Only A Task")),
        ("counter", json!(1)),
        ("done", json!(false)),
        ("notes", Value::Null),
    ]);
    let only_b_task = row(&[
        ("title", json!("Only B Task")),
        ("counter", json!(2)),
        ("done", json!(false)),
        ("notes", Value::Null),
    ]);
    let only_a_comment = row(&[("task_id", json!("only-a")), ("body", json!("a-comment"))]);

    client
        .apply_frames_batch(vec![
            ServerFrame::SnapshotBegin {
                slice: slice_a.clone(),
                cursor: 5,
                resumed: false,
            },
            ServerFrame::SnapshotChunk {
                slice: slice_a.clone(),
                table: "tasks".into(),
                rows: vec![
                    ("shared-1".into(), shared_task.clone()),
                    ("only-a".into(), only_a_task.clone()),
                ],
            },
            ServerFrame::SnapshotChunk {
                slice: slice_a.clone(),
                table: "comments".into(),
                rows: vec![("c-a".into(), only_a_comment)],
            },
            ServerFrame::SnapshotEnd {
                slice: slice_a.clone(),
                cursor: 5,
                settled_request_ids: vec![],
            },
        ])
        .unwrap();

    client
        .apply_frames_batch(snapshot_frames(
            "slice:b",
            8,
            "tasks",
            vec![
                ("shared-1", shared_task.clone()),
                ("only-b", only_b_task.clone()),
            ],
            vec![],
        ))
        .unwrap();

    // Queue pending optimistic mutations on BOTH slices:
    // - `slice:a` patches `shared-1` (must roll back to base when `slice:a` is evicted!)
    // - `slice:b` patches `only-b` (must survive when `slice:a` is evicted!)
    client
        .mutate_optimistic(
            RequestId::new("req-a"),
            slice_a.clone(),
            vec![RowOp::Patch {
                table: "tasks".into(),
                id: "shared-1".into(),
                fields: row(&[("title", json!("Optimistic A"))]),
            }],
        )
        .unwrap();
    client
        .mutate_optimistic(
            RequestId::new("req-b"),
            slice_b.clone(),
            vec![RowOp::Patch {
                table: "tasks".into(),
                id: "only-b".into(),
                fields: row(&[("title", json!("Optimistic B"))]),
            }],
        )
        .unwrap();

    // Also mark `slice:a` in `_sync_needs_resync` to verify eviction clears it cleanly.
    client
        .apply_frame(ServerFrame::ResyncRequired {
            slice: slice_a.clone(),
        })
        .unwrap();

    // Register both a reactive SQL query and a `subscribe_tables` listener.
    let (_q_sub, rx) = client
        .subscribe(
            "SELECT id, title FROM tasks ORDER BY id ASC",
            vec![],
            None,
        )
        .unwrap();
    let initial = rx.try_recv().unwrap();
    assert_eq!(initial.len(), 3);
    assert_eq!(initial[2]["title"], json!("Optimistic A"));

    let table_events: Arc<Mutex<Vec<BTreeSet<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cb_events = Arc::clone(&table_events);
    client.subscribe_tables(None, move |ev: &TableChangeEvent| {
        cb_events.lock().unwrap().push(ev.tables.clone());
    });

    // Evicting an unknown slice is an idempotent no-op with zero notifications.
    let noop = client.evict_slice(&slice_unknown).unwrap();
    assert!(!noop.changed);
    assert!(noop.dirty_tables.is_empty());
    assert!(rx.try_recv().is_err());
    assert!(table_events.lock().unwrap().is_empty());

    // Evict `slice:a`:
    // - `only-a` task and `c-a` comment are deleted
    // - `shared-1` survives (owned by `slice:b`) with its base title `"Shared Task"` (pending `req-a` rolled back)
    // - `only-b` keeps its optimistic title `"Optimistic B"` (pending `req-b` preserved)
    // - reactive query & table listener both fire with exact dirty tables `{"comments", "tasks"}`
    let outcome = client.evict_slice(&slice_a).unwrap();
    assert!(outcome.changed);
    assert_eq!(
        outcome.dirty_tables,
        BTreeSet::from(["comments".to_string(), "tasks".to_string()])
    );
    assert_eq!(client.active_slices().unwrap(), vec![slice_b.clone()]);
    assert_eq!(client.cursor(&slice_a).unwrap(), None);
    assert_eq!(client.cursor(&slice_b).unwrap(), Some(8));
    assert_eq!(client.pending_count().unwrap(), 1);

    // Verify `_sync_needs_resync`, `_sync_cursors`, `_sync_slice_rows`, `_sync_active_slices` for `slice:a` are empty.
    let conn = client.store().connection();
    for sql in [
        "SELECT COUNT(*) FROM _sync_active_slices WHERE slice = 'slice:a'",
        "SELECT COUNT(*) FROM _sync_cursors WHERE slice = 'slice:a'",
        "SELECT COUNT(*) FROM _sync_needs_resync WHERE slice = 'slice:a'",
        "SELECT COUNT(*) FROM _sync_slice_rows WHERE slice = 'slice:a'",
        "SELECT COUNT(*) FROM _sync_pending WHERE slice = 'slice:a'",
    ] {
        let count: i64 = conn.query_row(sql, [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0, "expected 0 rows for `{sql}`");
    }

    // Reactive query emitted updated rows with `shared-1` restored to `"Shared Task"` and `only-b` still `"Optimistic B"`.
    let after_evict_a = rx.try_recv().unwrap();
    assert_eq!(after_evict_a.len(), 2);
    assert_eq!(after_evict_a[0]["id"], json!("only-b"));
    assert_eq!(after_evict_a[0]["title"], json!("Optimistic B"));
    assert_eq!(after_evict_a[1]["id"], json!("shared-1"));
    assert_eq!(after_evict_a[1]["title"], json!("Shared Task"));

    assert_eq!(
        std::mem::take(&mut *table_events.lock().unwrap()),
        vec![BTreeSet::from(["comments".to_string(), "tasks".to_string()])]
    );

    // Comments table is now completely empty.
    assert!(client
        .query_rows("SELECT id FROM comments", &[])
        .unwrap()
        .is_empty());

    // Now evict `slice:b`: `shared-1` and `only-b` have no remaining owners and disappear cleanly!
    let outcome_b = client.evict_slice(&slice_b).unwrap();
    assert!(outcome_b.changed);
    assert_eq!(
        outcome_b.dirty_tables,
        BTreeSet::from(["tasks".to_string()])
    );
    assert!(client.active_slices().unwrap().is_empty());
    assert_eq!(client.pending_count().unwrap(), 0);
    assert!(client.read_all_rows().unwrap().is_empty());
    assert_eq!(rx.try_recv().unwrap(), vec![]);
    assert_eq!(
        std::mem::take(&mut *table_events.lock().unwrap()),
        vec![BTreeSet::from(["tasks".to_string()])]
    );
    let backup_count: i64 = client
        .store()
        .connection()
        .query_row("SELECT COUNT(*) FROM _sync_base_backup", [], |r| r.get(0))
        .unwrap();
    assert_eq!(backup_count, 0);
}

#[test]
fn execute_local_dml_cache_invalidation_ddl_triggers_and_schema_updates() {
    let store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let mut client = ReactiveSqliteClient::new(store);

    client
        .execute_local_batch(
            "CREATE TABLE local_commands (
                id TEXT PRIMARY KEY NOT NULL,
                status TEXT NOT NULL
             );
             CREATE TABLE audit_log (
                cmd_id TEXT NOT NULL
             );",
        )
        .unwrap();

    let insert_sql = "INSERT INTO local_commands (id, status) VALUES (?1, ?2)";

    // 1. First execution validates via authorizer and populates validated_local_dml cache;
    //    second execution takes the cached prepare_cached fast path.
    let r1 = client
        .execute_local(insert_sql, &[json!("c1"), json!("queued")])
        .unwrap();
    assert_eq!(r1.rows_affected, 1);
    assert_eq!(
        r1.touched_tables,
        BTreeSet::from(["local_commands".to_string()])
    );

    let r2 = client
        .execute_local(insert_sql, &[json!("c2"), json!("queued")])
        .unwrap();
    assert_eq!(r2.rows_affected, 1);
    assert_eq!(
        r2.touched_tables,
        BTreeSet::from(["local_commands".to_string()])
    );

    // 2. Protected-table writes are ALWAYS rejected and never cached.
    for bad_sql in [
        "INSERT INTO tasks (id, title, counter) VALUES ('evil', 'x', 1)",
        "UPDATE TASKS SET title = 'hacked'",
        "DELETE FROM _sync_cursors",
    ] {
        for _ in 0..2 {
            let err = client.execute_local(bad_sql, &[]).unwrap_err();
            assert!(
                matches!(err, SqliteError::ProtectedTableWrite { .. }),
                "expected ProtectedTableWrite for `{bad_sql}`, got {err:?}"
            );
        }
    }

    // 3. DDL (`CREATE TRIGGER`) inside `execute_local_batch` invalidates the DML cache so
    //    re-executing the same `insert_sql` re-validates under the authorizer and observes
    //    both `local_commands` and `audit_log` in `touched_tables`.
    client
        .execute_local_batch(
            "CREATE TRIGGER trig_audit AFTER INSERT ON local_commands
             BEGIN
                 INSERT INTO audit_log (cmd_id) VALUES (NEW.id);
             END;",
        )
        .unwrap();

    let r3 = client
        .execute_local(insert_sql, &[json!("c3"), json!("done")])
        .unwrap();
    assert_eq!(r3.rows_affected, 1);
    assert_eq!(
        r3.touched_tables,
        BTreeSet::from(["audit_log".to_string(), "local_commands".to_string()])
    );

    // SQLite only authorizes trigger bodies when a DML statement on the trigger's table is
    // prepared. Creating a trigger on `local_commands` that writes to protected `tasks` MUST
    // invalidate `validated_local_dml` so re-executing the previously cached `insert_sql`
    // re-runs the authorizer and rejects it with `ProtectedTableWrite`!
    client.apply_frame(ready(&["slice:a"])).unwrap();
    client
        .apply_frames_batch(snapshot_frames(
            "slice:a",
            1,
            "tasks",
            vec![("t0", row(&[("title", json!("Keep Me")), ("counter", json!(1))]))],
            vec![],
        ))
        .unwrap();
    client
        .execute_local_batch(
            "CREATE TRIGGER trig_evil AFTER INSERT ON local_commands
             BEGIN
                 DELETE FROM tasks;
             END;",
        )
        .unwrap();
    let bad_insert = client
        .execute_local(insert_sql, &[json!("c-evil"), json!("boom")])
        .unwrap_err();
    assert!(
        matches!(
            bad_insert,
            SqliteError::ProtectedTableWrite {
                ref table,
                ref action,
            } if table == "tasks" && action == "DELETE"
        ),
        "expected ProtectedTableWrite on tasks DELETE via trigger, got {bad_insert:?}"
    );
    // Synced `tasks` row is untouched.
    assert_eq!(
        client.query_rows("SELECT id FROM tasks", &[]).unwrap().len(),
        1
    );
    client
        .execute_local("DROP TRIGGER trig_evil", &[])
        .unwrap();

    // 4. `DROP TABLE` via `execute_local_batch` invalidates cache and subsequent protected writes
    //    are still rejected.
    client
        .execute_local_batch("DROP TABLE local_commands;")
        .unwrap();
    assert!(client
        .execute_local(insert_sql, &[json!("c4"), json!("fail")])
        .is_err());
    assert!(matches!(
        client.execute_local("DELETE FROM tasks", &[]),
        Err(SqliteError::ProtectedTableWrite { .. })
    ));

    // 5. `apply_schema` rebuilds `ProtectedCatalog` and clears `validated_local_dml` so a
    //    newly-added synced table is immediately protected even if previously writable.
    client
        .execute_local("CREATE TABLE notes (id TEXT PRIMARY KEY NOT NULL, body TEXT)", &[])
        .unwrap();
    let note_insert = "INSERT INTO notes (id, body) VALUES (?1, ?2)";
    client
        .execute_local(note_insert, &[json!("n1"), json!("local note")])
        .unwrap();
    client
        .execute_local("DROP TABLE notes", &[])
        .unwrap();

    let mut expanded_schema = basic_schema();
    expanded_schema.tables.push(TableDef::new(
        "notes",
        vec![ColumnDef::new("body", ColumnType::Text, true)],
        vec![],
    ));
    client.apply_schema(expanded_schema).unwrap();

    let err = client
        .execute_local(note_insert, &[json!("n2"), json!("blocked")])
        .unwrap_err();
    assert!(matches!(err, SqliteError::ProtectedTableWrite { .. }));

    // 6. Direct callback subscription (`subscribe_with_callback`) emits initial + updates
    //    and prunes automatically when the callback returns `false`.
    let seen: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let _cb_id = client
        .subscribe_with_callback(
            "SELECT id FROM tasks ORDER BY id",
            vec![],
            None,
            move |rows| {
                let mut g = seen_cb.lock().unwrap();
                g.push(rows.len());
                // Stop after receiving initial (1) and first update (2).
                g.len() < 2
            },
        )
        .unwrap();
    assert_eq!(client.subscription_count(), 1);
    assert_eq!(*seen.lock().unwrap(), vec![1]);

    client
        .apply_frames_batch(snapshot_frames(
            "slice:a",
            2,
            "tasks",
            vec![
                ("t1", row(&[("title", json!("One")), ("counter", json!(1))])),
                ("t2", row(&[("title", json!("Two")), ("counter", json!(2))])),
            ],
            vec![],
        ))
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
    assert_eq!(
        client.subscription_count(),
        0,
        "callback returning false must prune subscription immediately"
    );
}

// ============================================================================
// 12. Stage 1 (v0.2.0): Diff Triggers on Synced Tables, query_raw,
//     execute_local_many, execute_unchecked, and Interactive Transactions
// ============================================================================

#[test]
fn diff_triggers_on_synced_tables_allowed_for_local_writes_and_denied_for_synced_writes() {
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();

    // Create local diff table `_ws_diff` and AFTER INSERT/UPDATE/DELETE triggers on synced `tasks`.
    store
        .execute_local_batch(
            "CREATE TABLE _ws_diff (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                op TEXT NOT NULL,
                row_id TEXT NOT NULL,
                title TEXT
             );
             CREATE TRIGGER diff_tasks_ins AFTER INSERT ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id, title) VALUES ('ins', NEW.id, NEW.title);
             END;
             CREATE TRIGGER diff_tasks_upd AFTER UPDATE ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id, title) VALUES ('upd', NEW.id, NEW.title);
             END;
             CREATE TRIGGER diff_tasks_del AFTER DELETE ON tasks
             BEGIN
                 INSERT INTO _ws_diff (op, row_id, title) VALUES ('del', OLD.id, OLD.title);
             END;",
        )
        .unwrap();

    // Apply sync snapshot & live delta transactions — diff triggers must fire automatically!
    store.apply_frame(ready(&["slice:a"])).unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "slice:a",
            1,
            "tasks",
            vec![("t1", row(&[("title", json!("Init")), ("counter", json!(1))]))],
            vec![],
        ))
        .unwrap();
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            tx_id: 2,
            slice: SliceId::new("slice:a"),
            cursor: 2,
            request_id: None,
            ops: vec![RowOp::Patch {
                table: "tasks".into(),
                id: "t1".into(),
                fields: row(&[("title", json!("Updated"))]),
            }],
        }))
        .unwrap();
    store
        .apply_frame(ServerFrame::Tx(CommittedTx {
            tx_id: 3,
            slice: SliceId::new("slice:a"),
            cursor: 3,
            request_id: None,
            ops: vec![RowOp::Delete {
                table: "tasks".into(),
                id: "t1".into(),
            }],
        }))
        .unwrap();

    let diffs = store
        .query_raw("SELECT op, row_id, title FROM _ws_diff ORDER BY seq ASC", &[])
        .unwrap();
    assert_eq!(diffs.column_names, vec!["op", "row_id", "title"]);
    assert_eq!(
        diffs.rows,
        vec![
            vec![json!("ins"), json!("t1"), json!("Init")],
            vec![json!("upd"), json!("t1"), json!("Updated")],
            vec![json!("del"), json!("t1"), json!("Updated")],
        ]
    );

    // Dropping user triggers on synced tables is allowed.
    store.execute_local("DROP TRIGGER diff_tasks_del", &[]).unwrap();

    // Creating a trigger on `tasks` whose body mutates `tasks` MUST still be denied!
    for evil_sql in [
        "CREATE TRIGGER bad_ins AFTER INSERT ON tasks BEGIN INSERT INTO tasks (id, title, counter) VALUES ('x', 'y', 1); END",
        "CREATE TRIGGER bad_upd AFTER INSERT ON tasks BEGIN UPDATE tasks SET title = 'hacked' WHERE id = NEW.id; END",
        "CREATE TRIGGER bad_del AFTER INSERT ON tasks BEGIN DELETE FROM tasks WHERE id = NEW.id; END",
        "CREATE TRIGGER bad_meta AFTER INSERT ON tasks BEGIN DELETE FROM _sync_cursors; END",
        "CREATE TRIGGER _sync_reserved AFTER INSERT ON tasks BEGIN INSERT INTO _ws_diff (op, row_id, title) VALUES ('x', NEW.id, NEW.title); END",
        "CREATE TRIGGER warpsync_reserved AFTER INSERT ON tasks BEGIN INSERT INTO _ws_diff (op, row_id, title) VALUES ('x', NEW.id, NEW.title); END",
        "CREATE TRIGGER on_internal AFTER INSERT ON _sync_cursors BEGIN INSERT INTO _ws_diff (op, row_id, title) VALUES ('x', '1', 'a'); END",
    ] {
        let err = store.execute_local(evil_sql, &[]).unwrap_err();
        assert!(
            matches!(err, SqliteError::ProtectedTableWrite { .. }),
            "expected ProtectedTableWrite for `{evil_sql}`, got {err:?}"
        );
    }

    // Verify none of the rejected triggers remained installed in sqlite_master.
    let remaining_bad = store
        .query_raw(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'bad_%'",
            &[],
        )
        .unwrap();
    assert!(
        remaining_bad.rows.is_empty(),
        "rejected triggers must be cleaned up: {:?}",
        remaining_bad.rows
    );
}

#[test]
fn query_raw_execute_local_many_execute_unchecked_and_interactive_tx() {
    let mut client = ReactiveSqliteClient::new(
        SqliteClientStore::open_in_memory(basic_schema()).unwrap(),
    );

    client
        .execute_local(
            "CREATE TABLE local_items (id TEXT PRIMARY KEY NOT NULL, score INTEGER NOT NULL, active BOOLEAN NOT NULL)",
            &[],
        )
        .unwrap();

    let table_events: Arc<Mutex<Vec<BTreeSet<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let ev_sink = Arc::clone(&table_events);
    client.subscribe_tables(None, move |ev| {
        ev_sink.lock().unwrap().push(ev.tables.clone());
    });

    // 1. execute_local_many (empty is a no-op; non-empty wraps in atomic tx when autocommit).
    let empty_res = client
        .execute_local_many("INSERT INTO local_items (id, score, active) VALUES (?1, ?2, ?3)", &[])
        .unwrap();
    assert_eq!(empty_res.rows_affected, 0);
    assert!(empty_res.touched_tables.is_empty());

    let many_res = client
        .execute_local_many(
            "INSERT INTO local_items (id, score, active) VALUES (?1, ?2, ?3)",
            &[
                vec![json!("a"), json!(10), json!(true)],
                vec![json!("b"), json!(20), json!(false)],
                vec![json!("c"), json!(30), json!(true)],
            ],
        )
        .unwrap();
    assert_eq!(many_res.rows_affected, 3);
    assert_eq!(
        many_res.touched_tables,
        BTreeSet::from(["local_items".to_string()])
    );
    assert_eq!(table_events.lock().unwrap().len(), 1);

    // Atomic rollback of execute_local_many when a later row violates PRIMARY KEY.
    let dup_err = client.execute_local_many(
        "INSERT INTO local_items (id, score, active) VALUES (?1, ?2, ?3)",
        &[
            vec![json!("d"), json!(40), json!(true)],
            vec![json!("a"), json!(99), json!(false)], // duplicate PK -> rolls back 'd' too!
        ],
    );
    assert!(dup_err.is_err());

    // query_raw returns positional columns & raw SQLite scalar JSON values (0/1 for booleans).
    let raw = client
        .query_raw(
            "SELECT id, score, active FROM local_items ORDER BY id ASC",
            &[],
        )
        .unwrap();
    assert_eq!(raw.column_names, vec!["id", "score", "active"]);
    assert_eq!(
        raw.rows,
        vec![
            vec![json!("a"), json!(10), json!(1)],
            vec![json!("b"), json!(20), json!(0)],
            vec![json!("c"), json!(30), json!(1)],
        ]
    );

    // execute_local_many still rejects writes to synced tables.
    let protected_err = client
        .execute_local_many(
            "INSERT INTO tasks (id, title, counter) VALUES (?1, ?2, ?3)",
            &[vec![json!("t1"), json!("nope"), json!(1)]],
        )
        .unwrap_err();
    assert!(matches!(protected_err, SqliteError::ProtectedTableWrite { .. }));

    // 2. execute_unchecked & execute_unchecked_many allow seeding synced tables and notify watchers!
    let (_sub_id, rx) = client
        .subscribe("SELECT id, title FROM tasks ORDER BY id", vec![], None)
        .unwrap();
    assert!(rx.try_recv().unwrap().is_empty());

    let u1 = client
        .execute_unchecked(
            "INSERT INTO tasks (id, title, counter) VALUES (?1, ?2, ?3)",
            &[json!("t1"), json!("Seeded 1"), json!(1)],
        )
        .unwrap();
    assert_eq!(u1.rows_affected, 1);
    assert_eq!(u1.touched_tables, BTreeSet::from(["tasks".to_string()]));
    let reactive_after_u1 = rx.try_recv().unwrap();
    assert_eq!(reactive_after_u1.len(), 1);
    assert_eq!(reactive_after_u1[0]["title"], json!("Seeded 1"));

    let u_many = client
        .execute_unchecked_many(
            "INSERT INTO tasks (id, title, counter) VALUES (?1, ?2, ?3)",
            &[
                vec![json!("t2"), json!("Seeded 2"), json!(2)],
                vec![json!("t3"), json!("Seeded 3"), json!(3)],
            ],
        )
        .unwrap();
    assert_eq!(u_many.rows_affected, 2);
    assert_eq!(u_many.touched_tables, BTreeSet::from(["tasks".to_string()]));
    let reactive_after_u_many = rx.try_recv().unwrap();
    assert_eq!(reactive_after_u_many.len(), 3);

    // 3. Interactive transactions: deferred notifications until commit_tx_and_notify, no nested BEGIN,
    //    apply_schema works inside an active tx, and rollback emits zero notifications!
    table_events.lock().unwrap().clear();
    assert!(!client.in_transaction());
    client.begin_immediate().unwrap();
    assert!(client.in_transaction());

    let w1 = client
        .execute_local(
            "INSERT INTO local_items (id, score, active) VALUES (?1, ?2, ?3)",
            &[json!("tx-rollback"), json!(1), json!(true)],
        )
        .unwrap();
    assert_eq!(w1.rows_affected, 1);
    assert!(
        table_events.lock().unwrap().is_empty(),
        "must not emit table notifications before commit"
    );
    client.rollback_tx().unwrap();
    assert!(!client.in_transaction());
    assert!(table_events.lock().unwrap().is_empty());
    assert_eq!(
        client
            .query_raw(
                "SELECT id FROM local_items WHERE id = 'tx-rollback'",
                &[],
            )
            .unwrap()
            .rows
            .len(),
        0
    );

    // Commit path + execute_local_many + apply_schema inside an active interactive tx!
    client.begin_immediate().unwrap();
    let mut touched = BTreeSet::new();
    let w2 = client
        .execute_local_many(
            "INSERT INTO local_items (id, score, active) VALUES (?1, ?2, ?3)",
            &[
                vec![json!("tx-1"), json!(100), json!(true)],
                vec![json!("tx-2"), json!(200), json!(false)],
            ],
        )
        .unwrap();
    touched.extend(w2.touched_tables);

    // apply_schema inside interactive tx uses SAVEPOINT instead of nested BEGIN IMMEDIATE.
    let mut expanded = basic_schema();
    expanded.tables[0]
        .columns
        .push(ColumnDef::new("extra_note", ColumnType::Text, true));
    let report = client.apply_schema(expanded).unwrap();
    assert_eq!(
        report.added_columns,
        vec![("tasks".to_string(), "extra_note".to_string())]
    );
    assert!(table_events.lock().unwrap().is_empty());

    client.commit_tx_and_notify(&touched).unwrap();
    assert!(!client.in_transaction());
    assert_eq!(table_events.lock().unwrap().len(), 1);
    assert_eq!(
        client
            .query_raw("SELECT COUNT(*) FROM local_items", &[])
            .unwrap()
            .rows,
        vec![vec![json!(5)]]
    );
}

#[test]
fn caught_up_moves_the_stored_cursor_forward_only() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("caught_up.sqlite");
    let slice = SliceId::new("workspace:ws1");
    let caught_up = |slice: &str, cursor: u64| ServerFrame::CaughtUp {
        slice: SliceId::new(slice),
        cursor,
    };
    {
        let mut store = SqliteClientStore::open(&path, basic_schema()).unwrap();
        store.apply_frame(ready(&["workspace:ws1"])).unwrap();

        // Without a snapshot there is nothing to resume from.
        store.apply_frame(caught_up("workspace:ws1", 5)).unwrap();
        assert_eq!(store.cursor(&slice).unwrap(), None);

        for frame in snapshot_frames("workspace:ws1", 10, "tasks", vec![], vec![]) {
            store.apply_frame(frame).unwrap();
        }
        store.apply_frame(caught_up("workspace:ws1", 900)).unwrap();
        store.apply_frame(caught_up("workspace:ws1", 850)).unwrap();
        store.apply_frame(caught_up("workspace:other", 900)).unwrap();
        assert_eq!(store.cursor(&slice).unwrap(), Some(900));
        assert_eq!(store.cursor(&SliceId::new("workspace:other")).unwrap(), None);
    }

    // The cursor is durable, so a slice quiet for days resumes after a restart.
    let store = SqliteClientStore::open(&path, basic_schema()).unwrap();
    let subs = store.build_subscriptions(std::slice::from_ref(&slice)).unwrap();
    assert_eq!(subs[0].cursor, Some(900));
}

fn begin(slice: &SliceId, cursor: u64, resumed: bool) -> ServerFrame {
    ServerFrame::SnapshotBegin {
        slice: slice.clone(),
        cursor,
        resumed,
    }
}

/// A chunk of one task per id, then the end of a part at `position`.
fn part(slice: &SliceId, ids: std::ops::Range<usize>, position: &str) -> [ServerFrame; 2] {
    [
        task_chunk(slice, ids),
        ServerFrame::SnapshotPart {
            slice: slice.clone(),
            position: position.into(),
        },
    ]
}

fn task_chunk(slice: &SliceId, ids: std::ops::Range<usize>) -> ServerFrame {
    ServerFrame::SnapshotChunk {
        slice: slice.clone(),
        table: "tasks".into(),
        rows: ids
            .map(|i| (format!("t{i}"), row(&[("title", json!("T")), ("counter", json!(i))])))
            .collect(),
    }
}

fn end(slice: &SliceId, cursor: u64) -> ServerFrame {
    ServerFrame::SnapshotEnd {
        slice: slice.clone(),
        cursor,
        settled_request_ids: vec![],
    }
}

fn count(store: &SqliteClientStore, table: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    let conn = store.connection();
    conn.query_row(&sql, [], |row| row.get(0)).unwrap()
}

#[test]
fn an_interrupted_snapshot_continues_after_a_restart() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("parts.sqlite");
    let slice = SliceId::new("workspace:ws1");
    let slices = std::slice::from_ref(&slice);
    {
        let mut store = SqliteClientStore::open(&path, basic_schema()).unwrap();
        store.apply_frame(ready(&["workspace:ws1"])).unwrap();
        store.apply_frame(begin(&slice, 7, false)).unwrap();
        for frame in part(&slice, 0..3000, "p1") {
            store.apply_frame(frame).unwrap();
        }
        // The connection drops in the middle of the second part.
        store.apply_frame(task_chunk(&slice, 3000..3010)).unwrap();
        assert_eq!(count(&store, "tasks"), 0, "nothing shows before the snapshot ends");
    }

    let mut store = SqliteClientStore::open(&path, basic_schema()).unwrap();
    let subs = store.build_subscriptions(slices).unwrap();
    assert_eq!(subs[0].cursor, None);
    assert_eq!(subs[0].snapshot_position.as_deref(), Some("p1"));

    store.apply_frame(begin(&slice, 7, true)).unwrap();
    for frame in part(&slice, 3000..6000, "p2") {
        store.apply_frame(frame).unwrap();
    }
    store.apply_frame(task_chunk(&slice, 6000..6100)).unwrap();
    let outcome = store.apply_frame(end(&slice, 7)).unwrap();
    assert!(outcome.dirty_tables.contains("tasks"));
    assert_eq!(count(&store, "tasks"), 6100);
    assert_eq!(count(&store, "_sync_slice_rows"), 6100);
    assert_eq!(count(&store, "_sync_partial_snapshots"), 0);
    assert_eq!(count(&store, "_sync_partial_snapshot_rows"), 0);

    let subs = store.build_subscriptions(slices).unwrap();
    assert_eq!(subs[0].cursor, Some(7));
    assert_eq!(subs[0].snapshot_position, None);
}

#[test]
fn a_snapshot_in_parts_replaces_the_rows_a_slice_had() {
    let slice = SliceId::new("workspace:ws1");
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    store.apply_frame(ready(&["workspace:ws1"])).unwrap();
    store.apply_frame(begin(&slice, 1, false)).unwrap();
    store.apply_frame(task_chunk(&slice, 0..20)).unwrap();
    store.apply_frame(end(&slice, 1)).unwrap();

    let resync = ServerFrame::ResyncRequired { slice: slice.clone() };
    store.apply_frame(resync).unwrap();
    store.apply_frame(begin(&slice, 9, false)).unwrap();
    for frame in part(&slice, 10..15, "p1") {
        store.apply_frame(frame).unwrap();
    }
    store.apply_frame(task_chunk(&slice, 15..30)).unwrap();
    assert_eq!(count(&store, "tasks"), 20, "the old rows stay until the new ones are complete");
    store.apply_frame(end(&slice, 9)).unwrap();
    assert_eq!(count(&store, "tasks"), 20);
    let conn = store.connection();
    let first: i64 = conn
        .query_row("SELECT MIN(counter) FROM tasks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(first, 10);
}

#[test]
fn saved_snapshot_parts_go_when_the_slice_starts_over_or_is_dropped() {
    let slice = SliceId::new("workspace:ws1");
    let resync = ServerFrame::ResyncRequired { slice: slice.clone() };
    let revoked = ServerFrame::SliceRevoked { slice: slice.clone() };
    for cleared_by in [begin(&slice, 8, false), resync, revoked, ready(&[])] {
        let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
        store.apply_frame(ready(&["workspace:ws1"])).unwrap();
        store.apply_frame(begin(&slice, 7, false)).unwrap();
        for frame in part(&slice, 0..10, "p1") {
            store.apply_frame(frame).unwrap();
        }
        assert_eq!(count(&store, "_sync_partial_snapshot_rows"), 1);
        store.apply_frame(cleared_by.clone()).unwrap();
        assert_eq!(count(&store, "_sync_partial_snapshots"), 0, "{cleared_by:?}");
        assert_eq!(count(&store, "_sync_partial_snapshot_rows"), 0, "{cleared_by:?}");
    }
}

#[test]
fn a_continued_snapshot_that_is_not_stored_fails_and_leads_to_a_whole_one() {
    let slice = SliceId::new("workspace:ws1");
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    store.apply_frame(ready(&["workspace:ws1"])).unwrap();
    store.apply_frame(begin(&slice, 7, false)).unwrap();
    for frame in part(&slice, 0..10, "p1") {
        store.apply_frame(frame).unwrap();
    }
    let err = store.apply_frame(begin(&slice, 8, true)).unwrap_err();
    assert!(matches!(err, SqliteError::SnapshotNotSaved(_)), "{err}");
    let subs = store.build_subscriptions(std::slice::from_ref(&slice)).unwrap();
    assert_eq!(subs[0].snapshot_position, None);
}

#[test]
fn a_patch_of_a_row_deleted_while_the_snapshot_was_read_is_skipped() {
    let slice = SliceId::new("workspace:ws1");
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    store.apply_frame(ready(&["workspace:ws1"])).unwrap();
    store.apply_frame(begin(&slice, 1, false)).unwrap();
    store.apply_frame(end(&slice, 1)).unwrap();
    let mut tx = |cursor: u64, op: RowOp| {
        let tx = CommittedTx {
            slice: slice.clone(),
            cursor,
            tx_id: cursor,
            request_id: None,
            ops: vec![op],
        };
        store.apply_frame(ServerFrame::Tx(tx)).unwrap();
    };
    tx(
        2,
        RowOp::Patch {
            table: "tasks".into(),
            id: "gone".into(),
            fields: row(&[("done", json!(true))]),
        },
    );
    tx(
        3,
        RowOp::Delete {
            table: "tasks".into(),
            id: "gone".into(),
        },
    );
    assert_eq!(count(&store, "tasks"), 0);
    assert_eq!(count(&store, "_sync_slice_rows"), 0);
    assert_eq!(store.cursor(&slice).unwrap(), Some(3));
}

#[test]
fn a_slice_catching_up_does_not_replace_rows_another_slice_has_newer() {
    let old = SliceId::new("space:old");
    let new = SliceId::new("space:new");
    let title = |store: &SqliteClientStore| -> String {
        let conn = store.connection();
        conn.query_row("SELECT title FROM tasks WHERE id = 't1'", [], |row| row.get(0))
            .unwrap()
    };
    let task = |title: &str| row(&[("title", json!(title)), ("counter", json!(1))]);
    let tx = |slice: &SliceId, cursor: u64, op: RowOp| {
        ServerFrame::Tx(CommittedTx {
            slice: slice.clone(),
            cursor,
            tx_id: cursor,
            request_id: None,
            ops: vec![op],
        })
    };
    let upsert = |title: &str| RowOp::Upsert {
        table: "tasks".into(),
        id: "t1".into(),
        row: task(title),
    };
    let delete = || RowOp::Delete {
        table: "tasks".into(),
        id: "t1".into(),
    };
    let chunk = ServerFrame::SnapshotChunk {
        slice: old.clone(),
        table: "tasks".into(),
        rows: vec![("t1".into(), task("before the move"))],
    };

    // The task moves from `old` to `new` at 10. `new` is up to date first, and `old` gets there
    // from a snapshot at 5 or from its changes.
    let snapshot = vec![begin(&old, 5, false), chunk, end(&old, 5)];
    let changes = vec![
        begin(&old, 1, false),
        end(&old, 1),
        tx(&old, 5, upsert("before the move")),
    ];
    for catching_up in [snapshot, changes] {
        let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
        store.apply_frame(ready(&["space:old", "space:new"])).unwrap();
        store.apply_frame(begin(&new, 9, false)).unwrap();
        store.apply_frame(end(&new, 9)).unwrap();
        store.apply_frame(tx(&new, 10, upsert("after the move"))).unwrap();
        for frame in catching_up {
            store.apply_frame(frame).unwrap();
            assert_eq!(title(&store), "after the move");
        }
        store.apply_frame(tx(&old, 11, delete())).unwrap();
        assert_eq!(title(&store), "after the move");
        store.apply_frame(tx(&new, 12, delete())).unwrap();
        assert_eq!(count(&store, "tasks"), 0);
    }
}

#[test]
fn apply_grants_is_additive_preserves_existing_slices_and_replays_pending() {
    let mut store = SqliteClientStore::open_in_memory(basic_schema()).unwrap();
    let s1 = SliceId::new("space:s1");
    let s2 = SliceId::new("space:s2");
    let s3 = SliceId::new("space:s3");

    store.apply_grants(vec![s1.clone(), s2.clone()]).unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "space:s1",
            10,
            "tasks",
            vec![("t1", row(&[("title", json!("Task 1")), ("counter", json!(1))]))],
            vec![],
        ))
        .unwrap();
    store
        .apply_frames_batch(snapshot_frames(
            "space:s2",
            20,
            "tasks",
            vec![("t2", row(&[("title", json!("Task 2")), ("counter", json!(2))]))],
            vec![],
        ))
        .unwrap();

    // Granting a strict subset is a no-op and preserves all other slices' rows and cursors.
    let noop = store.apply_grants(vec![s1.clone()]).unwrap();
    assert!(!noop.changed);
    assert!(noop.dirty_tables.is_empty());
    assert_eq!(store.cursor(&s1).unwrap(), Some(10));
    assert_eq!(store.cursor(&s2).unwrap(), Some(20));
    assert_eq!(count(&store, "tasks"), 2);

    // Queue an optimistic mutation for a not-yet-active slice `s3`, then activate `s3` additively.
    store
        .mutate_optimistic(
            RequestId::new("req-s3"),
            s3.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t3".into(),
                row: row(&[("title", json!("Pending Task 3")), ("counter", json!(3))]),
            }],
        )
        .unwrap();
    assert_eq!(count(&store, "tasks"), 2);

    let added = store.apply_grants(vec![s3.clone()]).unwrap();
    assert!(added.changed);
    assert!(added.dirty_tables.contains("tasks"));
    assert_eq!(store.cursor(&s1).unwrap(), Some(10));
    assert_eq!(store.cursor(&s2).unwrap(), Some(20));
    assert_eq!(count(&store, "tasks"), 3);
    assert_eq!(store.active_slices().unwrap().len(), 3);
}

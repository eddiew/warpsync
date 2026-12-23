//! The send queue: what the store records with each mutation and which one it hands out next.

use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;
use warpsync_protocol::{CommittedTx, RequestId, RowMap, RowOp, ServerFrame, SliceId};
use warpsync_sqlite::{ColumnDef, ColumnType, SchemaDef, SqliteClientStore, TableDef};

fn row(pairs: &[(&str, Value)]) -> RowMap {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

fn schema() -> SchemaDef {
    SchemaDef::new(vec![TableDef::new(
        "tasks",
        vec![
            ColumnDef::new("title", ColumnType::Text, false),
            ColumnDef::new("counter", ColumnType::Integer, false),
            ColumnDef::new("done", ColumnType::Boolean, true),
            ColumnDef::new("score", ColumnType::Real, true),
            ColumnDef::new("meta", ColumnType::Json, true),
        ],
        vec![],
    )])
}

fn task(title: &str, counter: i64) -> RowMap {
    row(&[
        ("title", json!(title)),
        ("counter", json!(counter)),
        ("done", json!(false)),
        ("score", json!(1.5)),
        ("meta", json!({"tags": ["a", "b"], "n": 1})),
    ])
}

/// Grants `slices` and loads `rows` into each of them at cursor 1.
fn sync(store: &mut SqliteClientStore, slices: &[(&str, Vec<(&str, RowMap)>)]) {
    store
        .apply_frame(ServerFrame::Ready {
            slices_granted: slices.iter().map(|(s, _)| SliceId::new(*s)).collect(),
            expires_at_ms: 9_999_999,
        })
        .unwrap();
    for (slice, rows) in slices {
        let frames = vec![
            ServerFrame::SnapshotBegin {
                slice: SliceId::new(*slice),
                cursor: 1,
                resumed: false,
            },
            ServerFrame::SnapshotChunk {
                slice: SliceId::new(*slice),
                table: "tasks".to_string(),
                rows: rows
                    .iter()
                    .map(|(id, r)| ((*id).to_string(), r.clone()))
                    .collect(),
            },
            ServerFrame::SnapshotEnd {
                slice: SliceId::new(*slice),
                cursor: 1,
                settled_request_ids: vec![],
            },
        ];
        for frame in frames {
            store.apply_frame(frame).unwrap();
        }
    }
}

fn patch(id: &str, fields: &[(&str, Value)]) -> RowOp {
    RowOp::Patch {
        table: "tasks".into(),
        id: id.into(),
        fields: row(fields),
    }
}

fn server_tx(slice: &str, cursor: u64, request_id: Option<&str>, ops: Vec<RowOp>) -> ServerFrame {
    ServerFrame::Tx(CommittedTx {
        slice: SliceId::new(slice),
        cursor,
        tx_id: cursor,
        request_id: request_id.map(RequestId::new),
        ops,
    })
}

fn slices(names: &[&str]) -> Vec<SliceId> {
    names.iter().map(|s| SliceId::new(*s)).collect()
}

#[test]
fn before_and_current_agree_until_the_server_row_changes() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    let synced = slices(&["ws:1"]);
    let edit = [
        ("title", json!("mine")),
        ("counter", json!(8)),
        ("done", json!(true)),
        ("score", json!(2.25)),
        ("meta", json!({"tags": [], "n": 2})),
    ];
    let seen = Some(vec![Some(task("base", 7))]);

    {
        let mut store = SqliteClientStore::open(&db_path, schema()).unwrap();
        sync(&mut store, &[("ws:1", vec![("t1", task("base", 7))])]);
        store
            .mutate(
                RequestId::new("r1"),
                SliceId::new("ws:1"),
                vec![patch("t1", &edit)],
                Some(json!({"kind": "rename", "to": "mine"})),
            )
            .unwrap();

        let out = store.next_sendable(&synced).unwrap().unwrap();
        assert_eq!(out.mutation.request_id, RequestId::new("r1"));
        assert_eq!(out.mutation.slice, SliceId::new("ws:1"));
        assert_eq!(
            out.mutation.payload,
            Some(json!({"kind": "rename", "to": "mine"}))
        );
        assert!(!out.mutation.acked);
        // Every column type reads back the same from the live row and from the backup.
        assert_eq!(out.mutation.before, seen);
        assert_eq!(out.current, seen);

        // Someone else renames the task before this edit is sent.
        store
            .apply_frame(server_tx(
                "ws:1",
                2,
                None,
                vec![patch("t1", &[("title", json!("theirs"))])],
            ))
            .unwrap();
        let out = store.next_sendable(&synced).unwrap().unwrap();
        assert_eq!(out.mutation.before, seen);
        assert_eq!(out.current, Some(vec![Some(task("theirs", 7))]));
        // The user still sees their own edit on top.
        let visible = store
            .query_rows("SELECT title, counter FROM tasks", &[])
            .unwrap();
        assert_eq!(visible[0]["title"], json!("mine"));
        assert_eq!(visible[0]["counter"], json!(8));
    }

    // All of it survives a restart, when backups are read from disk instead of memory.
    let store = SqliteClientStore::open(&db_path, schema()).unwrap();
    let out = store.next_sendable(&synced).unwrap().unwrap();
    assert_eq!(
        out.mutation.payload,
        Some(json!({"kind": "rename", "to": "mine"}))
    );
    assert_eq!(out.mutation.before, seen);
    assert_eq!(out.current, Some(vec![Some(task("theirs", 7))]));
}

#[test]
fn before_keeps_only_the_fields_an_op_changes() {
    let dir = TempDir::new().unwrap();
    let mut store =
        SqliteClientStore::open(dir.path().join("client.sqlite"), schema()).unwrap();
    sync(
        &mut store,
        &[(
            "ws:1",
            vec![("t1", task("one", 1)), ("t2", task("two", 2))],
        )],
    );
    store
        .mutate(
            RequestId::new("r1"),
            SliceId::new("ws:1"),
            vec![
                patch("t1", &[("title", json!("renamed"))]),
                RowOp::Upsert {
                    table: "tasks".into(),
                    id: "t3".into(),
                    row: task("three", 3),
                },
                RowOp::Delete {
                    table: "tasks".into(),
                    id: "t2".into(),
                },
            ],
            None,
        )
        .unwrap();

    let out = store.next_sendable(&slices(&["ws:1"])).unwrap().unwrap();
    let before = out.mutation.before.clone().unwrap();
    assert_eq!(before[0], Some(row(&[("title", json!("one"))])));
    // The inserted row did not exist.
    assert_eq!(before[1], None);
    // A delete replaces the whole row, so all of it is kept.
    let deleted = before[2].clone().unwrap();
    assert_eq!(deleted["title"], json!("two"));
    assert_eq!(deleted["counter"], json!(2));
    assert_eq!(out.current, out.mutation.before);
    assert_eq!(out.mutation.payload, None);
}

#[test]
fn next_sendable_goes_in_order_and_skips_what_cannot_be_sent() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    let both = slices(&["ws:1", "ws:2"]);

    {
        let mut store = SqliteClientStore::open(&db_path, schema()).unwrap();
        sync(
            &mut store,
            &[
                ("ws:1", vec![("t1", task("one", 1))]),
                ("ws:2", vec![("t2", task("two", 2))]),
            ],
        );
        for (rid, slice, op) in [
            ("m1", "ws:1", patch("t1", &[("title", json!("first"))])),
            ("m2", "ws:2", patch("t2", &[("title", json!("second"))])),
            ("m3", "ws:1", patch("t1", &[("title", json!("third"))])),
            // Made for a slice this client has not been granted.
            ("m4", "ws:9", patch("t9", &[("title", json!("fourth"))])),
        ] {
            store
                .mutate(RequestId::new(rid), SliceId::new(slice), vec![op], None)
                .unwrap();
        }

        let listed = store.pending_mutations();
        let ids: Vec<&str> = listed.iter().map(|m| m.request_id.0.as_str()).collect();
        assert_eq!(ids, ["m1", "m2", "m3", "m4"]);
        assert!(listed.iter().all(|m| !m.acked));
        assert_eq!(listed[3].before, None);

        let next = |store: &SqliteClientStore, synced: &[SliceId]| {
            store
                .next_sendable(synced)
                .unwrap()
                .map(|out| (out.mutation.request_id.0.clone(), out.current))
        };

        // Nothing is caught up, so nothing goes out.
        assert_eq!(next(&store, &[]), None);
        // A slice that is behind does not hold back another.
        assert_eq!(
            next(&store, &slices(&["ws:2"])).map(|(rid, _)| rid),
            Some("m2".to_string())
        );
        // A slice the client does not hold is never sendable, whatever the caller says.
        assert_eq!(next(&store, &slices(&["ws:9"])), None);
        assert_eq!(
            next(&store, &both).map(|(rid, _)| rid),
            Some("m1".to_string())
        );

        assert!(store.ack_mutation(&RequestId::new("m1")).unwrap());
        assert!(!store.ack_mutation(&RequestId::new("nope")).unwrap());
        assert_eq!(
            next(&store, &both).map(|(rid, _)| rid),
            Some("m2".to_string())
        );
        assert!(store.ack_mutation(&RequestId::new("m2")).unwrap());

        // m3 edits the row m1 edited. Until m1 settles the server's copy is not known.
        assert_eq!(next(&store, &both), Some(("m3".to_string(), None)));
        // Acknowledged mutations stay pending, and visible, until the server's echo arrives.
        assert_eq!(store.pending_count().unwrap(), 4);
    }

    // Acknowledgements survive a restart, so nothing is sent twice.
    let mut store = SqliteClientStore::open(&db_path, schema()).unwrap();
    let acked: Vec<bool> = store.pending_mutations().iter().map(|m| m.acked).collect();
    assert_eq!(acked, [true, true, false, false]);

    // m1 settles. Now the server's copy of the row is known again.
    store
        .apply_frame(server_tx(
            "ws:1",
            2,
            Some("m1"),
            vec![patch("t1", &[("title", json!("first"))])],
        ))
        .unwrap();
    let out = store.next_sendable(&both).unwrap().unwrap();
    assert_eq!(out.mutation.request_id, RequestId::new("m3"));
    assert_eq!(
        out.current,
        Some(vec![Some(row(&[("title", json!("first"))]))])
    );
    // What the user saw when they made m3 was m1's value.
    assert_eq!(out.mutation.before, out.current);

    // A rejected mutation leaves the queue.
    store.reject_mutation(&RequestId::new("m3")).unwrap();
    assert_eq!(store.next_sendable(&both).unwrap(), None);
    let left: Vec<String> = store
        .pending_mutations()
        .into_iter()
        .map(|m| m.request_id.0)
        .collect();
    assert_eq!(left, ["m2", "m4"]);
}

#[test]
fn pending_table_from_an_older_build_is_upgraded_in_place() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("client.sqlite");
    {
        let mut store = SqliteClientStore::open(&db_path, schema()).unwrap();
        sync(&mut store, &[("ws:1", vec![("t1", task("one", 1))])]);
    }
    {
        // Put the table back the way older builds made it, with one queued mutation.
        let conn = Connection::open(&db_path).unwrap();
        let ops = serde_json::to_string(&vec![patch("t1", &[("title", json!("old"))])]).unwrap();
        conn.execute_batch(
            "DROP TABLE _sync_pending;
             CREATE TABLE _sync_pending (
                 seq INTEGER PRIMARY KEY AUTOINCREMENT,
                 request_id TEXT UNIQUE NOT NULL,
                 slice TEXT NOT NULL,
                 ops_json TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO _sync_pending (request_id, slice, ops_json, created_at)
             VALUES ('old-1', 'ws:1', ?1, 42)",
            [&ops],
        )
        .unwrap();
    }

    let mut store = SqliteClientStore::open(&db_path, schema()).unwrap();
    let listed = store.pending_mutations();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].request_id, RequestId::new("old-1"));
    assert_eq!(listed[0].created_at_ms, 42);
    assert_eq!(listed[0].payload, None);
    assert_eq!(listed[0].before, None);
    assert!(!listed[0].acked);

    store
        .mutate(
            RequestId::new("new-1"),
            SliceId::new("ws:1"),
            vec![patch("t1", &[("counter", json!(5))])],
            Some(json!("payload")),
        )
        .unwrap();
    assert!(store.ack_mutation(&RequestId::new("old-1")).unwrap());
    let out = store.next_sendable(&slices(&["ws:1"])).unwrap().unwrap();
    assert_eq!(out.mutation.request_id, RequestId::new("new-1"));
    assert_eq!(out.mutation.payload, Some(json!("payload")));
}

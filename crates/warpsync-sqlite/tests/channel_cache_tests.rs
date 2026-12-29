use tempfile::TempDir;
use warpsync_sqlite::rusqlite::Connection;
use warpsync_sqlite::{
    validate_schema, ChannelCacheEntry, ChannelCacheRecord, ChannelCacheVersion, ColumnDef,
    ColumnType, SchemaDef, SqliteClientStore, SyncedChannelCacheWrite, TableDef,
    DEFAULT_CHANNEL_CACHE_MAX_BYTES,
};

fn simple_schema() -> SchemaDef {
    SchemaDef::new(vec![TableDef::new(
        "items",
        vec![ColumnDef::new("name", ColumnType::Text, false)],
        vec![],
    )])
}

#[test]
fn round_trip_and_persistence_across_reopen() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("channel_cache.sqlite");

    let binary_payload: Vec<u8> = vec![0x00, 0x01, 0xff, 0xfe, 0x42, 0x00, 0xab, 0xcd];
    {
        let store = SqliteClientStore::open(&db_path, simple_schema()).unwrap();
        assert_eq!(
            store.channel_cache_max_bytes(),
            DEFAULT_CHANNEL_CACHE_MAX_BYTES
        );
        assert_eq!(store.read_channel_cache("doc:1").unwrap(), None);

        store
            .write_channel_cache("doc:1", "gen-1", &binary_payload)
            .unwrap();
        store.write_channel_cache("doc:empty", "gen-0", &[]).unwrap();

        assert_eq!(
            store.read_channel_cache("doc:1").unwrap(),
            Some(ChannelCacheEntry {
                generation: "gen-1".to_string(),
                state: binary_payload.clone(),
            })
        );
        assert_eq!(
            store.read_channel_cache("doc:empty").unwrap(),
            Some(ChannelCacheEntry {
                generation: "gen-0".to_string(),
                state: Vec::new(),
            })
        );
    }

    // Reopen from disk and verify entries survived intact.
    let reopened = SqliteClientStore::open(&db_path, simple_schema()).unwrap();
    assert_eq!(
        reopened.read_channel_cache("doc:1").unwrap(),
        Some(ChannelCacheEntry {
            generation: "gen-1".to_string(),
            state: binary_payload,
        })
    );
    assert_eq!(
        reopened.read_channel_cache("doc:empty").unwrap(),
        Some(ChannelCacheEntry {
            generation: "gen-0".to_string(),
            state: Vec::new(),
        })
    );
}

#[test]
fn generation_overwrite_replaces_state_and_generation() {
    let store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store
        .write_channel_cache("doc:1", "gen-1", b"old-payload")
        .unwrap();
    store
        .write_channel_cache("doc:1", "gen-2", b"new-longer-payload")
        .unwrap();

    assert_eq!(
        store.read_channel_cache("doc:1").unwrap(),
        Some(ChannelCacheEntry {
            generation: "gen-2".to_string(),
            state: b"new-longer-payload".to_vec(),
        })
    );

    let count: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM __warpsync_channel_cache", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn lru_eviction_order_respects_read_touch() {
    let mut store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store.set_channel_cache_max_bytes(200);

    let payload_a = vec![b'a'; 80];
    let payload_b = vec![b'b'; 80];
    let payload_c = vec![b'c'; 80];
    let payload_d = vec![b'd'; 130];

    store.write_channel_cache("ch:a", "g1", &payload_a).unwrap();
    store.write_channel_cache("ch:b", "g1", &payload_b).unwrap();

    // Touch ch:a via read so ch:b becomes the least-recently-used entry.
    let read_a = store.read_channel_cache("ch:a").unwrap().unwrap();
    assert_eq!(read_a.state, payload_a);

    // Writing ch:c (80 bytes) pushes total to 240 > 200 -> must evict ch:b, keeping ch:a & ch:c.
    store.write_channel_cache("ch:c", "g1", &payload_c).unwrap();
    assert!(store.read_channel_cache("ch:b").unwrap().is_none());
    assert!(store.read_channel_cache("ch:a").unwrap().is_some());
    assert!(store.read_channel_cache("ch:c").unwrap().is_some());

    // Now ch:a was read before ch:c, so ch:a is older than ch:c.
    // Writing ch:d (130 bytes) requires evicting BOTH ch:a (80) and ch:c (80) since 80+130=210 > 200.
    store.write_channel_cache("ch:d", "g2", &payload_d).unwrap();
    assert!(store.read_channel_cache("ch:a").unwrap().is_none());
    assert!(store.read_channel_cache("ch:c").unwrap().is_none());
    assert_eq!(
        store.read_channel_cache("ch:d").unwrap(),
        Some(ChannelCacheEntry {
            generation: "g2".to_string(),
            state: payload_d,
        })
    );
}

#[test]
fn oversized_entry_rejected_and_cleans_self_without_wiping_cache() {
    let mut store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store.set_channel_cache_max_bytes(100);

    store
        .write_channel_cache("ch:keep", "g1", &[1u8; 40])
        .unwrap();
    store
        .write_channel_cache("ch:big", "g1", &[2u8; 40])
        .unwrap();

    // Writing an oversized payload for ch:big (> 100 bytes) deletes its stale entry
    // without disturbing ch:keep.
    store
        .write_channel_cache("ch:big", "g2", &[3u8; 101])
        .unwrap();

    assert!(store.read_channel_cache("ch:big").unwrap().is_none());
    assert_eq!(
        store.read_channel_cache("ch:keep").unwrap(),
        Some(ChannelCacheEntry {
            generation: "g1".to_string(),
            state: vec![1u8; 40],
        })
    );

    // Writing a brand-new oversized channel also leaves ch:keep intact.
    store
        .write_channel_cache("ch:too-large", "g1", &[4u8; 200])
        .unwrap();
    assert!(store.read_channel_cache("ch:too-large").unwrap().is_none());
    assert!(store.read_channel_cache("ch:keep").unwrap().is_some());
}

#[test]
fn zero_budget_disables_writes_and_evicts_all() {
    let mut store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store
        .write_channel_cache("ch:1", "g1", b"alpha")
        .unwrap();
    store.write_channel_cache("ch:2", "g1", b"beta").unwrap();

    store.set_channel_cache_max_bytes(0);
    assert!(store.read_channel_cache("ch:1").unwrap().is_none());

    // Any write under max_bytes == 0 evicts all existing rows and stores nothing.
    store
        .write_channel_cache("ch:3", "g1", b"gamma")
        .unwrap();
    let count: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM __warpsync_channel_cache", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);

    // Re-enabling budget shows nothing was left behind.
    store.set_channel_cache_max_bytes(1024);
    assert!(store.read_channel_cache("ch:1").unwrap().is_none());
    assert!(store.read_channel_cache("ch:2").unwrap().is_none());
    assert!(store.read_channel_cache("ch:3").unwrap().is_none());
}

#[test]
fn remove_and_clear_channel_cache() {
    let store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store.write_channel_cache("ch:1", "g1", b"one").unwrap();
    store.write_channel_cache("ch:2", "g1", b"two").unwrap();
    store.write_channel_cache("ch:3", "g1", b"three").unwrap();

    store.remove_channel_cache("ch:2").unwrap();
    store.remove_channel_cache("ch:nonexistent").unwrap();
    assert!(store.read_channel_cache("ch:2").unwrap().is_none());
    assert!(store.read_channel_cache("ch:1").unwrap().is_some());
    assert!(store.read_channel_cache("ch:3").unwrap().is_some());

    store.clear_channel_cache().unwrap();
    assert!(store.read_channel_cache("ch:1").unwrap().is_none());
    assert!(store.read_channel_cache("ch:3").unwrap().is_none());
}

#[test]
fn internal_channel_cache_table_is_protected_from_local_sql_and_schema() {
    let mut store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store.write_channel_cache("ch:1", "g1", b"secret").unwrap();

    // execute_local must reject writes/drops against __warpsync_channel_cache and __warpsync_channel_slices.
    assert!(store
        .execute_local("DELETE FROM __warpsync_channel_cache", &[])
        .is_err());
    assert!(store
        .execute_local("DROP TABLE __warpsync_channel_cache", &[])
        .is_err());
    assert!(store
        .execute_local("DELETE FROM __warpsync_channel_slices", &[])
        .is_err());
    assert!(store
        .execute_local("DROP TABLE __warpsync_channel_slices", &[])
        .is_err());

    // validate_schema rejects user tables using the reserved __warpsync_ prefix.
    let bad_schema = SchemaDef::new(vec![TableDef::new(
        "__warpsync_custom",
        vec![ColumnDef::new("v", ColumnType::Text, false)],
        vec![],
    )]);
    assert!(validate_schema(&bad_schema).is_err());
}

#[test]
fn channel_cache_uses_covering_index_blob_last_and_secure_delete_fast() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("plan_check.sqlite");
    let store = SqliteClientStore::open(&db_path, simple_schema()).unwrap();

    // Verify PRAGMA secure_delete = FAST (SQLite returns 2 for FAST).
    let secure_delete: i64 = store
        .connection()
        .query_row("PRAGMA secure_delete", [], |r| r.get(0))
        .unwrap();
    assert_eq!(secure_delete, 2, "expected PRAGMA secure_delete = FAST (2)");

    // Verify column order places `state` BLOB last.
    let col_names: Vec<String> = {
        let mut stmt = store
            .connection()
            .prepare("PRAGMA table_info('__warpsync_channel_cache')")
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        col_names,
        vec!["channel", "generation", "seq", "bytes", "used_at", "state"]
    );

    // Verify SUM(bytes) uses idx_warpsync_channel_cache_used_at as a covering index.
    let sum_plan: Vec<String> = {
        let mut stmt = store
            .connection()
            .prepare("EXPLAIN QUERY PLAN SELECT COALESCE(SUM(bytes), 0) FROM __warpsync_channel_cache")
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert!(
        sum_plan.iter().any(|detail| {
            detail.contains("COVERING INDEX") && detail.contains("idx_warpsync_channel_cache_used_at")
        }),
        "expected SUM(bytes) to use covering index, got plan: {sum_plan:?}"
    );

    // Verify eviction query uses idx_warpsync_channel_cache_used_at as a covering index with no temp sort.
    let evict_plan: Vec<String> = {
        let mut stmt = store
            .connection()
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT channel, bytes FROM __warpsync_channel_cache
                 WHERE channel != ?1
                 ORDER BY used_at ASC, channel ASC",
            )
            .unwrap();
        stmt.query_map(["doc:keep"], |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert!(
        evict_plan.iter().any(|detail| {
            detail.contains("COVERING INDEX") && detail.contains("idx_warpsync_channel_cache_used_at")
        }),
        "expected eviction scan to use covering index, got plan: {evict_plan:?}"
    );
    assert!(
        !evict_plan.iter().any(|detail| detail.contains("TEMP B-TREE")),
        "expected eviction scan to avoid TEMP B-TREE sort, got plan: {evict_plan:?}"
    );

    // Verify remove_channels_for_slice query uses covering index idx_warpsync_channel_slices_slice_channel without TEMP B-TREE.
    let slice_plan: Vec<String> = {
        let mut stmt = store
            .connection()
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT channel FROM __warpsync_channel_slices
                 WHERE slice = ?1
                 ORDER BY channel ASC",
            )
            .unwrap();
        stmt.query_map(["space:s1"], |r| r.get::<_, String>(3))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert!(
        slice_plan.iter().any(|detail| {
            detail.contains("COVERING INDEX")
                && detail.contains("idx_warpsync_channel_slices_slice_channel")
        }),
        "expected channel_slices lookup to use covering index, got plan: {slice_plan:?}"
    );
    assert!(
        !slice_plan.iter().any(|detail| detail.contains("TEMP B-TREE")),
        "expected channel_slices lookup to avoid TEMP B-TREE sort, got plan: {slice_plan:?}"
    );
}

#[test]
fn migrates_v070_channel_cache_schema_in_place() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("legacy_v070.sqlite");

    // Simulate a v0.7.0 SQLite DB without `seq` column or `__warpsync_channel_slices`.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE __warpsync_channel_cache (
                channel TEXT PRIMARY KEY,
                generation TEXT NOT NULL,
                bytes INTEGER NOT NULL,
                used_at INTEGER NOT NULL,
                state BLOB NOT NULL
             );
             INSERT INTO __warpsync_channel_cache (channel, generation, bytes, used_at, state)
             VALUES ('doc:legacy', 'gen-old', 5, 1000, X'68656C6C6F');",
        )
        .unwrap();
    }

    let store = SqliteClientStore::open(&db_path, simple_schema()).unwrap();
    let rec = store
        .read_channel_cache_record("doc:legacy")
        .unwrap()
        .expect("legacy entry should survive migration");
    assert_eq!(
        rec,
        ChannelCacheRecord {
            generation: "gen-old".into(),
            seq: 0,
            used_at: 1000,
            state: b"hello".to_vec(),
        }
    );

    // Tagging and removing by slice works cleanly after migration.
    store.tag_channel_slice("doc:legacy", "space:s1").unwrap();
    let removed = store.remove_channels_for_slice("space:s1").unwrap();
    assert_eq!(removed, vec!["doc:legacy".to_string()]);
    assert!(store.read_channel_cache_record("doc:legacy").unwrap().is_none());
}

#[test]
fn write_channel_cache_preserves_seq_and_slice_ownership_unless_generation_changes() {
    let store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    assert!(store
        .write_synced_channel_cache("doc:1", Some("space:s1"), "gen-1", 42, b"initial")
        .unwrap());

    // Live JS flush with the same generation preserves seq = 42 and slice tag.
    store
        .write_channel_cache("doc:1", "gen-1", b"edited-offline")
        .unwrap();
    let rec1 = store.read_channel_cache_record("doc:1").unwrap().unwrap();
    assert_eq!(rec1.generation, "gen-1");
    assert_eq!(rec1.seq, 42);
    assert_eq!(rec1.state, b"edited-offline");

    // Live JS flush with a NEW generation resets seq to 0 while keeping slice ownership.
    store
        .write_channel_cache("doc:1", "gen-2", b"recreated")
        .unwrap();
    let rec2 = store.read_channel_cache_record("doc:1").unwrap().unwrap();
    assert_eq!(rec2.generation, "gen-2");
    assert_eq!(rec2.seq, 0);
    assert_eq!(rec2.state, b"recreated");
    assert!(rec2.used_at > rec1.used_at);

    // Checked write with stale expected_used_at returns Conflict without clobbering.
    assert_eq!(
        store
            .write_synced_channel_cache_checked(
                "doc:1",
                Some("space:s1"),
                "gen-2",
                99,
                b"stale-overwrite",
                Some(Some(rec1.used_at)),
            )
            .unwrap(),
        SyncedChannelCacheWrite::Conflict
    );
    assert_eq!(
        store.read_channel_cache_record("doc:1").unwrap().unwrap().state,
        b"recreated"
    );

    // Checked write with matching expected_used_at succeeds.
    assert_eq!(
        store
            .write_synced_channel_cache_checked(
                "doc:1",
                Some("space:s1"),
                "gen-2",
                99,
                b"fresh-merged",
                Some(Some(rec2.used_at)),
            )
            .unwrap(),
        SyncedChannelCacheWrite::Written
    );
    assert_eq!(
        store.read_channel_cache_record("doc:1").unwrap().unwrap().state,
        b"fresh-merged"
    );

    // Slice ownership is still intact so revoking space:s1 removes doc:1.
    let removed = store.remove_channels_for_slice("space:s1").unwrap();
    assert_eq!(removed, vec!["doc:1".to_string()]);
    assert!(store.read_channel_cache("doc:1").unwrap().is_none());
}

#[test]
fn multi_slice_ownership_partial_revocation_and_versions() {
    let store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    assert!(store
        .write_synced_channel_cache("doc:shared", Some("space:a"), "g1", 10, b"shared-body")
        .unwrap());
    store.tag_channel_slice("doc:shared", "space:b").unwrap();
    // Idempotent re-tag.
    store.tag_channel_slice("doc:shared", "space:b").unwrap();
    // Tagging a non-existent channel creates no orphan slice row.
    store.tag_channel_slice("doc:missing", "space:a").unwrap();

    assert!(store
        .write_synced_channel_cache("doc:only-a", Some("space:a"), "g2", 5, b"only-a")
        .unwrap());
    assert!(store
        .write_synced_channel_cache("doc:only-b", Some("space:b"), "g3", 7, b"only-b")
        .unwrap());

    let versions = store
        .channel_cache_versions(&[
            "doc:shared".into(),
            "doc:only-a".into(),
            "doc:missing".into(),
        ])
        .unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(
        versions.get("doc:shared"),
        Some(&ChannelCacheVersion {
            generation: "g1".into(),
            seq: 10,
            bytes: 11,
        })
    );
    assert_eq!(
        versions.get("doc:only-a"),
        Some(&ChannelCacheVersion {
            generation: "g2".into(),
            seq: 5,
            bytes: 6,
        })
    );

    // Revoking space:a deletes doc:only-a, preserves doc:shared (still owned by space:b).
    let removed_a = store.remove_channels_for_slice("space:a").unwrap();
    assert_eq!(removed_a, vec!["doc:only-a".to_string()]);
    assert!(store.read_channel_cache("doc:only-a").unwrap().is_none());
    assert!(store.read_channel_cache("doc:shared").unwrap().is_some());
    assert!(store.read_channel_cache("doc:only-b").unwrap().is_some());

    // Revoking space:b now deletes both doc:only-b and doc:shared.
    let removed_b = store.remove_channels_for_slice("space:b").unwrap();
    assert_eq!(
        removed_b,
        vec!["doc:only-b".to_string(), "doc:shared".to_string()]
    );
    assert!(store.read_channel_cache("doc:shared").unwrap().is_none());
    assert!(store.read_channel_cache("doc:only-b").unwrap().is_none());
}

#[test]
fn lru_eviction_and_delete_clean_up_channel_slices() {
    let mut store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    store.set_channel_cache_max_bytes(100);

    assert!(store
        .write_synced_channel_cache("doc:a", Some("space:1"), "g1", 1, &[b'a'; 60])
        .unwrap());
    // Oversized synced write returns false and leaves doc:a intact.
    assert!(!store
        .write_synced_channel_cache("doc:huge", Some("space:1"), "g1", 1, &[b'h'; 101])
        .unwrap());
    assert!(store.read_channel_cache("doc:a").unwrap().is_some());

    // Writing doc:b (60 bytes) evicts doc:a and must clean up __warpsync_channel_slices for doc:a.
    assert!(store
        .write_synced_channel_cache("doc:b", Some("space:1"), "g2", 2, &[b'b'; 60])
        .unwrap());
    assert!(store.read_channel_cache("doc:a").unwrap().is_none());
    let orphan_count: i64 = store
        .connection()
        .query_row(
            "SELECT COUNT(*) FROM __warpsync_channel_slices WHERE channel = 'doc:a'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(orphan_count, 0);

    // remove_channel_cache also cleans up __warpsync_channel_slices.
    store.remove_channel_cache("doc:b").unwrap();
    let remaining_slices: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM __warpsync_channel_slices", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(remaining_slices, 0);

    // clear_channel_cache also cleans up __warpsync_channel_slices.
    assert!(store
        .write_synced_channel_cache("doc:c", Some("space:2"), "g3", 3, &[b'c'; 20])
        .unwrap());
    store.clear_channel_cache().unwrap();
    let remaining_slices: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM __warpsync_channel_slices", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(remaining_slices, 0);
}

#[test]
fn prepare_channel_sync_digests_zero_writes_steady_state_and_batch_remove() {
    let store = SqliteClientStore::open_in_memory(simple_schema()).unwrap();
    assert!(store
        .write_synced_channel_cache("doc:fresh", None, "g1", 5, b"fresh")
        .unwrap());
    assert!(store
        .write_synced_channel_cache("doc:stale", None, "g1", 2, b"stale")
        .unwrap());

    // First check with slice tags ONLY up-to-date doc:fresh (not stale doc:stale which will pull).
    let digests = vec![
        ("doc:fresh".to_string(), "g1".to_string(), 5),
        ("doc:stale".to_string(), "g1".to_string(), 4),
    ];
    let v1 = store
        .prepare_channel_sync_digests(Some("space:s1"), &digests)
        .unwrap();
    assert_eq!(v1.len(), 2);

    let tagged_fresh: i64 = store
        .connection()
        .query_row(
            "SELECT COUNT(*) FROM __warpsync_channel_slices WHERE channel = 'doc:fresh' AND slice = 'space:s1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let tagged_stale: i64 = store
        .connection()
        .query_row(
            "SELECT COUNT(*) FROM __warpsync_channel_slices WHERE channel = 'doc:stale' AND slice = 'space:s1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tagged_fresh, 1);
    assert_eq!(tagged_stale, 0);

    // Warm steady-state check does 0 SQLite writes (both with slice and without slice).
    let changes_before = store.connection().total_changes();
    let _ = store
        .prepare_channel_sync_digests(Some("space:s1"), &[("doc:fresh".into(), "g1".into(), 5)])
        .unwrap();
    let _ = store
        .prepare_channel_sync_digests(None, &digests)
        .unwrap();
    assert_eq!(store.connection().total_changes(), changes_before);

    // Batch removal deletes multiple channels and their slice rows atomically.
    store
        .remove_channel_caches(&["doc:fresh".into(), "doc:stale".into()])
        .unwrap();
    assert!(store.read_channel_cache("doc:fresh").unwrap().is_none());
    assert!(store.read_channel_cache("doc:stale").unwrap().is_none());
    let remaining_slices: i64 = store
        .connection()
        .query_row("SELECT COUNT(*) FROM __warpsync_channel_slices", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(remaining_slices, 0);
}

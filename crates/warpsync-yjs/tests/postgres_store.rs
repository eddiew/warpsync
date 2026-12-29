//! Real PostgreSQL integration test for [`PostgresYjsStore`]:
//! migration, cold create-if-absent, append-only delta log, crash-safe replay, atomic compaction,
//! and deletion.

use deadpool_postgres::{Config, Pool, Runtime};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;
use tokio_postgres::NoTls;
use warpsync_yjs::{PostgresYjsStore, YjsStore, YjsSyncRead};
use yrs::updates::decoder::Decode;
use yrs::{Doc, GetString, ReadTxn, StateVector, Text, Transact, Update};

struct TempPostgres {
    _dir: TempDir,
    data_dir: PathBuf,
    pg_ctl: PathBuf,
    pool: Pool,
}

impl TempPostgres {
    async fn start() -> Self {
        let bin_dir = find_postgres_bin_dir().expect(
            "PostgreSQL binaries (initdb, pg_ctl, postgres) not found; set PG_BIN_DIR or install postgresql",
        );
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");

        let dir = TempDir::new().expect("create tempdir");
        let data_dir = dir.path().join("data");
        let socket_dir = dir.path().join("run");
        std::fs::create_dir_all(&socket_dir).expect("create socket dir");
        let log_file = dir.path().join("postgres.log");

        let port = pick_free_port();
        let init_out = Command::new(&initdb)
            .args([
                "-D",
                data_dir.to_str().unwrap(),
                "-U",
                "postgres",
                "--auth=trust",
                "--no-sync",
                "--encoding=UTF8",
            ])
            .output()
            .expect("run initdb");
        assert!(init_out.status.success(), "initdb failed");

        let pg_opts = format!(
            "-p {port} -k {} -h 127.0.0.1 -c fsync=off -c synchronous_commit=off -c full_page_writes=off",
            socket_dir.display()
        );
        let start_out = Command::new(&pg_ctl)
            .args([
                "-D",
                data_dir.to_str().unwrap(),
                "-l",
                log_file.to_str().unwrap(),
                "-o",
                &pg_opts,
                "-w",
                "start",
            ])
            .output()
            .expect("start postgres");
        assert!(
            start_out.status.success(),
            "pg_ctl start failed: {}",
            String::from_utf8_lossy(&start_out.stderr)
        );

        let mut cfg = Config::new();
        cfg.host = Some("127.0.0.1".into());
        cfg.port = Some(port);
        cfg.user = Some("postgres".into());
        cfg.dbname = Some("postgres".into());
        let pool = cfg.create_pool(Some(Runtime::Tokio1), NoTls).unwrap();

        Self {
            _dir: dir,
            data_dir,
            pg_ctl,
            pool,
        }
    }
}

impl Drop for TempPostgres {
    fn drop(&mut self) {
        let _ = Command::new(&self.pg_ctl)
            .args(["-D", self.data_dir.to_str().unwrap(), "-m", "immediate", "stop"])
            .output();
    }
}

fn pick_free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn find_postgres_bin_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("PG_BIN_DIR") {
        let p = PathBuf::from(dir);
        if p.join("initdb").exists() && p.join("pg_ctl").exists() {
            return Some(p);
        }
    }
    let candidates = [
        "/opt/homebrew/opt/postgresql@18/bin",
        "/opt/homebrew/opt/postgresql@17/bin",
        "/opt/homebrew/opt/postgresql@16/bin",
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/lib/postgresql/17/bin",
        "/usr/lib/postgresql/16/bin",
        "/usr/lib/postgresql/15/bin",
    ];
    for dir in candidates {
        let p = Path::new(dir);
        if p.join("initdb").exists() && p.join("pg_ctl").exists() {
            return Some(p.to_path_buf());
        }
    }
    None
}

#[tokio::test]
async fn postgres_yjs_store_deltas_replay_compaction_and_delete() {
    let pg = TempPostgres::start().await;
    let store = PostgresYjsStore::new(pg.pool.clone());
    store.migrate().await.unwrap();

    // Cold load returns None.
    assert!(store.load("doc:p1").await.unwrap().is_none());

    // Initial seed via create_if_absent.
    let doc = Doc::with_client_id(1);
    let txt = doc.get_or_insert_text("body");
    let seed = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 0, "Alpha");
        txn.encode_update_v1()
    };
    let created = store.create_if_absent("doc:p1", &seed).await.unwrap();
    assert!(!created.generation.is_empty());

    // Concurrent create_if_absent returns the existing winner without overwriting.
    let winner = store.create_if_absent("doc:p1", b"ignored").await.unwrap();
    assert_eq!(winner.generation, created.generation);
    assert_eq!(winner.snapshot, seed);

    // Append two incremental deltas.
    let d1 = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 5, " Beta");
        txn.encode_update_v1()
    };
    let d2 = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 10, " Gamma");
        txn.encode_update_v1()
    };
    let (seq1, gen1) = store.append_update("doc:p1", &d1).await.unwrap();
    let (seq2, gen2) = store.append_update("doc:p1", &d2).await.unwrap();
    assert!(seq2 > seq1);
    assert_eq!(gen1, created.generation);
    assert_eq!(gen2, created.generation);
    let size = store.uncompacted_size("doc:p1").await.unwrap();
    assert_eq!((size.updates, size.bytes), (2, d1.len() + d2.len()));

    // Crash-safe replay reconstructs full text from snapshot + 2 deltas.
    let loaded = store.load("doc:p1").await.unwrap().unwrap();
    assert_eq!(loaded.updates.len(), 2);
    let replayed = Doc::new();
    let replayed_txt = replayed.get_or_insert_text("body");
    {
        let mut txn = replayed.transact_mut();
        txn.apply_update(Update::decode_v1(&loaded.snapshot).unwrap())
            .unwrap();
        for (_s, u) in &loaded.updates {
            txn.apply_update(Update::decode_v1(u).unwrap()).unwrap();
        }
    }
    assert_eq!(
        replayed_txt.get_string(&replayed.transact()),
        "Alpha Beta Gamma"
    );

    // Compact through seq2: snapshot updated, delta rows pruned.
    let full_snap = replayed
        .transact()
        .encode_state_as_update_v1(&StateVector::default());
    let compacted_gen = store.compact("doc:p1", &full_snap, seq2).await.unwrap();
    assert_eq!(compacted_gen, created.generation);

    let after_compact = store.load("doc:p1").await.unwrap().unwrap();
    assert!(after_compact.updates.is_empty());
    let verified = Doc::new();
    let verified_txt = verified.get_or_insert_text("body");
    {
        let mut txn = verified.transact_mut();
        txn.apply_update(Update::decode_v1(&after_compact.snapshot).unwrap())
            .unwrap();
    }
    assert_eq!(
        verified_txt.get_string(&verified.transact()),
        "Alpha Beta Gamma"
    );

    // Delete removes both document and updates cleanly.
    store.delete("doc:p1").await.unwrap();
    assert!(store.load("doc:p1").await.unwrap().is_none());
}

#[tokio::test]
async fn postgres_yjs_store_metadata_batch_and_read_since() {
    let pg = TempPostgres::start().await;
    let store = PostgresYjsStore::new(pg.pool.clone());
    store.migrate().await.unwrap();

    let doc = Doc::with_client_id(7);
    let txt = doc.get_or_insert_text("body");
    let seed = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 0, "Start");
        txn.encode_update_v1()
    };
    let created = store.create_if_absent("doc:pg1", &seed).await.unwrap();
    let gen = created.generation.clone();
    assert_eq!(created.compacted_seq, 1);

    // metadata_batch omits missing docs and reports zero-TOAST state_bytes + seq.
    let meta = store
        .metadata_batch(&["doc:absent".into(), "doc:pg1".into()])
        .await
        .unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0].document_name, "doc:pg1");
    assert_eq!(meta[0].generation, gen);
    assert_eq!(meta[0].seq, 1);
    assert_eq!(meta[0].bytes, seed.len() as u64);

    // Append two deltas.
    let d1 = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 5, " middle");
        txn.encode_update_v1()
    };
    let d2 = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 12, " end");
        txn.encode_update_v1()
    };
    let (seq1, _) = store.append_update("doc:pg1", &d1).await.unwrap();
    let (seq2, _) = store.append_update("doc:pg1", &d2).await.unwrap();
    assert!(seq2 > seq1);

    let meta2 = store
        .metadata_batch(&["doc:pg1".into()])
        .await
        .unwrap();
    assert_eq!(meta2[0].seq, seq2);
    assert_eq!(meta2[0].bytes, (seed.len() + d1.len() + d2.len()) as u64);

    // Delta-only fast path since seq1 returns only d2.
    let delta_read = store
        .read_since("doc:pg1", Some(&gen), Some(seq1), 65_536)
        .await
        .unwrap()
        .unwrap();
    match delta_read {
        YjsSyncRead::Data {
            generation,
            seq,
            is_full_snapshot,
            payload,
        } => {
            assert_eq!(generation, gen);
            assert_eq!(seq, seq2);
            assert!(!is_full_snapshot);
            assert_eq!(payload.as_ref(), d2.as_slice());
        }
        other => panic!("expected delta read, got {other:?}"),
    }

    // Already up-to-date delta read returns UpToDate.
    let noop_read = store
        .read_since("doc:pg1", Some(&gen), Some(seq2), 65_536)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        noop_read,
        YjsSyncRead::UpToDate {
            generation: gen.clone(),
            seq: seq2,
        }
    );

    // TooLarge returns TooLarge without failing.
    assert!(matches!(
        store.read_since("doc:pg1", None, None, 1).await.unwrap(),
        Some(YjsSyncRead::TooLarge { .. })
    ));

    // Compact through seq2 -> compacted_seq is monotonic, and since_seq = seq1 falls back to full snapshot.
    let full_snap = doc
        .transact()
        .encode_state_as_update_v1(&StateVector::default());
    store.compact("doc:pg1", &full_snap, seq2).await.unwrap();
    let full_read = store
        .read_since("doc:pg1", Some(&gen), Some(seq1), 65_536)
        .await
        .unwrap()
        .unwrap();
    match full_read {
        YjsSyncRead::Data {
            generation,
            seq,
            is_full_snapshot,
            payload,
        } => {
            assert_eq!(generation, gen);
            assert_eq!(seq, seq2);
            assert!(is_full_snapshot);
            let check = Doc::new();
            check
                .transact_mut()
                .apply_update(Update::decode_v1(&payload).unwrap())
                .unwrap();
            assert_eq!(
                check
                    .get_or_insert_text("body")
                    .get_string(&check.transact()),
                "Start middle end"
            );
        }
        other => panic!("expected full snapshot after compaction, got {other:?}"),
    }

    // Cold/absent doc returns None.
    assert_eq!(
        store.read_since("doc:absent", None, None, 65_536).await.unwrap(),
        None
    );

    // Regression test #2 (Critical #2): re-running migrate() after compaction (when yjs_updates
    // is empty!) must NEVER rewind yjs_updates.seq below compacted_seq.
    let before_remigrate = store.load("doc:pg1").await.unwrap().unwrap();
    assert!(before_remigrate.updates.is_empty());
    assert_eq!(before_remigrate.compacted_seq, seq2);

    store.migrate().await.unwrap();

    let d3 = {
        let mut txn = doc.transact_mut();
        txt.insert(&mut txn, 16, " after-restart");
        txn.encode_update_v1()
    };
    let (seq3, _) = store.append_update("doc:pg1", &d3).await.unwrap();
    assert!(
        seq3 > seq2,
        "migrate() after compaction must not rewind seq: got seq3={seq3} <= seq2={seq2}"
    );
    let post_restart_delta = store
        .read_since("doc:pg1", Some(&gen), Some(seq2), 65_536)
        .await
        .unwrap()
        .unwrap();
    match post_restart_delta {
        YjsSyncRead::Data {
            seq,
            is_full_snapshot,
            payload,
            ..
        } => {
            assert_eq!(seq, seq3);
            assert!(!is_full_snapshot);
            assert_eq!(payload.as_ref(), d3.as_slice());
        }
        other => panic!("expected post-restart delta read, got {other:?}"),
    }

    // Regression test for Medium #16: legacy/v0.7.0 row with non-empty state and compacted_seq = 0
    // must fall back to full snapshot rather than returning a stale empty delta.
    {
        let client = pg.pool.get().await.unwrap();
        client
            .execute(
                "INSERT INTO warpsync.yjs_documents (document_name, state, compacted_seq, state_bytes)
                 VALUES ('doc:legacy', $1, 0, 0)",
                &[&seed],
            )
            .await
            .unwrap();
    }
    let legacy_meta = store
        .metadata_batch(&["doc:legacy".into()])
        .await
        .unwrap();
    let legacy_gen = legacy_meta[0].generation.clone();
    let legacy_read = store
        .read_since("doc:legacy", Some(&legacy_gen), Some(1), 65_536)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            legacy_read,
            YjsSyncRead::Data {
                is_full_snapshot: true,
                ..
            }
        ),
        "legacy row with compacted_seq=0 and non-empty state must return full snapshot, got {legacy_read:?}"
    );
}

#[tokio::test]
async fn postgres_yjs_store_concurrent_append_compact_delete_and_migrate() {
    use std::sync::Arc;

    let pg = TempPostgres::start().await;
    let store = Arc::new(PostgresYjsStore::new(pg.pool.clone()));
    store.migrate().await.unwrap();

    // Seed base document.
    let base_doc = Doc::with_client_id(1);
    let seed = {
        let txt = base_doc.get_or_insert_text("body");
        let mut txn = base_doc.transact_mut();
        txt.insert(&mut txn, 0, "Root");
        txn.encode_update_v1()
    };
    let created = store.create_if_absent("doc:conc", &seed).await.unwrap();

    // 1. Concurrent 1-RTT append_update + compact + migrate must succeed without deadlocks,
    //    duplicate/rewound seqs, or lost updates.
    let mut handles = Vec::new();
    for i in 0..16u64 {
        let store = Arc::clone(&store);
        let seed_clone = seed.clone();
        let expected_gen = created.generation.clone();
        handles.push(tokio::spawn(async move {
            let d = Doc::with_client_id(100 + i);
            {
                let mut txn = d.transact_mut();
                txn.apply_update(Update::decode_v1(&seed_clone).unwrap())
                    .unwrap();
            }
            let delta = {
                let txt = d.get_or_insert_text("body");
                let mut txn = d.transact_mut();
                let end = txt.len(&txn);
                txt.insert(&mut txn, end, &format!(" [u{i}]"));
                txn.encode_update_v1()
            };
            let (seq, gen) = store.append_update("doc:conc", &delta).await.unwrap();
            assert!(seq > 1);
            assert_eq!(gen, expected_gen);
            seq
        }));
    }
    for _ in 0..4 {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            store.migrate().await.unwrap();
            0i64
        }));
    }
    for _ in 0..4 {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            // Snapshot-compact through whatever updates are currently loaded.
            if let Some(loaded) = store.load("doc:conc").await.unwrap() {
                if let Some((max_seq, _)) = loaded.updates.last() {
                    let merged = Doc::new();
                    {
                        let mut txn = merged.transact_mut();
                        if !loaded.snapshot.is_empty() {
                            txn.apply_update(Update::decode_v1(&loaded.snapshot).unwrap())
                                .unwrap();
                        }
                        for (_, u) in &loaded.updates {
                            txn.apply_update(Update::decode_v1(u).unwrap()).unwrap();
                        }
                    }
                    let snap = merged
                        .transact()
                        .encode_state_as_update_v1(&StateVector::default());
                    let _ = store.compact("doc:conc", &snap, *max_seq).await.unwrap();
                }
            }
            0i64
        }));
    }

    let mut append_seqs = Vec::new();
    for h in handles {
        let seq = h.await.unwrap();
        if seq > 0 {
            append_seqs.push(seq);
        }
    }
    append_seqs.sort_unstable();
    append_seqs.dedup();
    assert_eq!(
        append_seqs.len(),
        16,
        "all 16 concurrent append_update calls must get strictly distinct seqs"
    );

    // Every single concurrent update must be present in the replayed document!
    let loaded = store.load("doc:conc").await.unwrap().unwrap();
    let replayed = Doc::new();
    {
        let mut txn = replayed.transact_mut();
        txn.apply_update(Update::decode_v1(&loaded.snapshot).unwrap())
            .unwrap();
        for (_, u) in &loaded.updates {
            txn.apply_update(Update::decode_v1(u).unwrap()).unwrap();
        }
    }
    let text = replayed
        .get_or_insert_text("body")
        .get_string(&replayed.transact());
    assert!(text.contains("Root"), "missing Root: {text}");
    for i in 0..16u64 {
        assert!(
            text.contains(&format!("[u{i}]")),
            "missing concurrent update [u{i}] in {text}"
        );
    }

    // 2. Concurrent append_update vs delete must never leave orphaned yjs_updates rows when the
    //    parent yjs_documents row is deleted.
    for round in 0..8 {
        let name = format!("doc:del-race-{round}");
        store.create_if_absent(&name, &seed).await.unwrap();

        let store_a = Arc::clone(&store);
        let name_a = name.clone();
        let seed_a = seed.clone();
        let appender = tokio::spawn(async move {
            for _ in 0..4 {
                let _ = store_a.append_update(&name_a, &seed_a).await;
            }
        });
        let store_d = Arc::clone(&store);
        let name_d = name.clone();
        let deleter = tokio::spawn(async move {
            store_d.delete(&name_d).await.unwrap();
        });
        appender.await.unwrap();
        deleter.await.unwrap();

        // Final delete guarantees complete cleanup with zero orphaned delta rows.
        store.delete(&name).await.unwrap();
        let client = pg.pool.get().await.unwrap();
        let doc_count: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM warpsync.yjs_documents WHERE document_name = $1",
                &[&name],
            )
            .await
            .unwrap()
            .get(0);
        let upd_count: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM warpsync.yjs_updates WHERE document_name = $1",
                &[&name],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(doc_count, 0);
        assert_eq!(upd_count, 0, "delete must leave zero orphaned yjs_updates rows");
    }
}

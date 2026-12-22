//! Real PostgreSQL integration test for [`PostgresYjsStore`]:
//! migration, cold create-if-absent, append-only delta log, crash-safe replay, atomic compaction,
//! and deletion.

use deadpool_postgres::{Config, Pool, Runtime};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;
use tokio_postgres::NoTls;
use warpsync_yjs::{PostgresYjsStore, YjsStore};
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

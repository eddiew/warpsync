//! Channels & Yjs Release Benchmark Suite (`warpsync-bench --channels`).
//!
//! Measures:
//! - C1: Ephemeral zero-copy binary fan-out (100 and 1,000 peers)
//! - C2: YjsModule live typing (`yrs` decode + apply + zero-copy fan-out) & SyncStep1 diffing
//! - C3: End-to-end WebSocket RTT (`WarpSyncClient A` -> `warpsync-server` -> `WarpSyncClient B`)
//! - C4: Postgres 18 write amplification & latency (append-only CTE deltas vs full-blob rewrites)

use crate::{
    find_postgres_bin_dir, fmt_count, fmt_ms, fmt_rate, fmt_us, tasks_table_def, LatencyStats,
    TempPostgres, INTERNAL_SECRET, JWT_SECRET,
};
use bytes::Bytes;
use std::error::Error;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::watch;
use warpsync_channels::{
    ChannelHub, ChannelHubConfig, EphemeralConfig, EphemeralModule, PeerSink,
};
use warpsync_client::{ChannelEvent, StaticTokenProvider, WarpSyncClient, WarpSyncClientConfig};
use warpsync_core::InMemoryOutbox;
use warpsync_protocol::{
    channel_frame_kind, encode_channel_frame, ServerFrame, SliceId,
};
use warpsync_server::{
    AsyncSyncHub, Hs256JwtAuth, HubConfig, ServerBuilder, ServerConfig, SyncSourceAdapter,
};
use warpsync_sqlite::SchemaDef;
use warpsync_yjs::{InMemoryYjsStore, PostgresYjsStore, YjsConfig, YjsModule, YjsStore};
use yrs::updates::decoder::Decode;
use yrs::updates::encoder::Encode;
use yrs::{Doc, ReadTxn, StateVector, Text, Transact};

#[derive(Default)]
struct CountingSink {
    binaries: AtomicU64,
}

impl PeerSink for CountingSink {
    fn try_send_binary(&self, _frame: Bytes) -> bool {
        self.binaries.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn try_send_frame(&self, _frame: ServerFrame) -> bool {
        true
    }
}

pub async fn run_channels_bench() -> Result<(), Box<dyn Error>> {
    let suite_start = Instant::now();
    println!("================================================================================");
    println!("  WarpSync Channels & Yjs Benchmark Suite (release)");
    println!("================================================================================");

    // ------------------------------------------------------------------------
    // [C1] Ephemeral zero-copy binary fan-out (100 and 1,000 peers)
    // ------------------------------------------------------------------------
    let (c1_100, c1_100_deliveries) = bench_ephemeral_fanout(100, 5_000).await?;
    let (c1_1000, c1_1000_deliveries) = bench_ephemeral_fanout(1_000, 1_000).await?;
    let c1_100_del_per_s =
        (c1_100_deliveries as f64) / (c1_100.total_ns as f64 / 1_000_000_000.0);
    let c1_1000_del_per_s =
        (c1_1000_deliveries as f64) / (c1_1000.total_ns as f64 / 1_000_000_000.0);

    println!("\n[C1] Ephemeral Zero-Copy Binary Fan-Out (128-byte payload)");
    println!(
        "      100 peers   (5,000 broadcasts): p50={} | p95={} | p99={} | {} ({:.2}M deliveries/s)",
        fmt_us(c1_100.p50_ns()),
        fmt_us(c1_100.p95_ns()),
        fmt_us(c1_100.p99_ns()),
        fmt_rate(c1_100.ops_per_sec(), "bcast/s"),
        c1_100_del_per_s / 1_000_000.0,
    );
    println!(
        "      1,000 peers (1,000 broadcasts): p50={} | p95={} | p99={} | {} ({:.2}M deliveries/s)",
        fmt_us(c1_1000.p50_ns()),
        fmt_us(c1_1000.p95_ns()),
        fmt_us(c1_1000.p99_ns()),
        fmt_rate(c1_1000.ops_per_sec(), "bcast/s"),
        c1_1000_del_per_s / 1_000_000.0,
    );

    // ------------------------------------------------------------------------
    // [C2] YjsModule live typing + SyncStep1 diffing (50 KB doc, 10 peers)
    // ------------------------------------------------------------------------
    let (c2_typing, c2_warm_diff, c2_cold_diff, c2_doc_bytes) = bench_yjs_in_memory().await?;
    println!(
        "\n[C2] YjsModule In-Memory Hot Path (~{:.1} KiB yrs::Doc, 10 peers)",
        c2_doc_bytes as f64 / 1024.0
    );
    println!(
        "      Live typing (2,000 updates)   : p50={} | p95={} | p99={} | {}",
        fmt_us(c2_typing.p50_ns()),
        fmt_us(c2_typing.p95_ns()),
        fmt_us(c2_typing.p99_ns()),
        fmt_rate(c2_typing.ops_per_sec(), "upd/s"),
    );
    println!(
        "      SyncStep1 warm diff (10 behind): p50={} | p95={} | p99={} | {}",
        fmt_us(c2_warm_diff.p50_ns()),
        fmt_us(c2_warm_diff.p95_ns()),
        fmt_us(c2_warm_diff.p99_ns()),
        fmt_rate(c2_warm_diff.ops_per_sec(), "sync/s"),
    );
    println!(
        "      SyncStep1 cold full snapshot  : p50={} | p95={} | p99={} | {}",
        fmt_us(c2_cold_diff.p50_ns()),
        fmt_us(c2_cold_diff.p95_ns()),
        fmt_us(c2_cold_diff.p99_ns()),
        fmt_rate(c2_cold_diff.ops_per_sec(), "sync/s"),
    );

    // ------------------------------------------------------------------------
    // [C3] End-to-End WebSocket RTT + Burst Throughput (Client A -> warpsync-server -> Client B)
    // ------------------------------------------------------------------------
    let (c3_yjs_rtt, c3_eph_rtt, c3_burst_ms) = bench_e2e_ws_rtt().await?;
    println!("\n[C3] End-to-End Multiplexed WebSocket (Client A -> warpsync-server -> Client B)");
    println!(
        "      Ephemeral relay (500 msgs)    : p50={} | p95={} | p99={} | min={} | {}",
        fmt_us(c3_eph_rtt.p50_ns()),
        fmt_us(c3_eph_rtt.p95_ns()),
        fmt_us(c3_eph_rtt.p99_ns()),
        fmt_us(c3_eph_rtt.min_ns()),
        fmt_rate(c3_eph_rtt.ops_per_sec(), "msg/s"),
    );
    println!(
        "      Yjs update RTT  (500 updates) : p50={} | p95={} | p99={} | min={} | {}",
        fmt_us(c3_yjs_rtt.p50_ns()),
        fmt_us(c3_yjs_rtt.p95_ns()),
        fmt_us(c3_yjs_rtt.p99_ns()),
        fmt_us(c3_yjs_rtt.min_ns()),
        fmt_rate(c3_yjs_rtt.ops_per_sec(), "upd/s"),
    );
    println!(
        "      Yjs burst (200 pipelined)     : {:.2} ms total ({})",
        c3_burst_ms,
        fmt_rate(200.0 / (c3_burst_ms / 1_000.0), "upd/s"),
    );

    // ------------------------------------------------------------------------
    // [C4] Postgres 18 Yjs Write Amplification & Latency (~500 KB doc)
    // ------------------------------------------------------------------------
    if let Some(pg_rep) = bench_postgres_yjs_persistence().await? {
        let ratio = pg_rep.full_blob_bytes as f64 / pg_rep.delta_plus_compact_bytes as f64;
        println!(
            "\n[C4] Postgres 18 Yjs Persistence ({} — {:.0} KiB doc, {} flushes, compact every 50)",
            pg_rep.pg_version,
            pg_rep.doc_bytes as f64 / 1024.0,
            fmt_count(pg_rep.flush_count),
        );
        println!(
            "      Full-blob rewrite (Hocuspocus): p50={} | p95={} | p99={} | total={:.1} ms | written={:.2} MiB",
            fmt_ms(pg_rep.full_blob_stats.p50_ns()),
            fmt_ms(pg_rep.full_blob_stats.p95_ns()),
            fmt_ms(pg_rep.full_blob_stats.p99_ns()),
            pg_rep.full_blob_stats.total_ms(),
            pg_rep.full_blob_bytes as f64 / (1024.0 * 1024.0),
        );
        println!(
            "      WarpSync append_update CTE    : p50={} | p95={} | p99={} | total={:.1} ms | deltas={:.2} KiB",
            fmt_us(pg_rep.delta_stats.p50_ns()),
            fmt_us(pg_rep.delta_stats.p95_ns()),
            fmt_us(pg_rep.delta_stats.p99_ns()),
            pg_rep.delta_stats.total_ms(),
            pg_rep.delta_only_bytes as f64 / 1024.0,
        );
        println!(
            "      WarpSync compact CTE (4x)     : p50={} | total={:.1} ms | total written={:.2} MiB ({:.1}x less I/O)",
            fmt_ms(pg_rep.compact_stats.p50_ns()),
            pg_rep.compact_stats.total_ms(),
            pg_rep.delta_plus_compact_bytes as f64 / (1024.0 * 1024.0),
            ratio,
        );
    } else {
        println!("\n[C4] Postgres 18 Yjs Persistence: [SKIP] PostgreSQL binaries not found");
    }

    println!(
        "\n  Total wall time: {:.2} s",
        suite_start.elapsed().as_secs_f64()
    );
    println!("================================================================================");
    Ok(())
}

async fn bench_ephemeral_fanout(
    peer_count: usize,
    iterations: usize,
) -> Result<(LatencyStats, u64), Box<dyn Error>> {
    let eph = Arc::new(EphemeralModule::new(EphemeralConfig {
        prefixes: vec!["presence".into()],
        ..Default::default()
    }));
    let mut hub = ChannelHub::new(ChannelHubConfig::default());
    hub.register_module(eph)?;
    let hub = Arc::new(hub);

    let sinks: Vec<Arc<CountingSink>> = (0..peer_count)
        .map(|_| Arc::new(CountingSink::default()))
        .collect();
    let mut conns = Vec::with_capacity(peer_count);
    for (idx, sink) in sinks.iter().enumerate() {
        let mut conn = hub.new_connection(
            format!("client-{idx}"),
            (idx + 1) as u64,
            format!("user-{idx}"),
            sink.clone(),
        );
        conn.join("presence:room-1".into(), None).await?;
        conns.push(conn);
    }

    let channel_id = hub
        .lookup_channel_id("presence:room-1")
        .ok_or("missing channel_id")?;
    let payload = vec![0xABu8; 128];
    let frame = encode_channel_frame(channel_id, channel_frame_kind::EPHEMERAL_BROADCAST, &payload);

    // Warmup
    for _ in 0..50 {
        conns[0].handle_binary(frame.clone()).map_err(|(_, e)| e)?;
    }
    let before: u64 = sinks.iter().map(|s| s.binaries.load(Ordering::Relaxed)).sum();

    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let f = frame.clone();
        let t0 = Instant::now();
        conns[0].handle_binary(f).map_err(|(_, e)| e)?;
        samples.push(t0.elapsed().as_nanos());
    }
    let after: u64 = sinks.iter().map(|s| s.binaries.load(Ordering::Relaxed)).sum();
    let expected = (iterations * (peer_count - 1)) as u64;
    if after - before != expected {
        return Err(format!(
            "ephemeral fanout count mismatch: got {}, expected {expected}",
            after - before
        )
        .into());
    }
    Ok((LatencyStats::from_samples_ns(samples), after - before))
}

async fn bench_yjs_in_memory(
) -> Result<(LatencyStats, LatencyStats, LatencyStats, usize), Box<dyn Error>> {
    let store = Arc::new(InMemoryYjsStore::new());
    let yjs = Arc::new(YjsModule::new(
        YjsConfig {
            prefixes: vec!["doc".into()],
            flush_interval_ms: 60_000,
            compact_after_updates: 100_000,
            idle_unload_secs: 300,
            ..Default::default()
        },
        store,
    ));
    let mut hub = ChannelHub::new(ChannelHubConfig::default());
    hub.register_module(yjs.clone())?;
    let hub = Arc::new(hub);

    // Pre-build a ~55 KiB realistic multi-client document (500 paragraphs across 8 authors).
    let author_doc = Doc::with_client_id(100);
    let body = author_doc.get_or_insert_text("body");
    let paragraph = "The quick brown fox jumps over the lazy dog while syncing real-time edits across WarpSync binary channels.\n";
    for idx in 0..500u64 {
        let peer_doc = Doc::with_client_id((idx % 8) + 1);
        {
            let cur = author_doc
                .transact()
                .encode_state_as_update_v1(&StateVector::default());
            if !cur.is_empty() {
                let mut t = peer_doc.transact_mut();
                t.apply_update(yrs::Update::decode_v1(&cur)?)?;
            }
        }
        let peer_body = peer_doc.get_or_insert_text("body");
        let delta = {
            let mut t = peer_doc.transact_mut();
            let len = peer_body.len(&t);
            peer_body.insert(&mut t, len, paragraph);
            t.encode_update_v1()
        };
        let mut t = author_doc.transact_mut();
        t.apply_update(yrs::Update::decode_v1(&delta)?)?;
    }
    let seed_update = author_doc
        .transact()
        .encode_state_as_update_v1(&StateVector::default());
    let doc_bytes = seed_update.len();

    let mut conns = Vec::with_capacity(10);
    for i in 0..10 {
        let sink = Arc::new(CountingSink::default());
        let mut conn = hub.new_connection(format!("c-{i}"), (i + 1) as u64, format!("u-{i}"), sink);
        conn.join("doc:bench-50k".into(), None).await?;
        conns.push(conn);
    }
    let ch_id = hub
        .lookup_channel_id("doc:bench-50k")
        .ok_or("missing doc channel_id")?;
    conns[0]
        .handle_binary(encode_channel_frame(
            ch_id,
            channel_frame_kind::YJS_UPDATE,
            &seed_update,
        ))
        .map_err(|(_, e)| e)?;

    // Pre-generate 2,000 realistic character-typing updates so we measure server work only.
    let mut update_frames = Vec::with_capacity(2_000);
    let mut warm_sv = Vec::new();
    for i in 0..2_000 {
        if i == 1_990 {
            // Capture genuine warm client state vector exactly 10 updates behind HEAD.
            warm_sv = author_doc.transact().state_vector().encode_v1();
        }
        let ch = if i % 40 == 39 { "\n" } else { "a" };
        let upd = {
            let mut txn = author_doc.transact_mut();
            let len = body.len(&txn);
            body.insert(&mut txn, len, ch);
            txn.encode_update_v1()
        };
        update_frames.push(encode_channel_frame(
            ch_id,
            channel_frame_kind::YJS_UPDATE,
            &upd,
        ));
    }

    let mut typing_samples = Vec::with_capacity(2_000);
    for frame in update_frames {
        let t0 = Instant::now();
        conns[0].handle_binary(frame).map_err(|(_, e)| e)?;
        typing_samples.push(t0.elapsed().as_nanos());
    }

    let warm_frame = encode_channel_frame(ch_id, channel_frame_kind::YJS_SYNC_STEP1, &warm_sv);
    let cold_sv = StateVector::default().encode_v1();
    let cold_frame = encode_channel_frame(ch_id, channel_frame_kind::YJS_SYNC_STEP1, &cold_sv);

    let mut warm_samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let f = warm_frame.clone();
        let t0 = Instant::now();
        conns[1].handle_binary(f).map_err(|(_, e)| e)?;
        warm_samples.push(t0.elapsed().as_nanos());
    }

    let mut cold_samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let f = cold_frame.clone();
        let t0 = Instant::now();
        conns[1].handle_binary(f).map_err(|(_, e)| e)?;
        cold_samples.push(t0.elapsed().as_nanos());
    }

    Ok((
        LatencyStats::from_samples_ns(typing_samples),
        LatencyStats::from_samples_ns(warm_samples),
        LatencyStats::from_samples_ns(cold_samples),
        doc_bytes,
    ))
}

async fn bench_e2e_ws_rtt() -> Result<(LatencyStats, LatencyStats, f64), Box<dyn Error>> {
    let adapter = SyncSourceAdapter::new(InMemoryOutbox::new());
    let hub = Arc::new(AsyncSyncHub::new(Arc::new(adapter), HubConfig::default()));
    let auth = Arc::new(Hs256JwtAuth::new(JWT_SECRET));

    let eph = Arc::new(EphemeralModule::new(EphemeralConfig {
        prefixes: vec!["presence".into()],
        ..Default::default()
    }));
    let yjs = Arc::new(YjsModule::new(
        YjsConfig {
            prefixes: vec!["doc".into()],
            flush_interval_ms: 60_000,
            compact_after_updates: 100_000,
            idle_unload_secs: 300,
            ..Default::default()
        },
        Arc::new(InMemoryYjsStore::new()),
    ));

    let mut ch_hub = ChannelHub::new(ChannelHubConfig::default());
    ch_hub.register_module(eph)?;
    ch_hub.register_module(yjs)?;
    let router = ServerBuilder::new(
        Arc::clone(&hub),
        auth.clone(),
        ServerConfig {
            internal_secret: Some(INTERNAL_SECRET.into()),
        },
    )
    .with_channels(Some(Arc::new(ch_hub)))
    .build();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr: SocketAddr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
    });

    let slices = vec![
        SliceId::new("workspace:w1"),
        SliceId::new("doc:rtt-1"),
        SliceId::new("presence:rtt-1"),
    ];
    let token_a = auth.sign_for_duration("u-a", &slices, Duration::from_secs(300))?;
    let token_b = auth.sign_for_duration("u-b", &slices, Duration::from_secs(300))?;

    let dir = TempDir::new()?;
    let mut cfg_a = WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "rtt-a");
    cfg_a.db_path = Some(dir.path().join("a.db"));
    let mut cfg_b = WarpSyncClientConfig::new(format!("ws://{addr}/sync/ws"), "rtt-b");
    cfg_b.db_path = Some(dir.path().join("b.db"));

    let client_a = WarpSyncClient::connect(
        cfg_a,
        SchemaDef::new(vec![tasks_table_def()]),
        Arc::new(StaticTokenProvider::new(
            token_a,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await?;
    let client_b = WarpSyncClient::connect(
        cfg_b,
        SchemaDef::new(vec![tasks_table_def()]),
        Arc::new(StaticTokenProvider::new(
            token_b,
            vec![SliceId::new("workspace:w1")],
        )),
    )
    .await?;
    client_a.wait_synced(Duration::from_secs(5)).await?;
    client_b.wait_synced(Duration::from_secs(5)).await?;

    // 1. Ephemeral E2E RTT
    let (eph_a, mut eph_a_rx) = client_a.join_channel("presence:rtt-1", None)?;
    let (eph_b, mut eph_b_rx) = client_b.join_channel("presence:rtt-1", None)?;
    wait_joined(&mut eph_a_rx).await?;
    wait_joined(&mut eph_b_rx).await?;

    let mut eph_samples = Vec::with_capacity(500);
    for i in 0..520usize {
        let mut payload = [0u8; 64];
        payload[..8].copy_from_slice(&(i as u64).to_le_bytes());
        let t0 = Instant::now();
        eph_a.send_binary(channel_frame_kind::EPHEMERAL_BROADCAST, &payload)?;
        loop {
            match tokio::time::timeout(Duration::from_secs(5), eph_b_rx.recv()).await? {
                Some(ChannelEvent::Binary {
                    kind: channel_frame_kind::EPHEMERAL_BROADCAST,
                    payload: got,
                    ..
                }) if got.len() == 64 && got[..8] == payload[..8] => break,
                Some(_) => continue,
                None => return Err("eph_b channel closed".into()),
            }
        }
        if i >= 20 {
            eph_samples.push(t0.elapsed().as_nanos());
        }
    }

    // 2. Yjs E2E RTT
    let (doc_a_ch, mut doc_a_rx) = client_a.join_channel("doc:rtt-1", None)?;
    let (doc_b_ch, mut doc_b_rx) = client_b.join_channel("doc:rtt-1", None)?;
    wait_joined(&mut doc_a_rx).await?;
    wait_joined(&mut doc_b_rx).await?;

    let author_doc = Doc::with_client_id(77);
    let body = author_doc.get_or_insert_text("body");
    let mut yjs_samples = Vec::with_capacity(500);
    for i in 0..520usize {
        let upd = {
            let mut txn = author_doc.transact_mut();
            let len = body.len(&txn);
            body.insert(&mut txn, len, "x");
            txn.encode_update_v1()
        };
        let t0 = Instant::now();
        doc_a_ch.send_binary(channel_frame_kind::YJS_UPDATE, &upd)?;
        loop {
            match tokio::time::timeout(Duration::from_secs(5), doc_b_rx.recv()).await? {
                Some(ChannelEvent::Binary {
                    kind: channel_frame_kind::YJS_UPDATE,
                    ..
                }) => break,
                Some(_) => continue,
                None => return Err("doc_b channel closed".into()),
            }
        }
        if i >= 20 {
            yjs_samples.push(t0.elapsed().as_nanos());
        }
    }

    // 3. Yjs pipelined burst throughput (200 updates sent back-to-back within 256-slot queue)
    let mut burst_updates = Vec::with_capacity(200);
    for _ in 0..200 {
        let upd = {
            let mut txn = author_doc.transact_mut();
            let len = body.len(&txn);
            body.insert(&mut txn, len, "b");
            txn.encode_update_v1()
        };
        burst_updates.push(upd);
    }
    let burst_start = Instant::now();
    for upd in &burst_updates {
        doc_a_ch.send_binary(channel_frame_kind::YJS_UPDATE, upd)?;
    }
    let mut received_burst = 0usize;
    while received_burst < 200 {
        match tokio::time::timeout(Duration::from_secs(10), doc_b_rx.recv()).await? {
            Some(ChannelEvent::Binary {
                kind: channel_frame_kind::YJS_UPDATE,
                ..
            }) => received_burst += 1,
            Some(_) => continue,
            None => return Err("doc_b channel closed during burst".into()),
        }
    }
    let burst_ms = burst_start.elapsed().as_secs_f64() * 1_000.0;

    drop(eph_a);
    drop(eph_b);
    drop(doc_a_ch);
    drop(doc_b_ch);
    client_a.shutdown().await?;
    client_b.shutdown().await?;
    hub.disconnect_all();
    let _ = shutdown_tx.send(true);
    let _ = server_handle.await;

    Ok((
        LatencyStats::from_samples_ns(yjs_samples),
        LatencyStats::from_samples_ns(eph_samples),
        burst_ms,
    ))
}

async fn wait_joined(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<ChannelEvent>,
) -> Result<(), Box<dyn Error>> {
    loop {
        match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await? {
            Some(ChannelEvent::Joined { .. }) => return Ok(()),
            Some(_) => continue,
            None => return Err("channel closed before joined".into()),
        }
    }
}

struct PgYjsReport {
    pg_version: String,
    doc_bytes: usize,
    flush_count: usize,
    full_blob_stats: LatencyStats,
    delta_stats: LatencyStats,
    compact_stats: LatencyStats,
    full_blob_bytes: usize,
    delta_only_bytes: usize,
    delta_plus_compact_bytes: usize,
}

async fn bench_postgres_yjs_persistence() -> Result<Option<PgYjsReport>, Box<dyn Error>> {
    let Some(bin_dir) = find_postgres_bin_dir() else {
        return Ok(None);
    };
    let pg = TempPostgres::start(&bin_dir).await?;
    let raw = pg.connect_raw().await?;
    let pg_version_full: String = raw.query_one("SELECT version()", &[]).await?.get(0);
    let pg_version = pg_version_full
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ");

    let store = PostgresYjsStore::new(pg.pool.clone(), "warpsync", "yjs_documents", "yjs_updates")?;
    store.migrate().await?;

    // Baseline table modeling Hocuspocus DatabaseExtension (full snapshot upsert on every debounce).
    raw.batch_execute(
        "CREATE TABLE hocuspocus_docs (name TEXT PRIMARY KEY, data BYTEA NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())",
    )
    .await?;

    // Build a realistic ~500 KiB document (~5,000 paragraphs).
    let doc = Doc::with_client_id(99);
    let body = doc.get_or_insert_text("body");
    let line = "Collaborative technical specification paragraph with markdown formatting and realistic prose length.\n";
    let initial_snapshot = {
        let mut txn = doc.transact_mut();
        for _ in 0..5_000 {
            let len = body.len(&txn);
            body.insert(&mut txn, len, line);
        }
        txn.encode_state_as_update_v1(&StateVector::default())
    };
    let doc_bytes = initial_snapshot.len();

    // Pre-generate 200 coalesced typing bursts (~150 bytes each) and periodic compacted snapshots.
    let flush_count = 200usize;
    let mut deltas = Vec::with_capacity(flush_count);
    let mut snapshots_every_50 = Vec::new();
    for i in 0..flush_count {
        let burst = format!("Edit burst #{i:04}: adding a realistic sentence of prose to the document. ");
        let delta = {
            let mut txn = doc.transact_mut();
            let len = body.len(&txn);
            body.insert(&mut txn, len, &burst);
            txn.encode_update_v1()
        };
        deltas.push(delta);
        if (i + 1) % 50 == 0 {
            let snap = doc.transact().encode_state_as_update_v1(&StateVector::default());
            snapshots_every_50.push(snap);
        }
    }

    // 1. Hocuspocus-style full-blob upsert (rewriting full ~500 KiB BYTEA on every flush)
    let hp_stmt = raw
        .prepare(
            "INSERT INTO hocuspocus_docs (name, data, updated_at) VALUES ($1, $2, now()) \
             ON CONFLICT (name) DO UPDATE SET data = EXCLUDED.data, updated_at = now()",
        )
        .await?;
    raw.execute(&hp_stmt, &[&"doc:big", &initial_snapshot])
        .await?;
    let mut full_blob_samples = Vec::with_capacity(flush_count);
    let mut full_blob_bytes = 0usize;
    for i in 0..flush_count {
        let snap = &snapshots_every_50[i / 50];
        full_blob_bytes += snap.len();
        let t0 = Instant::now();
        raw.execute(&hp_stmt, &[&"doc:big", snap]).await?;
        full_blob_samples.push(t0.elapsed().as_nanos());
    }

    // 2. WarpSync PostgresYjsStore (append-only single-RTT CTE + compact every 50 flushes)
    store.create_if_absent("doc:big", &initial_snapshot).await?;
    let mut delta_samples = Vec::with_capacity(flush_count);
    let mut compact_samples = Vec::with_capacity(snapshots_every_50.len());
    let mut delta_only_bytes = 0usize;
    let mut compact_bytes = 0usize;

    for (i, delta) in deltas.iter().enumerate() {
        delta_only_bytes += delta.len();
        let t0 = Instant::now();
        let (seq, _gen) = store.append_update("doc:big", delta).await?;
        delta_samples.push(t0.elapsed().as_nanos());

        if (i + 1) % 50 == 0 {
            let snap = &snapshots_every_50[i / 50];
            compact_bytes += snap.len();
            let tc = Instant::now();
            store.compact("doc:big", snap, seq).await?;
            compact_samples.push(tc.elapsed().as_nanos());
        }
    }

    drop(raw);
    drop(pg);

    Ok(Some(PgYjsReport {
        pg_version,
        doc_bytes,
        flush_count,
        full_blob_stats: LatencyStats::from_samples_ns(full_blob_samples),
        delta_stats: LatencyStats::from_samples_ns(delta_samples),
        compact_stats: LatencyStats::from_samples_ns(compact_samples),
        full_blob_bytes,
        delta_only_bytes,
        delta_plus_compact_bytes: delta_only_bytes + compact_bytes,
    }))
}

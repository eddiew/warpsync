use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use warpsync_core::{ClientEngine, InMemoryOutbox, SyncHub, TxHandle};
use warpsync_protocol::{RequestId, RowMap, RowOp, SliceId};

/// Deterministic SplitMix64 PRNG so any simulation failure reproduces identically from its seed.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e3779b97f4a7c15))
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    pub fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    pub fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

struct SimClient {
    id: String,
    engine: ClientEngine,
    granted: BTreeSet<SliceId>,
    connected: bool,
    /// In-flight client mutations waiting to be committed or rejected by the app server.
    in_flight_requests: Vec<(RequestId, SliceId, Vec<RowOp>)>,
}

struct OpenServerTx {
    handle: TxHandle,
    ops: Vec<RowOp>,
    client_idx: Option<usize>,
}

fn make_row(title: &str, counter: u64) -> RowMap {
    let mut m = BTreeMap::new();
    m.insert("title".into(), json!(title));
    m.insert("counter".into(), json!(counter));
    m
}

/// Runs one full deterministic chaos simulation for `seed` over `steps` ticks, injecting:
/// - Concurrent overlapping transactions committing out of `seq` order and aborting
/// - Random WebSocket drops, reconnects, and duplicate frames
/// - Outbox retention truncation forcing `ResyncRequired` + snapshot recovery
/// - Slice grants and revocations
/// - Zero-style optimistic mutations (both accepted and permanently rejected)
///
/// Asserts full state convergence between every client and the authoritative database
/// at quiescent checkpoints and at the end of the run.
pub fn run_chaos_simulation(seed: u64, steps: usize) {
    let mut rng = Rng::new(seed);
    let slices: Vec<SliceId> = (0..4).map(|i| SliceId::new(format!("slice:{i}"))).collect();
    let row_ids: Vec<String> = (0..8).map(|i| format!("row-{i}")).collect();
    let tables = ["tasks", "threads"];

    let mut hub = SyncHub::new(InMemoryOutbox::new(), 6);
    let mut clients: Vec<SimClient> = (0..3)
        .map(|i| {
            let mut granted = BTreeSet::new();
            granted.insert(slices[0].clone());
            granted.insert(slices[1 + (i % 3)].clone());
            SimClient {
                id: format!("client-{i}"),
                engine: ClientEngine::new(),
                granted,
                connected: false,
                in_flight_requests: Vec::new(),
            }
        })
        .collect();

    let mut open_txs: Vec<OpenServerTx> = Vec::new();
    let mut next_req_id: u64 = 1;
    let mut max_seq_seen: u64 = 0;

    // Initial connect + subscribe for all clients.
    for client in &mut clients {
        reconnect_client(&mut hub, client);
    }

    for step in 0..steps {
        let action = rng.usize(100);
        match action {
            // 0..24: Begin a concurrent server transaction (may overlap other open txs).
            0..25 => {
                let slice = slices[rng.usize(slices.len())].clone();
                let op_count = 1 + rng.usize(3);
                let mut ops = Vec::with_capacity(op_count);
                for _ in 0..op_count {
                    let table = tables[rng.usize(tables.len())].to_string();
                    // Keep row IDs partitioned per slice so multi-slice views don't collide on PK.
                    let row_id = format!("{}-{}", slice.0, row_ids[rng.usize(row_ids.len())]);
                    let op = match rng.usize(3) {
                        0 => RowOp::Upsert {
                            table,
                            id: row_id,
                            row: make_row(&format!("s{step}"), step as u64),
                        },
                        1 => {
                            let mut fields = BTreeMap::new();
                            fields.insert("counter".into(), json!(step as u64));
                            RowOp::Patch {
                                table,
                                id: row_id,
                                fields,
                            }
                        }
                        _ => RowOp::Delete { table, id: row_id },
                    };
                    ops.push(op);
                }
                let handle = hub.source_mut().begin_tx(slice, None);
                max_seq_seen = max_seq_seen.max(handle.seq);
                open_txs.push(OpenServerTx {
                    handle,
                    ops,
                    client_idx: None,
                });
            }
            // 25..49: Commit or abort a RANDOM open transaction (out-of-order commits!).
            25..50 if !open_txs.is_empty() => {
                let idx = rng.usize(open_txs.len());
                let tx = open_txs.remove(idx);
                if rng.chance(1, 6) {
                    let slice = tx.handle.slice.clone();
                    let rid = tx.handle.request_id.clone();
                    hub.source_mut().abort_tx(tx.handle);
                    // If this aborted tx came from a client mutation, either retry it
                    // (transient error) or reject it (4xx error) just like HTTP /sync/command.
                    if let (Some(ci), Some(rid)) = (tx.client_idx, rid) {
                        if rng.chance(1, 2) {
                            clients[ci].in_flight_requests.push((rid, slice, tx.ops));
                        } else {
                            clients[ci].engine.reject_mutation(&rid);
                        }
                    }
                } else {
                    hub.source_mut().commit_tx(tx.handle, tx.ops);
                }
            }
            // 50..64: Client initiates a Zero-style optimistic mutation.
            50..65 => {
                let ci = rng.usize(clients.len());
                let client = &mut clients[ci];
                if !client.granted.is_empty() {
                    let granted_vec: Vec<SliceId> = client.granted.iter().cloned().collect();
                    let slice = granted_vec[rng.usize(granted_vec.len())].clone();
                    let rid = RequestId::new(format!("req-{next_req_id}"));
                    next_req_id += 1;
                    let table = tables[rng.usize(tables.len())].to_string();
                    let row_id = format!("{}-{}", slice.0, row_ids[rng.usize(row_ids.len())]);
                    let op = RowOp::Upsert {
                        table,
                        id: row_id,
                        row: make_row(&format!("opt-{next_req_id}"), step as u64),
                    };
                    client
                        .engine
                        .mutate_optimistic(rid.clone(), slice.clone(), vec![op.clone()]);
                    client.in_flight_requests.push((rid, slice, vec![op]));
                }
            }
            // 65..76: App server processes an in-flight client optimistic mutation (commit or 4xx reject).
            65..77 => {
                let ci = rng.usize(clients.len());
                if !clients[ci].in_flight_requests.is_empty() {
                    let idx = rng.usize(clients[ci].in_flight_requests.len());
                    let (rid, slice, ops) = clients[ci].in_flight_requests.remove(idx);
                    if rng.chance(1, 4) || !clients[ci].granted.contains(&slice) {
                        // Permanent 4xx rejection -> client rolls back optimistic overlay.
                        clients[ci].engine.reject_mutation(&rid);
                    } else {
                        // Commit via concurrent tx (may still commit out of order with other txs!).
                        let handle = hub.source_mut().begin_tx(slice, Some(rid));
                        max_seq_seen = max_seq_seen.max(handle.seq);
                        open_txs.push(OpenServerTx {
                            handle,
                            ops,
                            client_idx: Some(ci),
                        });
                    }
                }
            }
            // 77..86: Pump server tailer & deliver frames (with random drops/duplications!).
            77..87 => {
                let _ = hub.pump(32);
                for client in &mut clients {
                    if !client.connected {
                        continue;
                    }
                    let frames = hub.drain_outbound(&client.id);
                    for frame in frames {
                        if rng.chance(1, 10) {
                            // Duplicate delivery (must be strictly idempotent!).
                            client.engine.apply_frame(frame.clone());
                        }
                        client.engine.apply_frame(frame);
                    }
                }
            }
            // 87..93: Network chaos — disconnect or reconnect a client (mid-stream / mid-snapshot).
            87..94 => {
                let ci = rng.usize(clients.len());
                let client = &mut clients[ci];
                if client.connected {
                    // Optionally deliver only half the outbound queue before dropping the socket!
                    if let Some(partial) = hub.pop_outbound(&client.id) {
                        client.engine.apply_frame(partial);
                    }
                    hub.disconnect_client(&client.id);
                    client.connected = false;
                } else {
                    reconnect_client(&mut hub, client);
                }
            }
            // 94..97: Outbox retention pruning (forces CursorExpired -> ResyncRequired on stale clients).
            94..97 => {
                if max_seq_seen > 4 && hub.source().in_flight_count() == 0 {
                    let floor = max_seq_seen.saturating_sub(3);
                    hub.source_mut().prune_before(floor);
                }
            }
            // 97..100: Revoke or re-grant a secondary slice on a client.
            _ => {
                let ci = rng.usize(clients.len());
                let target_slice = slices[1 + rng.usize(slices.len() - 1)].clone();
                let client = &mut clients[ci];
                if client.granted.contains(&target_slice) {
                    client.granted.remove(&target_slice);
                    if client.connected {
                        hub.revoke_slice(&client.id, &target_slice);
                    }
                } else {
                    client.granted.insert(target_slice);
                    if client.connected {
                        // Re-auth with updated slice grants.
                        reconnect_client(&mut hub, client);
                    }
                }
            }
        }
    }

    // Quiesce: finish all open server transactions and settle all in-flight client requests.
    for tx in open_txs.drain(..) {
        hub.source_mut().commit_tx(tx.handle, tx.ops);
    }
    for client in &mut clients {
        for (rid, slice, ops) in client.in_flight_requests.drain(..) {
            if client.granted.contains(&slice) {
                hub.source_mut().commit_immediate(slice, Some(rid), ops);
            } else {
                client.engine.reject_mutation(&rid);
            }
        }
    }

    // Reconnect any disconnected clients, pump everything, and deliver all frames.
    let _ = hub.pump(100_000);
    for client in &mut clients {
        if !client.connected {
            reconnect_client(&mut hub, client);
        }
        drain_all(&mut hub, client);
    }

    // Final invariant assertions across EVERY client:
    for client in &clients {
        let granted_vec: Vec<SliceId> = client.granted.iter().cloned().collect();
        let expected = hub.source().authoritative_view(&granted_vec);

        assert_eq!(
            client.engine.pending_count(),
            0,
            "seed={seed} client={} has dangling pending optimistic mutations: engine={:#?}",
            client.id,
            client.engine
        );
        assert_eq!(
            client.engine.active_slices(),
            granted_vec,
            "seed={seed} client={} active slices mismatch",
            client.id
        );
        assert_eq!(
            client.engine.base_view(),
            expected,
            "seed={seed} client={} base replica diverged from authoritative DB",
            client.id
        );
        assert_eq!(
            client.engine.view(),
            expected,
            "seed={seed} client={} UI view diverged from authoritative DB",
            client.id
        );
    }
}

fn reconnect_client(hub: &mut SyncHub<InMemoryOutbox>, client: &mut SimClient) {
    let granted: Vec<SliceId> = client.granted.iter().cloned().collect();
    hub.connect_client(client.id.clone(), granted.clone(), 9_999_999);
    client.connected = true;
    // Apply Ready before subscribing so active_slices reflects current grants.
    let ready_frames = hub.drain_outbound(&client.id);
    for frame in ready_frames {
        client.engine.apply_frame(frame);
    }
    let subs = client.engine.build_subscriptions(&granted);
    hub.subscribe(&client.id, subs);
}

fn drain_all(hub: &mut SyncHub<InMemoryOutbox>, client: &mut SimClient) {
    for _ in 0..10 {
        let _ = hub.pump(100_000);
        let frames = hub.drain_outbound(&client.id);
        if frames.is_empty() {
            break;
        }
        for frame in frames {
            client.engine.apply_frame(frame);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use warpsync_protocol::ServerFrame;

    #[test]
    fn out_of_order_concurrent_commits_never_skip_older_seq() {
        let slice = SliceId::new("workspace:1");
        let mut hub = SyncHub::new(InMemoryOutbox::new(), 16);
        let mut client = ClientEngine::new();

        hub.connect_client("c1", vec![slice.clone()], 999_999);
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }
        hub.subscribe("c1", client.build_subscriptions(std::slice::from_ref(&slice)));
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }

        // Tx A starts first (seq=1, xid=1), Tx B starts second (seq=2, xid=2).
        let tx_a = hub.source_mut().begin_tx(slice.clone(), None);
        let tx_b = hub.source_mut().begin_tx(slice.clone(), None);

        // Tx B commits BEFORE Tx A!
        hub.source_mut().commit_tx(
            tx_b,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "b".into(),
                row: make_row("from-b", 2),
            }],
        );

        // Pump must hold back Tx B while Tx A is still open (`xmin = 1`).
        assert_eq!(hub.pump(10).unwrap(), 0);

        // Now Tx A commits; both must be released in strict seq order (1 then 2).
        hub.source_mut().commit_tx(
            tx_a,
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "a".into(),
                row: make_row("from-a", 1),
            }],
        );
        assert_eq!(hub.pump(10).unwrap(), 2);

        let frames = hub.drain_outbound("c1");
        assert_eq!(frames.len(), 2);
        for f in frames {
            client.apply_frame(f);
        }
        assert_eq!(client.view(), hub.source().authoritative_slice(&slice));
    }

    #[test]
    fn optimistic_overlay_reconciles_atomically_and_rolls_back_on_rejection() {
        let slice = SliceId::new("workspace:1");
        let mut hub = SyncHub::new(InMemoryOutbox::new(), 16);
        let mut client = ClientEngine::new();

        hub.connect_client("c1", vec![slice.clone()], 999_999);
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }
        hub.subscribe("c1", client.build_subscriptions(std::slice::from_ref(&slice)));
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }

        // 1. Optimistic write appears immediately in UI view, before server commits.
        let r1 = RequestId::new("req-accept");
        client.mutate_optimistic(
            r1.clone(),
            slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: make_row("optimistic", 1),
            }],
        );
        assert_eq!(client.pending_count(), 1);
        assert_eq!(client.view().len(), 1);
        assert_eq!(client.base_view().len(), 0);

        // 2. Second optimistic write that will be rejected by the server.
        let r2 = RequestId::new("req-reject");
        client.mutate_optimistic(
            r2.clone(),
            slice.clone(),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t2".into(),
                row: make_row("will-fail", 2),
            }],
        );
        assert_eq!(client.pending_count(), 2);
        assert_eq!(client.view().len(), 2);

        // 3. Server rejects r2 -> immediately rolled back while r1 stays visible.
        client.reject_mutation(&r2);
        assert_eq!(client.pending_count(), 1);
        assert_eq!(client.view().len(), 1);

        // 4. Server commits r1 (with server-authoritative value) -> atomic overlay clear.
        hub.source_mut().commit_immediate(
            slice.clone(),
            Some(r1),
            vec![RowOp::Upsert {
                table: "tasks".into(),
                id: "t1".into(),
                row: make_row("authoritative", 10),
            }],
        );
        hub.pump(10).unwrap();
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }
        assert_eq!(client.pending_count(), 0);
        assert_eq!(client.view(), hub.source().authoritative_slice(&slice));
    }

    #[test]
    fn expired_cursor_triggers_resync_snapshot_and_clears_settled_optimistic_ops() {
        let slice = SliceId::new("workspace:1");
        let mut hub = SyncHub::new(InMemoryOutbox::new(), 2);
        let mut client = ClientEngine::new();

        hub.connect_client("c1", vec![slice.clone()], 999_999);
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }
        hub.subscribe("c1", client.build_subscriptions(std::slice::from_ref(&slice)));
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }

        // Client goes offline and queues an optimistic write that succeeds on the server.
        hub.disconnect_client("c1");
        let rid = RequestId::new("offline-req");
        let op = RowOp::Upsert {
            table: "tasks".into(),
            id: "offline".into(),
            row: make_row("offline", 1),
        };
        client.mutate_optimistic(rid.clone(), slice.clone(), vec![op.clone()]);
        hub.source_mut()
            .commit_immediate(slice.clone(), Some(rid), vec![op]);

        // Many newer commits happen and outbox retention prunes past client's cursor.
        for i in 2..=10u64 {
            hub.source_mut().commit_immediate(
                slice.clone(),
                None,
                vec![RowOp::Upsert {
                    table: "tasks".into(),
                    id: format!("t{i}"),
                    row: make_row("newer", i),
                }],
            );
        }
        hub.pump(100).unwrap();
        hub.source_mut().prune_before(8);

        // Client reconnects with stale cursor=0 -> gets ResyncRequired + full snapshot.
        hub.connect_client("c1", vec![slice.clone()], 999_999);
        for f in hub.drain_outbound("c1") {
            client.apply_frame(f);
        }
        hub.subscribe("c1", client.build_subscriptions(std::slice::from_ref(&slice)));
        let frames = hub.drain_outbound("c1");
        assert!(frames
            .iter()
            .any(|f| matches!(f, ServerFrame::ResyncRequired { .. })));
        for f in frames {
            client.apply_frame(f);
        }

        assert_eq!(client.pending_count(), 0);
        assert_eq!(client.view(), hub.source().authoritative_slice(&slice));
    }

    #[test]
    fn deterministic_chaos_simulation_100_seeds() {
        for seed in 1..=100u64 {
            run_chaos_simulation(seed, 400);
        }
    }
}

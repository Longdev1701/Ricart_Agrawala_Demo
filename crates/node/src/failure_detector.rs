use crate::app::AppState;
use ra_core::State;
use serde_json::json;
use shared::{
    EpochPropose, EpochProposeAck, EventKind, FaultMode, FdHeartbeat, FdJoin, NodeHealthDto,
    NodeId, ResourceId, INTERNAL_TOKEN_HEADER, MAJORITY_QUORUM,
};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// Spawns background Peer Health probe (every 2s), Monitor Telemetry Heartbeat (every 1s),
/// and FD_LEASE Heartbeat Failure Detector + Majority Epoch Propose loop.
pub fn spawn_background_loops(state: Arc<AppState>) {
    // 1. Peer /health probe (UI display & connectivity matrix ONLY — never alters RA membership!)
    let st_health = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            if !st_health.is_cluster_connected() {
                sleep(Duration::from_millis(800)).await;
                continue;
            }
            let storage_ok = st_health.storage.ping().await;
            st_health
                .storage_reachable
                .store(storage_ok, Ordering::Relaxed);

            let run_id = st_health.current_run_id();
            let fault_snap = st_health.fault.read().await.clone();
            let peer_urls: Vec<(NodeId, String)> = {
                st_health
                    .peers
                    .read()
                    .await
                    .iter()
                    .map(|(&id, p)| (id, p.url.clone()))
                    .collect()
            };

            for (peer_id, url) in peer_urls {
                if fault_snap.is_dead() || fault_snap.blocks_peer(peer_id) {
                    if let Some(p) = st_health.peers.write().await.get_mut(&peer_id) {
                        p.reachable = false;
                        p.rtt_ms = None;
                    }
                    continue;
                }
                let start = Instant::now();
                let res = st_health
                    .http
                    .get(format!("{url}/health"))
                    .timeout(Duration::from_millis(1000))
                    .send()
                    .await;
                let (ok, rtt, run_match) = match res {
                    Ok(r) if r.status().is_success() => {
                        let body = r.json::<NodeHealthDto>().await.ok();
                        let alive = body
                            .as_ref()
                            .map(|h| h.active_fault != shared::FaultKind::Dead)
                            .unwrap_or(true);
                        let matched = body.as_ref().map(|h| h.run_id == run_id).unwrap_or(false);
                        (alive, Some(start.elapsed().as_millis() as u64), matched)
                    }
                    _ => (false, None, false),
                };
                if let Some(p) = st_health.peers.write().await.get_mut(&peer_id) {
                    p.reachable = ok;
                    p.rtt_ms = rtt;
                    p.run_id_match = run_match;
                }
            }
            sleep(Duration::from_secs(2)).await;
        }
    });

    // 2. Monitor Telemetry Heartbeat + FD_LEASE Peer Heartbeat & Majority Epoch loop (1s)
    let st_fd = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(1)).await;

            if !st_fd.is_cluster_connected() {
                continue;
            }

            let fault_snap = st_fd.fault.read().await.clone();
            if fault_snap.is_dead() {
                continue;
            }

            let (run_id, mode, epoch, clock, active_members, held_res, suspect_ms, lease_ms) = {
                let eng = st_fd.engine.lock().expect("engine lock");
                let held: Vec<ResourceId> = eng
                    .resources
                    .iter()
                    .filter(|(_, r)| r.current_state() == State::Held)
                    .map(|(&res, _)| res)
                    .collect();
                (
                    eng.run_id.clone(),
                    eng.membership.mode,
                    eng.membership.epoch,
                    eng.clock.value(),
                    eng.membership
                        .active_members
                        .iter()
                        .copied()
                        .collect::<Vec<_>>(),
                    held,
                    eng.membership.suspect_timeout_ms,
                    eng.membership.lease_ttl_ms,
                )
            };

            // Heartbeat ONLY runs when FD_LEASE is enabled (STRICT_RA and RA_OFF do NOT send heartbeats!)
            if mode != FaultMode::FdLease {
                continue;
            }

            // Emit telemetry heartbeat to Laptop 5 Monitor (FD_LEASE only)
            st_fd.telemetry.emit(
                run_id.clone(),
                epoch,
                clock,
                EventKind::Heartbeat,
                None,
                None,
                None,
                None,
                json!({
                    "active_members": active_members,
                    "fault_mode": mode,
                }),
            );

            // Send FD Heartbeat to all non-blocked peers
            let peer_list: Vec<(NodeId, String)> = st_fd
                .peers
                .read()
                .await
                .iter()
                .map(|(&id, p)| (id, p.url.clone()))
                .collect();

            for (peer_id, url) in &peer_list {
                if fault_snap.blocks_peer(*peer_id) {
                    continue;
                }
                let hb = FdHeartbeat {
                    run_id: run_id.clone(),
                    sender_id: st_fd.node_id(),
                    receiver_id: *peer_id,
                    epoch,
                    clock,
                    active_members: active_members.clone(),
                    held_resources: held_res.clone(),
                };
                let http = st_fd.http.clone();
                let token = st_fd.config.internal_token.clone();
                let endpoint = format!("{url}/internal/fd/heartbeat");
                tokio::spawn(async move {
                    let _ = http
                        .post(&endpoint)
                        .header(INTERNAL_TOKEN_HEADER, &token)
                        .json(&hb)
                        .timeout(Duration::from_millis(800))
                        .send()
                        .await;
                });
            }

            // Evaluate suspected dead peers (> suspect_timeout_ms without heartbeat)
            let mut newly_suspected: Vec<(NodeId, bool)> = Vec::new();
            {
                let mut peers = st_fd.peers.write().await;
                for (&peer_id, p) in peers.iter_mut() {
                    if !active_members.contains(&peer_id) {
                        continue;
                    }
                    let elapsed = p.last_heartbeat_at.elapsed().as_millis() as u64;
                    if elapsed >= suspect_ms {
                        let may_hold_cs = !p.held_resources.is_empty();
                        if !p.suspected {
                            p.suspected = true;
                            st_fd.push_local_log(
                                clock,
                                "FD_SUSPECT",
                                format!(
                                    "Heartbeat N{} quá {}ms → SUSPECTED_DEAD",
                                    peer_id, suspect_ms
                                ),
                            );
                            st_fd.telemetry.emit(
                                run_id.clone(),
                                epoch,
                                clock,
                                EventKind::PeerSuspected,
                                None,
                                None,
                                Some(peer_id),
                                None,
                                json!({ "elapsed_ms": elapsed, "may_hold_cs": may_hold_cs }),
                            );
                        }
                        // If suspected peer may be HELD (Scenario B), wait full T_suspect + T_lease before proposing epoch change!
                        let required_wait = if may_hold_cs {
                            suspect_ms + lease_ms
                        } else {
                            suspect_ms + 500
                        };
                        if elapsed >= required_wait {
                            newly_suspected.push((peer_id, may_hold_cs));
                        }
                    }
                }
            }

            // Never unilaterally evict a peer — propose Epoch View Change requiring Majority >= 3/4!
            for (dead_peer, was_held) in newly_suspected {
                propose_epoch_exclusion(&st_fd, dead_peer, was_held).await;
            }
        }
    });
}

async fn propose_epoch_exclusion(state: &Arc<AppState>, suspected_peer: NodeId, was_held: bool) {
    let (run_id, cur_epoch, mut proposed_set, clk) = {
        let eng = state.engine.lock().expect("engine lock");
        if eng.membership.mode != FaultMode::FdLease
            || !eng.membership.active_members.contains(&suspected_peer)
        {
            return;
        }
        (
            eng.run_id.clone(),
            eng.membership.epoch,
            eng.membership.active_members.clone(),
            eng.clock.value(),
        )
    };

    proposed_set.remove(&suspected_peer);
    if proposed_set.len() < MAJORITY_QUORUM {
        // Cannot form a majority -> stay safe, do NOT change epoch!
        return;
    }

    let proposed_epoch = cur_epoch + 1;
    let proposed_vec: Vec<NodeId> = proposed_set.iter().copied().collect();
    let reason = if was_held {
        format!("Thu hồi CS sau Lease TTL, loại N{suspected_peer}")
    } else {
        format!("Heartbeat FD loại N{suspected_peer}")
    };

    let fault_snap = state.fault.read().await.clone();
    let mut votes: usize = 1; // self vote

    let peers_snapshot: Vec<(NodeId, String)> = state
        .peers
        .read()
        .await
        .iter()
        .filter(|(&id, _)| proposed_set.contains(&id))
        .map(|(&id, p)| (id, p.url.clone()))
        .collect();

    for (peer_id, url) in peers_snapshot {
        if fault_snap.blocks_peer(peer_id) {
            continue;
        }
        let prop = EpochPropose {
            run_id: run_id.clone(),
            proposer_id: state.node_id(),
            receiver_id: peer_id,
            proposed_epoch,
            proposed_members: proposed_vec.clone(),
            suspected_peer,
            reason: reason.clone(),
        };
        let res = state
            .http
            .post(format!("{url}/internal/fd/epoch-propose"))
            .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
            .json(&prop)
            .timeout(Duration::from_millis(1200))
            .send()
            .await;
        if let Ok(r) = res {
            if let Ok(ack) = r.json::<EpochProposeAck>().await {
                if ack.accepted {
                    votes += 1;
                }
            }
        }
    }

    if votes >= MAJORITY_QUORUM {
        let actions = {
            let mut eng = state.engine.lock().expect("engine lock");
            eng.apply_epoch_change(proposed_epoch, proposed_set.clone(), &reason)
        };
        if !actions.is_empty() {
            state.push_local_log(
                clk,
                "EPOCH_CHG",
                format!(
                    "Đa số ({votes}/4 ≥ 3) tăng Epoch {proposed_epoch}: loại N{suspected_peer}"
                ),
            );
            state.dispatch_actions(actions);
        }
    }
}

/// Runs Dynamic Re-join Protocol Step 1 -> broadcasts JOIN(k) to all configured peers.
pub async fn start_dynamic_rejoin(state: Arc<AppState>) {
    let (run_id, actions, clk) = {
        let mut eng = state.engine.lock().expect("engine lock");
        let acts = eng.begin_rejoin();
        (eng.run_id.clone(), acts, eng.clock.value())
    };
    state.push_local_log(
        clk,
        "JOIN_SENT",
        format!(
            "Bước 1 Dynamic Re-join (is_synced=false): phát JOIN({}) tới tất cả peer",
            state.node_id()
        ),
    );
    state.dispatch_actions(actions);

    let peers: Vec<(NodeId, String)> = state
        .peers
        .read()
        .await
        .iter()
        .map(|(&id, p)| (id, p.url.clone()))
        .collect();

    for (peer_id, url) in peers {
        let msg = FdJoin {
            run_id: run_id.clone(),
            joining_node: state.node_id(),
            receiver_id: peer_id,
        };
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        tokio::spawn(async move {
            let _ = http
                .post(format!("{url}/internal/fd/join"))
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&msg)
                .timeout(Duration::from_millis(1500))
                .send()
                .await;
        });
    }
}

pub fn new_members_set(vec: &[NodeId]) -> BTreeSet<NodeId> {
    vec.iter().copied().collect()
}

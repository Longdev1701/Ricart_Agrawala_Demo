use crate::app::{lock_or_recover, AppState};
use ra_core::State;
use serde_json::json;
use shared::{
    EpochCommit, EpochPropose, EpochProposeAck, EventKind, FaultMode, FdHeartbeat, FdJoin,
    NodeHealthDto, NodeId, ResourceId, INTERNAL_TOKEN_HEADER, MAJORITY_QUORUM,
};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

struct InflightGuard(Arc<AppState>);
impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.epoch_propose_inflight.store(false, Ordering::SeqCst);
    }
}

/// Spawns background Peer Health probe (every 2s), Monitor Telemetry Heartbeat (every 1s),
/// and FD_LEASE Heartbeat Failure Detector + 2-Phase Majority Epoch Consensus loop.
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
            let peer_urls: Vec<(NodeId, String)> = st_health
                .peers
                .read()
                .await
                .iter()
                .map(|(&id, p)| (id, p.url.clone()))
                .collect();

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
                            .map(|h| {
                                h.node_id == peer_id && h.active_fault != shared::FaultKind::Dead
                            })
                            .unwrap_or(false);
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

    // 2. Monitor Telemetry Heartbeat + FD_LEASE Peer Heartbeat & 2-Phase Majority Epoch loop (1s)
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

            let (
                run_id,
                mode,
                is_synced,
                epoch,
                clock,
                active_members,
                epoch_voters,
                held_res,
                suspect_ms,
                lease_ms,
            ) = {
                let eng = lock_or_recover(&st_fd.engine);
                let held: Vec<ResourceId> = eng
                    .resources
                    .iter()
                    .filter(|(_, r)| r.current_state() == State::Held)
                    .map(|(&res, _)| res)
                    .collect();
                (
                    eng.run_id.clone(),
                    eng.membership.mode,
                    eng.membership.is_synced,
                    eng.membership.epoch,
                    eng.clock.value(),
                    eng.membership
                        .active_members
                        .iter()
                        .copied()
                        .collect::<Vec<_>>(),
                    eng.membership
                        .epoch_voters
                        .iter()
                        .copied()
                        .collect::<Vec<_>>(),
                    held,
                    eng.membership.suspect_timeout_ms,
                    eng.membership.lease_ttl_ms,
                )
            };

            // Heartbeat ONLY runs when FD_LEASE is enabled (STRICT_RA and RA_OFF do NOT send heartbeats!)
            // Also do NOT emit heartbeats while `!is_synced` (during Dynamic Re-join #23).
            if mode != FaultMode::FdLease || !is_synced {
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

            // Send FD Heartbeat to all non-blocked peers, applying fault delay/drop (#25)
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
                    epoch_voters: epoch_voters.clone(),
                    held_resources: held_res.clone(),
                };
                let http = st_fd.http.clone();
                let token = st_fd.config.internal_token.clone();
                let endpoint = format!("{url}/internal/fd/heartbeat");
                let fault_for_hb = fault_snap.clone();
                tokio::spawn(async move {
                    if fault_for_hb.delay_ms > 0 {
                        sleep(Duration::from_millis(fault_for_hb.delay_ms)).await;
                    }
                    if fault_for_hb.should_drop_packet() {
                        return;
                    }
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
                        // Bug #20: Check BOTH last heartbeat held_resources AND recent REPLY grants
                        // so a peer that entered HELD between two 1s heartbeats STILL gets full T_lease!
                        let recently_granted = p
                            .last_reply_granted_at
                            .map(|t| {
                                (t.elapsed().as_millis() as u64) <= suspect_ms + lease_ms + 2000
                            })
                            .unwrap_or(false);
                        let may_hold_cs = !p.held_resources.is_empty() || recently_granted;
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

            // Spawn 2-Phase Epoch Consensus asynchronously so this 1s Heartbeat loop NEVER stalls (#25)!
            if let Some((dead_peer, was_held)) = newly_suspected.into_iter().next() {
                if st_fd
                    .epoch_propose_inflight
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    let st_prop = Arc::clone(&st_fd);
                    tokio::spawn(async move {
                        let _guard = InflightGuard(Arc::clone(&st_prop));
                        propose_epoch_exclusion(&st_prop, dead_peer, was_held).await;
                    });
                }
            }
        }
    });
}

/// 2-Phase Majority Epoch Consensus (#07, #25):
/// - Phase 1 (Vote): parallel fan-out `/internal/fd/epoch-propose` (voters vote only, no epoch mutation).
/// - Phase 2 (Commit): ONLY when `voters.len() >= MAJORITY_QUORUM` (3/4), commit locally and
///   fan-out `/internal/fd/epoch-commit` with quorum proof `voters`.
async fn propose_epoch_exclusion(state: &Arc<AppState>, suspected_peer: NodeId, was_held: bool) {
    let self_id = state.node_id();
    let (run_id, cur_epoch, mut proposed_set, clk) = {
        let eng = lock_or_recover(&state.engine);
        if eng.membership.mode != FaultMode::FdLease
            || !eng.membership.is_synced
            || !eng.membership.active_members.contains(&self_id)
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
    if fault_snap.is_dead() {
        return;
    }

    let peers_snapshot: Vec<(NodeId, String)> = state
        .peers
        .read()
        .await
        .iter()
        .filter(|(&id, _)| proposed_set.contains(&id))
        .map(|(&id, p)| (id, p.url.clone()))
        .collect();

    // Phase 1: Fan-out propose votes in parallel (#25)
    let mut handles = Vec::with_capacity(peers_snapshot.len());
    for (peer_id, url) in peers_snapshot.clone() {
        if fault_snap.blocks_peer(peer_id) {
            continue;
        }
        let prop = EpochPropose {
            run_id: run_id.clone(),
            proposer_id: self_id,
            receiver_id: peer_id,
            proposed_epoch,
            proposed_members: proposed_vec.clone(),
            suspected_peer,
            reason: reason.clone(),
        };
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        handles.push(tokio::spawn(async move {
            let res = http
                .post(format!("{url}/internal/fd/epoch-propose"))
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&prop)
                .timeout(Duration::from_millis(1200))
                .send()
                .await;
            if let Ok(r) = res {
                if r.status().is_success() {
                    if let Ok(ack) = r.json::<EpochProposeAck>().await {
                        if ack.accepted && ack.voter_id == peer_id {
                            return Some(peer_id);
                        }
                    }
                }
            }
            None
        }));
    }

    let mut voters: BTreeSet<NodeId> = BTreeSet::new();
    voters.insert(self_id);
    for h in handles {
        if let Ok(Some(voter_id)) = h.await {
            voters.insert(voter_id);
        }
    }

    // Phase 2: Commit ONLY if strict majority (>= 3/4 unique voters) agreed (#07)
    if voters.len() >= MAJORITY_QUORUM {
        let (eng_run_id, actions) = {
            let mut eng = lock_or_recover(&state.engine);
            if eng.run_id != run_id || eng.membership.epoch != cur_epoch {
                return;
            }
            let acts = eng.apply_epoch_change(
                proposed_epoch,
                proposed_set.clone(),
                voters.clone(),
                &reason,
            );
            (eng.run_id.clone(), acts)
        };
        if !actions.is_empty() {
            state.cached_epoch.store(proposed_epoch, Ordering::Relaxed);
            state.push_local_log(
                clk,
                "EPOCH_CHG",
                format!(
                    "Đa số ({}/4 ≥ 3) tăng Epoch {proposed_epoch}: loại N{suspected_peer}",
                    voters.len()
                ),
            );
            state.dispatch_actions(eng_run_id, actions);

            let voters_vec: Vec<NodeId> = voters.iter().copied().collect();
            for (peer_id, url) in peers_snapshot {
                if fault_snap.blocks_peer(peer_id) {
                    continue;
                }
                let http = state.http.clone();
                let token = state.config.internal_token.clone();
                let c = EpochCommit {
                    run_id: run_id.clone(),
                    proposer_id: self_id,
                    receiver_id: peer_id,
                    committed_epoch: proposed_epoch,
                    committed_members: proposed_vec.clone(),
                    voters: voters_vec.clone(),
                    reason: reason.clone(),
                };
                tokio::spawn(async move {
                    let _ = http
                        .post(format!("{url}/internal/fd/epoch-commit"))
                        .header(INTERNAL_TOKEN_HEADER, &token)
                        .json(&c)
                        .timeout(Duration::from_millis(1200))
                        .send()
                        .await;
                });
            }
        }
    }
}

struct RejoinInflightGuard(Arc<AppState>);
impl Drop for RejoinInflightGuard {
    fn drop(&mut self) {
        self.0.rejoin_inflight.store(false, Ordering::SeqCst);
    }
}

/// Runs Dynamic Re-join Protocol Step 1 -> resets stale FD timestamps and broadcasts `JOIN(k)`
/// with bounded retry until `is_synced == true` (#23).
/// Serialized with `rejoin_inflight` so late Epoch heartbeats never spawn a duplicate loop
/// that wipes `join_acks` mid-rejoin!
pub async fn start_dynamic_rejoin(state: Arc<AppState>) {
    if state.fault.read().await.is_dead() {
        return;
    }
    if state
        .rejoin_inflight
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    let _guard = RejoinInflightGuard(Arc::clone(&state));

    // Reset stale heartbeat timers so the reviving node does not falsely suspect alive peers (#23)
    let now = Instant::now();
    *lock_or_recover(&state.fd_started_at) = now;
    for p in state.peers.write().await.values_mut() {
        p.last_heartbeat_at = now;
        p.suspected = false;
        p.held_resources.clear();
        p.last_reply_granted_at = None;
    }

    let (run_id, actions, clk) = {
        let mut eng = lock_or_recover(&state.engine);
        if eng.membership.mode != FaultMode::FdLease {
            return;
        }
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
    state.dispatch_actions(run_id.clone(), actions);

    // Retry JOIN periodically until synced, session changes, or fault becomes DEAD (#23)
    for attempt in 0u32..20 {
        let (still_needs_sync, still_fd) = {
            let eng = lock_or_recover(&state.engine);
            (
                eng.run_id == run_id && !eng.membership.is_synced,
                eng.membership.mode == FaultMode::FdLease,
            )
        };
        if !still_needs_sync || !still_fd {
            return;
        }
        let fault_snap = state.fault.read().await.clone();
        if fault_snap.is_dead() {
            return;
        }

        let peers: Vec<(NodeId, String)> = state
            .peers
            .read()
            .await
            .iter()
            .map(|(&id, p)| (id, p.url.clone()))
            .collect();

        if peers.is_empty() {
            state.push_local_log(
                clk,
                "JOIN_ERR",
                "Không có peer nào trong danh bạ LAN để gửi JOIN — kiểm tra kết nối Monitor!"
                    .into(),
            );
            return;
        }

        let self_id = state.node_id();
        for (peer_id, url) in peers {
            if fault_snap.blocks_peer(peer_id) {
                continue;
            }
            let msg = FdJoin {
                run_id: run_id.clone(),
                joining_node: self_id,
                receiver_id: peer_id,
            };
            let st_clone = Arc::clone(&state);
            tokio::spawn(async move {
                let res = st_clone
                    .http
                    .post(format!("{url}/internal/fd/join"))
                    .header(INTERNAL_TOKEN_HEADER, &st_clone.config.internal_token)
                    .json(&msg)
                    .timeout(Duration::from_millis(1500))
                    .send()
                    .await;
                let log_now = matches!(attempt, 0 | 3 | 8 | 15);
                match res {
                    Ok(r) if r.status().is_success() => {}
                    Ok(r) if log_now => {
                        let status_code = r.status();
                        let body = r.text().await.unwrap_or_default();
                        let c = lock_or_recover(&st_clone.engine).clock.value();
                        st_clone.push_local_log(
                            c,
                            "JOIN_ERR",
                            format!(
                                "Gửi JOIN({self_id}) → N{peer_id} bị từ chối HTTP {status_code} ({body}) — thử lại..."
                            ),
                        );
                    }
                    Err(e) if log_now => {
                        let c = lock_or_recover(&st_clone.engine).clock.value();
                        st_clone.push_local_log(
                            c,
                            "JOIN_ERR",
                            format!(
                                "Không gửi được JOIN({self_id}) → N{peer_id} ({url}): {e} — thử lại..."
                            ),
                        );
                    }
                    _ => {}
                }
            });
        }

        if attempt < 19 {
            sleep(Duration::from_millis(1200)).await;
        }
    }
}

pub fn new_members_set(vec: &[NodeId]) -> BTreeSet<NodeId> {
    vec.iter()
        .copied()
        .filter(|id| (1..=4).contains(id))
        .collect()
}

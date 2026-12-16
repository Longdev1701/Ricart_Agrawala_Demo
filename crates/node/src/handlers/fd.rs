use crate::app::{lock_or_recover, AppState};
use crate::failure_detector::{
    is_peer_eligible_to_evict, new_members_set, run_two_phase_epoch_consensus,
    start_dynamic_rejoin, EpochProposeInflightGuard,
};
use crate::handlers::verify_peer_envelope;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use ra_core::RaError;
use serde_json::json;
use shared::{
    is_valid_node_id, EpochCommit, EpochProposalKind, EpochPropose, EpochProposeAck, FaultMode,
    FdHeartbeat, FdJoin, FdJoinAck, RejoinRequired, INTERNAL_TOKEN_HEADER, MAJORITY_QUORUM,
};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

// ================= INTERNAL FD_LEASE & DYNAMIC RE-JOIN HANDLERS =================

pub async fn internal_fd_heartbeat(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(hb): Json<FdHeartbeat>,
) -> impl IntoResponse {
    if let Err(err) =
        verify_peer_envelope(&state, &headers, &hb.run_id, hb.sender_id, hb.receiver_id)
    {
        return err.into_response();
    }
    let self_id = state.node_id();
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(hb.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if lock_or_recover(&state.engine).membership().mode != FaultMode::FdLease {
        return StatusCode::NO_CONTENT.into_response();
    }

    if let Some(p) = state.peers.write().await.get_mut(&hb.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
        p.held_resources = hb.held_resources;
    }

    // Adopt higher epoch from Heartbeat ONLY when accompanied by valid Quorum Proof (>= 3 unique valid voters).
    // Skip adopting old-epoch heartbeats while already running Dynamic Re-join (`!is_synced`).
    let valid_members = new_members_set(&hb.active_members);
    let valid_voters = new_members_set(&hb.epoch_voters);
    if valid_members.len() >= MAJORITY_QUORUM && valid_voters.len() >= MAJORITY_QUORUM {
        let (run_id, actions, should_trigger_rejoin) = {
            let mut eng = lock_or_recover(&state.engine);
            let m = eng.membership();
            let was_synced = m.is_synced;
            if m.mode == FaultMode::FdLease && was_synced && hb.epoch > m.epoch {
                let excluded = !valid_members.contains(&self_id);
                let acts = eng
                    .apply_epoch_change(
                        hb.epoch,
                        valid_members,
                        valid_voters,
                        "Đồng bộ Epoch từ Heartbeat (Quorum Proof)",
                    )
                    .unwrap_or_default();
                (eng.run_id().to_string(), acts, excluded)
            } else {
                eng.merge_same_epoch_voters(hb.epoch, valid_voters);
                (eng.run_id().to_string(), Vec::new(), false)
            }
        };
        if !actions.is_empty() {
            state.cached_epoch.store(hb.epoch, Ordering::Relaxed);
            state.has_ever_reached_quorum.store(true, Ordering::SeqCst);
            state.dispatch_actions(run_id, actions);
            if should_trigger_rejoin {
                let st = Arc::clone(&state);
                tokio::spawn(async move {
                    start_dynamic_rejoin(st).await;
                });
            }
        }
    }

    StatusCode::ACCEPTED.into_response()
}

/// Phase 1 of 2-Phase Majority Epoch Consensus supporting BOTH `Evict` and `Join`:
/// - ONLY votes (NEVER mutates local epoch).
/// - Persists Paxos-style promise atomically via `eng.record_epoch_vote` so this node votes for
///   at most ONE `proposed_members` view per `proposed_epoch`.
/// - For `Evict`: checks shared `is_peer_eligible_to_evict` (Heartbeat `p.suspected` + Lease TTL).
/// - For `Join`: verifies `joining_node` is valid, not yet in `active_members`, and
///   `proposed_set == active_members U {joining_node}` with `>= MAJORITY_QUORUM`.
pub async fn internal_fd_epoch_propose(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(prop): Json<EpochPropose>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &prop.run_id,
        prop.proposer_id,
        prop.receiver_id,
    ) {
        return err.into_response();
    }
    let self_id = state.node_id();
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(prop.proposer_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    if !is_valid_node_id(prop.suspected_peer) || prop.suspected_peer == self_id {
        let cur_epoch = lock_or_recover(&state.engine).membership().epoch;
        return (
            StatusCode::OK,
            Json(EpochProposeAck {
                accepted: false,
                voter_id: self_id,
                current_epoch: cur_epoch,
            }),
        )
            .into_response();
    }

    let proposed_set = new_members_set(&prop.proposed_members);

    let (suspect_ms, lease_ms) = {
        let cfg = state.demo_cfg.read().await;
        (cfg.suspect_timeout_ms, cfg.lease_ttl_ms)
    };

    // For Evict proposals, check Heartbeat FD suspect & Lease wait window BEFORE locking engine.
    let peer_eligible_to_evict = if prop.proposal_kind == EpochProposalKind::Evict {
        state
            .peers
            .read()
            .await
            .get(&prop.suspected_peer)
            .map(|p| is_peer_eligible_to_evict(p, suspect_ms, lease_ms, 0).0)
            .unwrap_or(false)
    } else {
        false
    };

    let (accepted, cur_epoch) = {
        let mut eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        let cur_epoch = m.epoch;
        let basic_ok = m.mode == FaultMode::FdLease
            && m.is_synced
            && m.active_members.contains(&self_id)
            && prop.proposed_epoch == cur_epoch.saturating_add(1)
            && proposed_set.len() >= MAJORITY_QUORUM
            && proposed_set.contains(&self_id);

        let kind_ok = if !basic_ok {
            false
        } else {
            match prop.proposal_kind {
                EpochProposalKind::Evict => {
                    let has_suspected = m.active_members.contains(&prop.suspected_peer);
                    let mut expected = m.active_members.clone();
                    expected.remove(&prop.suspected_peer);
                    has_suspected
                        && peer_eligible_to_evict
                        && !proposed_set.contains(&prop.suspected_peer)
                        && proposed_set == expected
                }
                EpochProposalKind::Join => {
                    let not_yet_member = !m.active_members.contains(&prop.suspected_peer);
                    let mut expected = m.active_members.clone();
                    expected.insert(prop.suspected_peer);
                    not_yet_member && proposed_set == expected
                }
            }
        };

        let promised = if kind_ok {
            eng.record_epoch_vote(prop.proposed_epoch, &proposed_set)
        } else {
            false
        };
        (promised, cur_epoch)
    };

    (
        StatusCode::OK,
        Json(EpochProposeAck {
            accepted,
            voter_id: self_id,
            current_epoch: cur_epoch,
        }),
    )
        .into_response()
}

/// Phase 2 of 2-Phase Majority Epoch Consensus:
/// Commits a new Epoch ONLY when `voters` contains `>= MAJORITY_QUORUM` (3/4) unique valid NodeIds.
pub async fn internal_fd_epoch_commit(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(commit): Json<EpochCommit>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &commit.run_id,
        commit.proposer_id,
        commit.receiver_id,
    ) {
        return err.into_response();
    }
    let self_id = state.node_id();
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(commit.proposer_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    let valid_members = new_members_set(&commit.committed_members);
    let valid_voters = new_members_set(&commit.voters);
    if valid_members.len() < MAJORITY_QUORUM || valid_voters.len() < MAJORITY_QUORUM {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INSUFFICIENT_QUORUM_PROOF" })),
        )
            .into_response();
    }

    let (run_id, clk, actions, should_trigger_rejoin) = {
        let mut eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        let was_synced = m.is_synced;
        if m.mode == FaultMode::FdLease && commit.committed_epoch > m.epoch {
            let excluded = was_synced && !valid_members.contains(&self_id);
            let acts = eng
                .apply_epoch_change(
                    commit.committed_epoch,
                    valid_members,
                    valid_voters,
                    &commit.reason,
                )
                .unwrap_or_default();
            (eng.run_id().to_string(), eng.clock(), acts, excluded)
        } else {
            (eng.run_id().to_string(), eng.clock(), Vec::new(), false)
        }
    };

    if !actions.is_empty() {
        state
            .cached_epoch
            .store(commit.committed_epoch, Ordering::Relaxed);
        state.has_ever_reached_quorum.store(true, Ordering::SeqCst);
        state.push_local_log(
            clk,
            "EPOCH_CHG",
            format!(
                "Commit Epoch {} từ N{} ({})",
                commit.committed_epoch, commit.proposer_id, commit.reason
            ),
        );
        state.dispatch_actions(run_id, actions);
        if should_trigger_rejoin {
            let st = Arc::clone(&state);
            tokio::spawn(async move {
                start_dynamic_rejoin(st).await;
            });
        }
    }

    (StatusCode::ACCEPTED, Json(json!({ "committed": true }))).into_response()
}

pub async fn internal_fd_join(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(join_msg): Json<FdJoin>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &join_msg.run_id,
        join_msg.joining_node,
        join_msg.receiver_id,
    ) {
        return err.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(join_msg.joining_node) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    // Clear suspected state for the joining node FIRST (receiving JOIN proves it is alive)
    // so a 2-alive + 1-reviving cluster (>= 3 majority) never deadlocks on has_live_quorum.
    if let Some(p) = state.peers.write().await.get_mut(&join_msg.joining_node) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }
    if !state
        .has_live_quorum_with(Some(join_msg.joining_node))
        .await
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PARTITION_BLOCKED_MINORITY" })),
        )
            .into_response();
    }

    let first_attempt = {
        let mut eng = lock_or_recover(&state.engine);
        let r = eng.handle_peer_join(join_msg.joining_node, join_msg.rejoin_nonce);
        (r, eng.run_id().to_string())
    };

    let (ack, actions, run_id) = match first_attempt {
        (Ok((ack, actions)), run_id) => (ack, actions, run_id),
        (Err(RaError::MemberNotInActiveEpoch), _) => {
            // Joining node was evicted from active_members: run 2-phase majority Join consensus first!
            if state
                .epoch_propose_inflight
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": "EPOCH_CONSENSUS_INFLIGHT" })),
                )
                    .into_response();
            }
            let committed = {
                let _guard = EpochProposeInflightGuard(Arc::clone(&state));
                run_two_phase_epoch_consensus(
                    &state,
                    EpochProposalKind::Join,
                    join_msg.joining_node,
                    format!("Đồng thuận tái gia nhập N{}", join_msg.joining_node),
                )
                .await
            };
            if !committed {
                // Another peer may have committed the same epoch concurrently; try handle_peer_join anyway.
                let retry = {
                    let mut eng = lock_or_recover(&state.engine);
                    let r = eng.handle_peer_join(join_msg.joining_node, join_msg.rejoin_nonce);
                    (r, eng.run_id().to_string())
                };
                match retry {
                    (Ok((ack, actions)), run_id) => (ack, actions, run_id),
                    (
                        Err(
                            RaError::MemberNotInActiveEpoch
                            | RaError::NotSynced
                            | RaError::MinorityBlocked,
                        ),
                        _,
                    ) => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "JOIN_CONSENSUS_RETRY" })),
                        )
                            .into_response();
                    }
                    (Err(e), _) => {
                        return (
                            StatusCode::CONFLICT,
                            Json(json!({ "error": format!("{e}") })),
                        )
                            .into_response();
                    }
                }
            } else {
                let second_attempt = {
                    let mut eng = lock_or_recover(&state.engine);
                    let r = eng.handle_peer_join(join_msg.joining_node, join_msg.rejoin_nonce);
                    (r, eng.run_id().to_string())
                };
                match second_attempt {
                    (Ok((ack, actions)), run_id) => (ack, actions, run_id),
                    (
                        Err(
                            RaError::NotSynced
                            | RaError::MinorityBlocked
                            | RaError::MemberNotInActiveEpoch,
                        ),
                        _,
                    ) => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "JOIN_CONSENSUS_RETRY" })),
                        )
                            .into_response();
                    }
                    (Err(e), _) => {
                        return (
                            StatusCode::CONFLICT,
                            Json(json!({ "error": format!("{e}") })),
                        )
                            .into_response();
                    }
                }
            }
        }
        (Err(RaError::NotSynced | RaError::MinorityBlocked), _) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "PEER_NOT_READY_FOR_JOIN" })),
            )
                .into_response();
        }
        (Err(e), _) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("{e}") })),
            )
                .into_response();
        }
    };

    state.cached_epoch.store(ack.epoch, Ordering::Relaxed);
    state.push_local_log(
        ack.clock,
        "JOIN_ACK",
        format!(
            "Bước 2: Nhận JOIN({}) → Epoch {}, gửi JOIN_ACK tới N{} trước rồi mới gửi REQUEST bù",
            join_msg.joining_node, ack.epoch, join_msg.joining_node
        ),
    );

    // Deliver and AWAIT POST /internal/fd/join-ack (with short retry) BEFORE dispatching catch-up REQUESTs.
    if let Some(url) = state
        .peers
        .read()
        .await
        .get(&join_msg.joining_node)
        .map(|p| p.url.clone())
    {
        for attempt in 0u32..3 {
            let sent = state
                .http
                .post(format!("{url}/internal/fd/join-ack"))
                .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
                .json(&ack)
                .timeout(Duration::from_millis(1200))
                .send()
                .await;
            if matches!(sent, Ok(r) if r.status().is_success()) {
                break;
            }
            if attempt < 2 {
                sleep(Duration::from_millis(200)).await;
            }
        }
    }

    state.dispatch_actions(run_id, actions);
    StatusCode::ACCEPTED.into_response()
}

pub async fn internal_fd_join_ack(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(ack): Json<FdJoinAck>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &ack.run_id,
        ack.sender_id,
        ack.receiver_id,
    ) {
        return err.into_response();
    }
    let self_id = state.node_id();
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(ack.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    let (result, run_id, was_synced, became_synced, clk, ep, ack_count, expected_acks) = {
        let mut eng = lock_or_recover(&state.engine);
        let prev_synced = eng.membership().is_synced;
        let res = eng.on_join_ack(&ack);
        let m = eng.membership();
        (
            res,
            eng.run_id().to_string(),
            prev_synced,
            !prev_synced && m.is_synced,
            eng.clock(),
            m.epoch,
            m.join_acks.len(),
            m.expected_replies(self_id),
        )
    };
    let actions = match result {
        Ok(acts) => acts,
        Err(RaError::MinorityBlocked) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "INSUFFICIENT_JOIN_QUORUM" })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("{e}") })),
            )
                .into_response();
        }
    };

    if let Some(p) = state.peers.write().await.get_mut(&ack.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }
    state.cached_epoch.store(ep, Ordering::Relaxed);
    if became_synced {
        state.has_ever_reached_quorum.store(true, Ordering::SeqCst);
        state.push_local_log(
            clk,
            "SYNCED",
            format!(
                "Bước 3-4: Nhận đủ {ack_count}/{expected_acks} JOIN_ACK (mới nhất từ N{}) → Clock={clk}, Epoch={ep}, bật is_synced=true",
                ack.sender_id
            ),
        );
    } else if !was_synced {
        state.push_local_log(
            clk,
            "JOIN_ACK",
            format!(
                "Bước 3: Nhận JOIN_ACK từ N{} (Ep {ep}, clk={clk}) — tiến độ {ack_count}/{expected_acks} ACK",
                ack.sender_id
            ),
        );
    }
    state.dispatch_actions(run_id, actions);
    StatusCode::ACCEPTED.into_response()
}

pub async fn internal_fd_rejoin_required(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(msg): Json<RejoinRequired>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &msg.run_id,
        msg.sender_id,
        msg.receiver_id,
    ) {
        return err.into_response();
    }
    let self_id = state.node_id();
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(msg.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    // Only trigger rejoin if in FD_LEASE, currently is_synced (prevents duplicate wipe),
    // AND either peer's epoch is ahead OR we are not in peer's active_members.
    let (should_rejoin, clk) = {
        let eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        let ok = m.mode == FaultMode::FdLease
            && m.is_synced
            && (msg.current_epoch > m.epoch || !msg.active_members.contains(&self_id));
        (ok, eng.clock())
    };
    if !should_rejoin {
        return StatusCode::ACCEPTED.into_response();
    }

    state.push_local_log(
        clk,
        "REJOIN_REQ",
        format!(
            "Nhận REJOIN_REQUIRED từ N{} (Ep {}) → quay về Bước 1 Dynamic Re-join",
            msg.sender_id, msg.current_epoch
        ),
    );
    let st = Arc::clone(&state);
    tokio::spawn(async move {
        start_dynamic_rejoin(st).await;
    });
    StatusCode::ACCEPTED.into_response()
}

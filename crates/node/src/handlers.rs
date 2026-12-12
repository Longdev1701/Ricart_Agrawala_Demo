use crate::app::{
    lock_or_recover, write_or_recover, AppState, PeerRuntimeState, MAX_ACTIVE_INFLIGHT_JOBS,
    MAX_JOBS_PER_SESSION,
};
use crate::booking::run_booking_job;
use crate::failure_detector::{new_members_set, start_dynamic_rejoin};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use ra_core::{Action, RaError, State as RaState};
use serde::Deserialize;
use serde_json::json;
use shared::{
    compute_booking_payload_hash_batch, validate_internal_envelope, BookingJobRecord,
    ClusterConnectRequest, ClusterRegisterRequest, ClusterRegisterResponse,
    ClusterSyncPeersRequest, CreateBookingAccepted, CreateBookingRequest, CsConfigRequest,
    DemoResetRequest, EpochCommit, EpochPropose, EpochProposeAck, EventKind, FaultKind, FaultMode,
    FdHeartbeat, FdJoin, FdJoinAck, JobStatus, NodeFaultRequest, NodeHealthDto, NodeId,
    NodeStatusDto, ProtocolError, RaReply, RaRequest, RejoinRequired, ResourceId,
    ResourceStatusDto, StorageSandboxRequest, TestPrepareRequest, TestSandboxRequest,
    TestStartRequest, INTERNAL_TOKEN_HEADER, MAJORITY_QUORUM,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

fn extract_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(INTERNAL_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
}

fn check_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if !expected.trim().is_empty() && extract_token(headers) == Some(expected) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
}

fn map_protocol_err(err: ProtocolError) -> (StatusCode, Json<serde_json::Value>) {
    match err {
        ProtocolError::Unauthorized => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ),
        ProtocolError::RunIdMismatch { .. } => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        ),
        ProtocolError::InvalidSender(_) | ProtocolError::ReceiverMismatch { .. } => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_ENVELOPE" })),
        ),
    }
}

// ================= PUBLIC HEALTH & CATALOG PROXIES =================

pub async fn health(State(state): State<Arc<AppState>>) -> Json<NodeHealthDto> {
    let (run_id, epoch, fault_mode, is_synced) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.run_id.clone(),
            eng.membership.epoch,
            eng.membership.mode,
            eng.membership.is_synced,
        )
    };
    let active_fault = state.fault.read().await.kind;
    let peer_health: HashMap<NodeId, bool> = state
        .peers
        .read()
        .await
        .iter()
        .map(|(&id, p)| (id, p.reachable && active_fault != FaultKind::Dead))
        .collect();

    Json(NodeHealthDto {
        node_id: state.node_id(),
        node_label: state.node_label(),
        run_id,
        epoch,
        fault_mode,
        active_fault,
        is_synced,
        storage_reachable: state.storage_reachable.load(Ordering::Relaxed),
        peer_health,
    })
}

pub async fn list_movies(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    match state.storage.list_movies().await {
        Ok(m) => (StatusCode::OK, Json(json!(m))).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct ShowtimeQuery {
    pub movie_id: Option<i64>,
}

pub async fn list_showtimes(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ShowtimeQuery>,
) -> impl IntoResponse {
    match state.storage.list_showtimes(q.movie_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn list_seats(
    State(state): State<Arc<AppState>>,
    Path(showtime_id): Path<i64>,
) -> impl IntoResponse {
    match state.storage.list_seats(showtime_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

// ================= BOOKING API =================

pub async fn create_booking(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateBookingRequest>,
) -> impl IntoResponse {
    if state.shutting_down.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_SHUTTING_DOWN" })),
        )
            .into_response();
    }
    let seat_ids = req.resolved_seat_ids();
    if req.customer_name.trim().is_empty()
        || req.showtime_id <= 0
        || seat_ids.is_empty()
        || seat_ids.len() > 100
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_BOOKING_INPUT" })),
        )
            .into_response();
    }
    if !state.is_cluster_connected() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "CLUSTER_NOT_CONNECTED" })),
        )
            .into_response();
    }
    if state.fault.read().await.is_dead() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_FAULT_DEAD" })),
        )
            .into_response();
    }

    let request_id = req.client_request_id.unwrap_or_else(Uuid::new_v4);
    let payload_hash =
        compute_booking_payload_hash_batch(req.showtime_id, &seat_ids, &req.customer_name);
    let resources: Vec<ResourceId> = seat_ids
        .iter()
        .map(|&sid| ResourceId::new(req.showtime_id, sid))
        .collect();
    let resource = resources[0];
    let self_id = state.node_id();

    let (epoch, expected_replies, is_synced, has_majority, member_count, mode) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.membership.epoch,
            eng.membership.expected_replies(self_id),
            eng.membership.is_synced,
            eng.membership.has_majority(self_id),
            eng.membership.active_members.len(),
            eng.membership.mode,
        )
    };

    if mode != FaultMode::RaOff && !is_synced {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_SYNCING_REJOIN" })),
        )
            .into_response();
    }
    if mode == FaultMode::StrictRa && member_count < 2 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "CLUSTER_INCOMPLETE_STRICT_RA" })),
        )
            .into_response();
    }
    if mode == FaultMode::FdLease && (!has_majority || !state.has_live_quorum().await) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PARTITION_BLOCKED_MINORITY" })),
        )
            .into_response();
    }

    // Idempotency, active concurrency cap & LRU eviction of terminal jobs inside JobStore (#63)
    {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(existing) = jobs.get(&request_id) {
            if existing.payload_hash != payload_hash {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": "IDEMPOTENCY_PAYLOAD_MISMATCH" })),
                )
                    .into_response();
            }
            return (
                StatusCode::ACCEPTED,
                Json(CreateBookingAccepted {
                    request_id,
                    node_id: self_id,
                    status: existing.status,
                    resource: existing.resource,
                    resources: if existing.resources.is_empty() {
                        vec![existing.resource]
                    } else {
                        existing.resources.clone()
                    },
                }),
            )
                .into_response();
        }

        let active_count = jobs
            .values()
            .filter(|j| {
                matches!(
                    j.status,
                    JobStatus::Queued
                        | JobStatus::Waiting
                        | JobStatus::Blocked
                        | JobStatus::Processing
                )
            })
            .count();
        if active_count >= MAX_ACTIVE_INFLIGHT_JOBS {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": "ACTIVE_JOB_LIMIT_REACHED" })),
            )
                .into_response();
        }

        // Evict oldest completed jobs when history reaches MAX_JOBS_PER_SESSION (#63)
        if jobs.len() >= MAX_JOBS_PER_SESSION {
            let mut terminal: Vec<(Uuid, chrono::DateTime<chrono::Utc>)> = jobs
                .iter()
                .filter(|(_, j)| {
                    matches!(
                        j.status,
                        JobStatus::Success
                            | JobStatus::SeatTaken
                            | JobStatus::Failed
                            | JobStatus::PartitionBlocked
                            | JobStatus::Syncing
                    )
                })
                .map(|(&id, j)| (id, j.updated_at))
                .collect();
            terminal.sort_by_key(|(_, ts)| *ts);
            let to_remove = (jobs.len() - MAX_JOBS_PER_SESSION + 1).min(terminal.len());
            for (id, _) in terminal.into_iter().take(to_remove) {
                jobs.remove(&id);
            }
        }

        let rec = BookingJobRecord {
            request_id,
            payload_hash,
            resource,
            resources: resources.clone(),
            customer_name: req.customer_name.trim().to_string(),
            status: JobStatus::Queued,
            epoch,
            request_ts: None,
            replies_received: 0,
            replies_expected: if mode == FaultMode::RaOff {
                0
            } else {
                expected_replies
            },
            received_peers: Vec::new(),
            pending_peers: Vec::new(),
            fencing_token: None,
            lease_remaining_ms: None,
            ticket: None,
            tickets: Vec::new(),
            taken_seats: Vec::new(),
            double_booked_seats: Vec::new(),
            error_code: None,
            updated_at: chrono::Utc::now(),
        };
        jobs.insert(request_id, rec);
    }

    let st = Arc::clone(&state);
    let cust = req.customer_name.trim().to_string();
    let resources_for_job = resources.clone();
    tokio::spawn(async move {
        run_booking_job(st, request_id, resources_for_job, cust).await;
    });

    (
        StatusCode::ACCEPTED,
        Json(CreateBookingAccepted {
            request_id,
            node_id: self_id,
            status: JobStatus::Queued,
            resource,
            resources,
        }),
    )
        .into_response()
}

pub async fn get_booking_request(
    State(state): State<Arc<AppState>>,
    Path(request_id): Path<Uuid>,
) -> impl IntoResponse {
    let mut job = match lock_or_recover(&state.jobs).get(&request_id).cloned() {
        Some(j) => j,
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "JOB_NOT_FOUND" })),
            )
                .into_response();
        }
    };
    if job.status == JobStatus::Processing {
        if let Some(deadline) = lock_or_recover(&state.cs_deadlines).get(&job.resource) {
            job.lease_remaining_ms = Some(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis() as u64,
            );
        }
    }
    (StatusCode::OK, Json(job)).into_response()
}

#[derive(Deserialize)]
pub struct BookingLookupQuery {
    pub request_id: Uuid,
}

pub async fn lookup_booking(
    State(state): State<Arc<AppState>>,
    Query(q): Query<BookingLookupQuery>,
) -> impl IntoResponse {
    match state.storage.get_booking_by_request(q.request_id).await {
        Ok(Some(t)) => (StatusCode::OK, Json(json!(t))).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "NOT_FOUND" }))).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

// ================= NODE STATUS, LOCAL FAULT & CS CONTROLS =================

pub async fn node_status(State(state): State<Arc<AppState>>) -> Json<NodeStatusDto> {
    let deadlines = lock_or_recover(&state.cs_deadlines).clone();
    let self_id = state.node_id();
    let (run_id, clock, epoch, is_synced, fault_mode, active_members, replies_expected, resources) = {
        let eng = lock_or_recover(&state.engine);
        let members: Vec<NodeId> = eng.membership.active_members.iter().copied().collect();
        let res_list: Vec<ResourceStatusDto> = eng
            .resources
            .iter()
            .map(|(&resource, rs)| {
                let mut received = rs
                    .active
                    .as_ref()
                    .map(|a| a.received.iter().copied().collect::<Vec<_>>())
                    .unwrap_or_default();
                received.sort();
                let mut pending = rs
                    .active
                    .as_ref()
                    .map(|a| a.pending.iter().copied().collect::<Vec<_>>())
                    .unwrap_or_default();
                pending.sort();
                let mut deferred: Vec<NodeId> = rs.deferred.values().map(|d| d.sender).collect();
                deferred.sort();
                ResourceStatusDto {
                    resource,
                    state: rs.current_state().into(),
                    active_request_id: rs.active.as_ref().map(|a| a.id),
                    request_ts: rs.active.as_ref().map(|a| a.ts),
                    received_peers: received,
                    pending_peers: pending,
                    deferred_peers: deferred,
                    contention_detected: rs
                        .active
                        .as_ref()
                        .map(|a| a.contention_detected)
                        .unwrap_or(false),
                    lease_remaining_ms: deadlines
                        .get(&resource)
                        .map(|dl| dl.saturating_duration_since(Instant::now()).as_millis() as u64),
                }
            })
            .collect();
        (
            eng.run_id.clone(),
            eng.clock.value(),
            eng.membership.epoch,
            eng.membership.is_synced,
            eng.membership.mode,
            members,
            eng.membership.expected_replies(self_id),
            res_list,
        )
    };

    let active_fault = state.fault.read().await.kind;
    let demo_cfg = state.demo_cfg.read().await.clone();
    let peer_health = state.peer_health_list().await;
    let local_ra_logs = lock_or_recover(&state.local_logs).iter().cloned().collect();

    Json(NodeStatusDto {
        node_id: self_id,
        node_label: state.node_label(),
        bind_addr: state.config.bind_addr.clone(),
        registered_url: state.registered_url(),
        monitor_url: state.monitor_url(),
        cluster_connected: state.is_cluster_connected(),
        run_id,
        clock,
        epoch,
        is_synced,
        fault_mode,
        active_fault,
        cs_mode: demo_cfg.cs_mode,
        cs_hold_ms: demo_cfg.cs_hold_ms,
        lease_ttl_ms: demo_cfg.lease_ttl_ms,
        demo_fault_controls: state.config.demo_fault_controls,
        active_members,
        replies_expected,
        peer_health,
        resources,
        local_ra_logs,
    })
}

pub async fn set_local_fault(
    State(state): State<Arc<AppState>>,
    Json(req): Json<NodeFaultRequest>,
) -> impl IntoResponse {
    if !state.config.demo_fault_controls {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "DEMO_FAULT_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    if !req.drop_rate.is_finite() || !(0.0..=1.0).contains(&req.drop_rate) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_DROP_RATE" })),
        )
            .into_response();
    }

    let (run_id, epoch, clk, mode) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.run_id.clone(),
            eng.membership.epoch,
            eng.clock.value(),
            eng.membership.mode,
        )
    };

    let (prev_kind, prev_had_dead) = {
        let f = state.fault.read().await;
        (f.kind, f.had_dead_crash)
    };

    let (is_synced_before, in_active_before) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.membership.is_synced,
            eng.membership.active_members.contains(&state.node_id()),
        )
    };

    let rejoin_hung_strict_ra = mode == FaultMode::StrictRa
        && req.fault != FaultKind::Dead
        && (prev_had_dead || !is_synced_before);

    {
        let mut f = state.fault.write().await;
        f.kind = req.fault;
        f.delay_ms = req.delay_ms.min(60_000);
        f.drop_rate = req.drop_rate;
        f.blocked_peers = req
            .blocked_peers
            .iter()
            .copied()
            .filter(|id| (1..=4).contains(id))
            .collect::<HashSet<_>>();
        if req.fault == FaultKind::Dead {
            f.had_dead_crash = true;
        } else if req.fault == FaultKind::None && !rejoin_hung_strict_ra {
            f.had_dead_crash = false;
        }
    }

    if req.fault == FaultKind::Dead {
        // Bug #21: Bump fault_gen, wipe engine RAM, abort sleeping/HELD jobs & clear deadlines!
        state.fault_gen.fetch_add(1, Ordering::SeqCst);
        lock_or_recover(&state.engine).simulate_crash_ram_loss();
        lock_or_recover(&state.cs_deadlines).clear();
        state.release_all_manual_cs();
        state.notify_all_ready();
        state.fail_inflight_jobs("NODE_FAULT_DEAD");
        state.push_local_log(
            clk,
            "FAULT_DEAD",
            "Tự bật DEAD — ngừng RA & Heartbeat, xóa toàn bộ trạng thái RAM".into(),
        );
    } else if req.fault == FaultKind::None {
        // Bug #23: Reset stale peer heartbeat timers on recovery so healthy peers aren't suspected!
        let now = Instant::now();
        *lock_or_recover(&state.fd_started_at) = now;
        for p in state.peers.write().await.values_mut() {
            p.last_heartbeat_at = now;
            p.suspected = false;
        }
        if rejoin_hung_strict_ra {
            // Classic RA (1981): allow exiting DEAD so the node comes back online,
            // but keep `is_synced = false` because STRICT_RA has no JOIN/JOIN_ACK recovery protocol.
            // Both this node (SYNCING / Sync: NO) and peers waiting for its lost REPLY stay hung
            // until a coordinated Monitor Reset or switching to FD_LEASE.
            state.push_local_log(
                clk,
                "REJOIN_REQ",
                "Đã thoát DEAD trong STRICT_RA — thử tái hòa nhập vào cụm...".into(),
            );
            state.push_local_log(
                clk,
                "BLOCKED",
                "[STRICT_RA] TREO TÁI HÒA NHẬP (Sync: NO) — RA thường (1981) không có giao thức JOIN/JOIN_ACK & Heartbeat! Máy này không thể tự đồng bộ và các máy đang chờ REPLY vẫn treo vĩnh viễn tới khi bấm 'Reset cụm' hoặc đổi sang FD_LEASE.".into(),
            );
        } else {
            state.push_local_log(clk, "RECOVERED", "Đã tắt sự cố cục bộ".into());
            let needs_rejoin = req.trigger_rejoin
                || prev_had_dead
                || prev_kind == FaultKind::Partition
                || !is_synced_before
                || !in_active_before;
            if needs_rejoin && mode == FaultMode::FdLease {
                let st = Arc::clone(&state);
                tokio::spawn(async move {
                    start_dynamic_rejoin(st).await;
                });
            }
        }
    } else {
        state.push_local_log(
            clk,
            "FAULT_INJ",
            format!("Bật sự cố cục bộ {:?}", req.fault),
        );
    }

    let is_synced_after = lock_or_recover(&state.engine).membership.is_synced;

    state.telemetry.emit(
        run_id,
        epoch,
        clk,
        EventKind::FaultInjected,
        None,
        None,
        None,
        None,
        json!({
            "fault": req.fault,
            "delay_ms": req.delay_ms,
            "drop_rate": req.drop_rate,
            "blocked_peers": req.blocked_peers,
            "trigger_rejoin": req.trigger_rejoin,
            "rejoin_hung_strict_ra": rejoin_hung_strict_ra,
            "is_synced": is_synced_after,
        }),
    );

    (
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "fault": req.fault,
            "is_synced": is_synced_after,
            "rejoin_hung_strict_ra": rejoin_hung_strict_ra,
        })),
    )
        .into_response()
}

pub async fn set_local_cs_config(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CsConfigRequest>,
) -> impl IntoResponse {
    if !state.config.demo_fault_controls {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "DEMO_FAULT_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    if req.lease_ttl_ms < 500 || req.lease_ttl_ms > 120_000 || req.cs_hold_ms > 60_000 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_CS_CONFIG_BOUNDS" })),
        )
            .into_response();
    }
    apply_cs_config_internal(&state, &req).await;
    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

pub async fn release_local_cs(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Bug #56: Guard manual CS release with DEMO_FAULT_CONTROLS!
    if !state.config.demo_fault_controls {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "DEMO_FAULT_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    let released = state.release_all_manual_cs();
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "released": released })),
    )
        .into_response()
}

async fn apply_cs_config_internal(state: &AppState, req: &CsConfigRequest) {
    let safe_lease = req.lease_ttl_ms.clamp(500, 120_000);
    let safe_hold = req.cs_hold_ms.min(60_000);
    {
        let mut cfg = state.demo_cfg.write().await;
        cfg.cs_mode = req.cs_mode;
        cfg.cs_hold_ms = safe_hold;
        cfg.lease_ttl_ms = safe_lease;
    }
    let clk = {
        let mut eng = lock_or_recover(&state.engine);
        eng.membership.lease_ttl_ms = safe_lease;
        eng.clock.value()
    };
    if req.release_held {
        state.release_all_manual_cs();
    }
    state.push_local_log(
        clk,
        "CS_CONFIG",
        format!(
            "Cấu hình CS: mode={:?}, hold={}ms, lease={}ms",
            req.cs_mode, safe_hold, safe_lease
        ),
    );
}

// ================= INTERNAL RA HANDLERS (NEVER ACQUIRE local_gate!) =================

pub async fn internal_ra_request(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<RaRequest>,
) -> impl IntoResponse {
    let expected_run_id = state.current_run_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &req.run_id,
        &expected_run_id,
        req.sender_id,
        req.receiver_id,
        state.node_id(),
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(req.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    let (result, run_id, clk, local_state_desc, deferred_peers) = {
        let mut eng = lock_or_recover(&state.engine);
        let state_desc = match eng.resources.get(&req.resource) {
            Some(rs) => match rs.current_state() {
                RaState::Held => "HELD (đang trong CS)".to_string(),
                RaState::Wanted => {
                    let own_ts = rs.active.as_ref().map(|a| a.ts).unwrap_or(0);
                    format!("WANTED(ts={own_ts}, N{})", eng.self_id)
                }
                RaState::Released => "RELEASED".to_string(),
            },
            None => "RELEASED".to_string(),
        };
        let res = eng.on_request(&req);
        let mut def: Vec<NodeId> = eng
            .resources
            .get(&req.resource)
            .map(|rs| rs.deferred.values().map(|d| d.sender).collect())
            .unwrap_or_default();
        def.sort();
        def.dedup();
        (res, eng.run_id.clone(), eng.clock.value(), state_desc, def)
    };
    match result {
        Ok(actions) => {
            // Bug #55: ONLY refresh peer liveness AFTER envelope & epoch validation succeeded!
            let sent_rejoin = actions
                .iter()
                .any(|a| matches!(a, Action::SendRejoinRequired { .. }));
            if !sent_rejoin {
                if let Some(p) = state.peers.write().await.get_mut(&req.sender_id) {
                    p.last_heartbeat_at = Instant::now();
                    p.suspected = false;
                }
            }

            let deferred = actions.iter().any(|a| {
                matches!(
                    a,
                    Action::EmitEvent {
                        kind: EventKind::ReplyDeferred,
                        ..
                    }
                )
            });
            let sent_new_reply = actions.iter().any(|a| {
                matches!(
                    a,
                    Action::SendReply {
                        is_replay: false,
                        ..
                    }
                )
            });
            // Bug #64: Only log "SEND_REPLY" when an actual new SendReply action is produced!
            if deferred {
                let def_list = deferred_peers
                    .iter()
                    .map(|id| format!("N{id}"))
                    .collect::<Vec<_>>()
                    .join(",");
                state.push_local_log(
                    clk,
                    "DEFER",
                    format!(
                        "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → đang {} → HOÃN REPLY [Hàng hoãn: {}]",
                        req.request_ts,
                        req.sender_id,
                        req.resource.showtime_id,
                        req.resource.seat_id,
                        local_state_desc,
                        def_list
                    ),
                );
            } else if sent_new_reply {
                let is_fast_path = local_state_desc == "RELEASED";
                state.push_local_log(
                    clk,
                    if is_fast_path { "FAST_REPLY" } else { "SEND_REPLY" },
                    if is_fast_path {
                        format!(
                            "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → KHÔNG TRÙNG (RELEASED) → FAST REPLY ──▶ N{}",
                            req.request_ts,
                            req.sender_id,
                            req.resource.showtime_id,
                            req.resource.seat_id,
                            req.sender_id
                        )
                    } else {
                        format!(
                            "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → TRÙNG GHẾ ({}) nhưng N{} ưu tiên hơn → NHƯỜNG REPLY ──▶ N{}",
                            req.request_ts,
                            req.sender_id,
                            req.resource.showtime_id,
                            req.resource.seat_id,
                            local_state_desc,
                            req.sender_id,
                            req.sender_id
                        )
                    },
                );
            }
            state.dispatch_actions(run_id, actions);
            (StatusCode::ACCEPTED, Json(json!({ "ack": true }))).into_response()
        }
        Err(RaError::EpochAhead) => (
            // Bug #06: Retryable 503 while syncing / behind sender epoch (nothing cached!)
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "EPOCH_AHEAD_RETRY" })),
        )
            .into_response(),
        Err(RaError::NotSynced) => (
            // Node revived after crash without completing sync (e.g. STRICT_RA rejoin hang):
            // return retryable 503 and NEVER send a stale REPLY.
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_SYNCING_REJOIN" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

pub async fn internal_ra_reply(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(reply): Json<RaReply>,
) -> impl IntoResponse {
    let expected_run_id = state.current_run_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &reply.run_id,
        &expected_run_id,
        reply.sender_id,
        reply.receiver_id,
        state.node_id(),
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(reply.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    let (result, run_id, clk) = {
        let mut eng = lock_or_recover(&state.engine);
        let res = eng.on_reply(&reply);
        (res, eng.run_id.clone(), eng.clock.value())
    };
    match result {
        Ok(actions) => {
            if let Some(p) = state.peers.write().await.get_mut(&reply.sender_id) {
                p.last_heartbeat_at = Instant::now();
                p.suspected = false;
            }
            if !actions.is_empty() {
                let job_resources = {
                    let jobs = lock_or_recover(&state.jobs);
                    jobs.get(&reply.request_id)
                        .map(|j| {
                            if j.resources.is_empty() {
                                vec![j.resource]
                            } else {
                                j.resources.clone()
                            }
                        })
                        .unwrap_or_else(|| vec![reply.resource])
                };
                state.sync_job_from_engine_batch(reply.request_id, &job_resources);
                let progress_text = {
                    let jobs = lock_or_recover(&state.jobs);
                    jobs.get(&reply.request_id).map(|j| {
                        let got_str = j
                            .received_peers
                            .iter()
                            .map(|id| format!("N{id}"))
                            .collect::<Vec<_>>()
                            .join(",");
                        let wait_str = j
                            .pending_peers
                            .iter()
                            .map(|id| format!("N{id}"))
                            .collect::<Vec<_>>()
                            .join(",");
                        if j.pending_peers.is_empty() {
                            format!(
                                "Tiến độ: {}/{} REPLY (OK:[{}]) -> ĐỦ PHIẾU VÀO CS!",
                                j.replies_received, j.replies_expected, got_str
                            )
                        } else {
                            format!(
                                "Tiến độ: {}/{} REPLY (OK:[{}] | Chờ:[{}])",
                                j.replies_received, j.replies_expected, got_str, wait_str
                            )
                        }
                    })
                };
                state.push_local_log(
                    clk,
                    "RECV_REPLY",
                    format!(
                        "N{} ──▶ N{} (#{}:{} | ts={} | rep_clk={}) | {}",
                        reply.sender_id,
                        state.node_id(),
                        reply.resource.showtime_id,
                        reply.resource.seat_id,
                        reply.request_ts,
                        reply.clock,
                        progress_text.unwrap_or_else(|| format!("clk={clk}"))
                    ),
                );
                state.dispatch_actions(run_id, actions);
            }
            (StatusCode::ACCEPTED, Json(json!({ "ack": true }))).into_response()
        }
        Err(e) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

// ================= INTERNAL FD_LEASE & DYNAMIC RE-JOIN HANDLERS =================

pub async fn internal_fd_heartbeat(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(hb): Json<FdHeartbeat>,
) -> impl IntoResponse {
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &hb.run_id,
        &expected_run_id,
        hb.sender_id,
        hb.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(hb.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if lock_or_recover(&state.engine).membership.mode != FaultMode::FdLease {
        return StatusCode::NO_CONTENT.into_response();
    }

    if let Some(p) = state.peers.write().await.get_mut(&hb.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
        p.held_resources = hb.held_resources;
    }

    // Bug #07: Adopt higher epoch from Heartbeat ONLY when accompanied by valid Quorum Proof (>= 3 unique valid voters)!
    // Skip adopting old-epoch exclusion heartbeats while already running Dynamic Re-join (`!is_synced`)
    // so an in-flight Epoch N heartbeat never interrupts collecting Epoch N+1 JOIN_ACKs!
    let valid_members = new_members_set(&hb.active_members);
    let valid_voters = new_members_set(&hb.epoch_voters);
    if valid_members.len() >= MAJORITY_QUORUM && valid_voters.len() >= MAJORITY_QUORUM {
        let (run_id, actions, should_trigger_rejoin) = {
            let mut eng = lock_or_recover(&state.engine);
            let was_synced = eng.membership.is_synced;
            if eng.membership.mode == FaultMode::FdLease
                && was_synced
                && hb.epoch > eng.membership.epoch
            {
                let excluded = !valid_members.contains(&self_id);
                let acts = eng.apply_epoch_change(
                    hb.epoch,
                    valid_members,
                    valid_voters,
                    "Đồng bộ Epoch từ Heartbeat (Quorum Proof)",
                );
                (eng.run_id.clone(), acts, excluded)
            } else {
                if eng.membership.mode == FaultMode::FdLease
                    && hb.epoch == eng.membership.epoch
                    && valid_voters.len() > eng.membership.epoch_voters.len()
                {
                    eng.membership.epoch_voters = valid_voters;
                }
                (eng.run_id.clone(), Vec::new(), false)
            }
        };
        if !actions.is_empty() {
            state.cached_epoch.store(hb.epoch, Ordering::Relaxed);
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

/// Phase 1 of 2-Phase Majority Epoch Consensus (#07, #19, #20):
/// ONLY votes (NEVER mutates local epoch!); uses ONLY Heartbeat `p.suspected` (NEVER `/health !p.reachable`),
/// refuses to evict `self_id`, deduplicates `proposed_members`, and enforces CS Lease wait window!
pub async fn internal_fd_epoch_propose(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(prop): Json<EpochPropose>,
) -> impl IntoResponse {
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &prop.run_id,
        &expected_run_id,
        prop.proposer_id,
        prop.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(prop.proposer_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    // Bug #19: NEVER vote to evict ourselves!
    if prop.suspected_peer == self_id || !(1..=4).contains(&prop.suspected_peer) {
        let cur_epoch = lock_or_recover(&state.engine).membership.epoch;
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

    let (mode, cur_epoch, is_synced, suspect_ms, lease_ms, has_suspected) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.membership.mode,
            eng.membership.epoch,
            eng.membership.is_synced,
            eng.membership.suspect_timeout_ms,
            eng.membership.lease_ttl_ms,
            eng.membership.active_members.contains(&prop.suspected_peer)
                && eng.membership.active_members.contains(&self_id),
        )
    };

    // Bug #19 & #20: Check ONLY Heartbeat FD `p.suspected` (NEVER `/health !p.reachable`),
    // default `false` if unknown, and verify CS Lease wait window has elapsed if peer may hold CS!
    let peer_eligible_to_evict = state
        .peers
        .read()
        .await
        .get(&prop.suspected_peer)
        .map(|p| {
            if !p.suspected {
                return false;
            }
            let elapsed = p.last_heartbeat_at.elapsed().as_millis() as u64;
            let recently_granted = p
                .last_reply_granted_at
                .map(|t| (t.elapsed().as_millis() as u64) <= suspect_ms + lease_ms + 2000)
                .unwrap_or(false);
            let may_hold_cs = !p.held_resources.is_empty() || recently_granted;
            let required_wait = if may_hold_cs {
                suspect_ms + lease_ms
            } else {
                suspect_ms
            };
            elapsed >= required_wait
        })
        .unwrap_or(false);

    // Bug #19: Deduplicate and filter proposed_members BEFORE checking MAJORITY_QUORUM!
    let proposed_set = new_members_set(&prop.proposed_members);
    let accepted = mode == FaultMode::FdLease
        && is_synced
        && has_suspected
        && prop.proposed_epoch == cur_epoch + 1
        && proposed_set.len() >= MAJORITY_QUORUM
        && proposed_set.contains(&self_id)
        && !proposed_set.contains(&prop.suspected_peer)
        && peer_eligible_to_evict;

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

/// Phase 2 of 2-Phase Majority Epoch Consensus (#07):
/// Commits a new Epoch ONLY when `voters` contains `>= MAJORITY_QUORUM` (3/4) unique valid NodeIds.
pub async fn internal_fd_epoch_commit(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(commit): Json<EpochCommit>,
) -> impl IntoResponse {
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &commit.run_id,
        &expected_run_id,
        commit.proposer_id,
        commit.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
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
        let was_synced = eng.membership.is_synced;
        if eng.membership.mode == FaultMode::FdLease
            && commit.committed_epoch > eng.membership.epoch
        {
            let excluded = was_synced && !valid_members.contains(&self_id);
            let acts = eng.apply_epoch_change(
                commit.committed_epoch,
                valid_members,
                valid_voters,
                &commit.reason,
            );
            (eng.run_id.clone(), eng.clock.value(), acts, excluded)
        } else {
            (eng.run_id.clone(), eng.clock.value(), Vec::new(), false)
        }
    };

    if !actions.is_empty() {
        state
            .cached_epoch
            .store(commit.committed_epoch, Ordering::Relaxed);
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
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &join_msg.run_id,
        &expected_run_id,
        join_msg.joining_node,
        join_msg.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(join_msg.joining_node) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    // Clear suspected state for the joining node FIRST (receiving JOIN proves it is alive!)
    // so a 2-alive + 1-reviving cluster (>= 3 majority) never deadlocks on has_live_quorum!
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

    let (res, run_id) = {
        let mut eng = lock_or_recover(&state.engine);
        let r = eng.handle_peer_join(join_msg.joining_node);
        (r, eng.run_id.clone())
    };
    let (ack, actions) = match res {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("{e}") })),
            )
                .into_response()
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

    // Bug #09: Deliver and AWAIT POST /internal/fd/join-ack (with short retry) BEFORE dispatching catch-up REQUESTs!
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
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &ack.run_id,
        &expected_run_id,
        ack.sender_id,
        ack.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(ack.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    let (actions, run_id, was_synced, became_synced, clk, ep, ack_count) = {
        let mut eng = lock_or_recover(&state.engine);
        let prev_synced = eng.membership.is_synced;
        let acts = eng.on_join_ack(&ack);
        (
            acts,
            eng.run_id.clone(),
            prev_synced,
            !prev_synced && eng.membership.is_synced,
            eng.clock.value(),
            eng.membership.epoch,
            eng.membership.join_acks.len(),
        )
    };
    if let Some(p) = state.peers.write().await.get_mut(&ack.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }
    state.cached_epoch.store(ep, Ordering::Relaxed);
    if became_synced {
        state.push_local_log(
            clk,
            "SYNCED",
            format!(
                "Bước 3–4: Nhận đủ {ack_count}/{} JOIN_ACK (mới nhất từ N{}) → Clock={clk}, Epoch={ep}, bật is_synced=true!",
                MAJORITY_QUORUM - 1,
                ack.sender_id
            ),
        );
    } else if !was_synced {
        state.push_local_log(
            clk,
            "JOIN_ACK",
            format!(
                "Bước 3: Nhận JOIN_ACK từ N{} (Ep {ep}, clk={clk}) — tiến độ {ack_count}/{} ACK",
                ack.sender_id,
                MAJORITY_QUORUM - 1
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
    let expected_run_id = state.current_run_id();
    let self_id = state.node_id();
    if let Err(err) = validate_internal_envelope(
        extract_token(&headers),
        &state.config.internal_token,
        &msg.run_id,
        &expected_run_id,
        msg.sender_id,
        msg.receiver_id,
        self_id,
    ) {
        return map_protocol_err(err).into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(msg.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }

    // Bug #55: Only trigger rejoin if in FD_LEASE, currently is_synced (prevents 3x loop wipe),
    // AND either peer's epoch is ahead OR we are not in peer's active_members!
    let (should_rejoin, clk) = {
        let eng = lock_or_recover(&state.engine);
        let ok = eng.membership.mode == FaultMode::FdLease
            && eng.membership.is_synced
            && (msg.current_epoch > eng.membership.epoch || !msg.active_members.contains(&self_id));
        (ok, eng.clock.value())
    };
    if !should_rejoin {
        return StatusCode::ACCEPTED.into_response();
    }

    state.push_local_log(
        clk,
        "REJOIN_REQ",
        format!(
            "Nhận REJOIN_REQUIRED từ N{} (Ep {}) → quay về Bước 1 Dynamic Re-join!",
            msg.sender_id, msg.current_epoch
        ),
    );
    let st = Arc::clone(&state);
    tokio::spawn(async move {
        start_dynamic_rejoin(st).await;
    });
    StatusCode::ACCEPTED.into_response()
}

// ================= DEMO RESET, CS CONFIG & TEST MODE =================

pub async fn internal_demo_reset(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<DemoResetRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if req.new_run_id.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "EMPTY_RUN_ID" })),
        )
            .into_response();
    }

    let self_id = state.node_id();
    let mut all_members: BTreeSet<NodeId> = state.peers.read().await.keys().copied().collect();
    all_members.insert(self_id);

    // Bug #11 & #18: reset_runtime_state switches eng.run_id FIRST, then wakes manual_cs & barrier!
    state
        .reset_runtime_state(
            self_id,
            req.new_run_id.clone(),
            req.fault_mode,
            all_members,
            req.cs_mode,
            req.cs_hold_ms.min(60_000),
            req.lease_ttl_ms.clamp(500, 120_000),
            req.suspect_timeout_ms.clamp(500, 60_000),
            req.artificial_delay_ms.min(60_000),
        )
        .await;

    state.push_local_log(
        0,
        "RESET_OK",
        format!(
            "Nhận DEMO_RESET ({:?}, run_id={}, Ep 1, clk=0)",
            req.fault_mode, req.new_run_id
        ),
    );
    state.telemetry.emit(
        req.new_run_id,
        1,
        0,
        EventKind::DemoSessionReset,
        None,
        None,
        None,
        None,
        json!({ "fault_mode": req.fault_mode, "cs_mode": req.cs_mode, "cs_hold_ms": req.cs_hold_ms }),
    );

    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

pub async fn internal_demo_cs_config(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<CsConfigRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    // Bug #63: Respect target_node_id when sent directly to a Node!
    if let Some(target) = req.target_node_id {
        if target != state.node_id() {
            return (
                StatusCode::OK,
                Json(json!({ "ok": true, "ignored_for_other_node": true })),
            )
                .into_response();
        }
    }
    apply_cs_config_internal(&state, &req).await;
    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

pub async fn internal_test_prepare(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<TestPrepareRequest>,
) -> impl IntoResponse {
    if !state.config.test_mode {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "TEST_MODE_DISABLED" })),
        )
            .into_response();
    }
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if let Some(ref rid) = req.run_id {
        if !rid.trim().is_empty() && rid != &state.current_run_id() {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "RUN_ID_MISMATCH" })),
            )
                .into_response();
        }
    }

    let delay = req.delay_ms;
    let safe_lease = req.lease_ttl_ms.map(|l| l.clamp(500, 120_000));
    {
        let mut cfg = state.demo_cfg.write().await;
        if let Some(d) = delay {
            cfg.artificial_delay_ms = d.min(60_000);
        }
        if let Some(h) = req.cs_hold_ms {
            cfg.cs_hold_ms = h.min(60_000);
        }
        if let Some(l) = safe_lease {
            cfg.lease_ttl_ms = l;
        }
        if let Some(b) = req.barrier_hold_outbound {
            cfg.barrier_hold_outbound = b;
            state.set_outbound_barrier(b);
        }
    }

    let mut switched_to_fd = false;
    {
        let mut eng = lock_or_recover(&state.engine);
        if let Some(l) = safe_lease {
            // Bug #26: Sync eng.membership.lease_ttl_ms alongside demo_cfg.lease_ttl_ms!
            eng.membership.lease_ttl_ms = l;
        }
        if let Some(m) = req.fault_mode {
            if eng.membership.mode != FaultMode::FdLease && m == FaultMode::FdLease {
                switched_to_fd = true;
            }
            eng.membership.mode = m;
        } else if let Some(ref sm) = req.sandbox_mode {
            if sm.eq_ignore_ascii_case("RA_OFF") {
                eng.membership.mode = FaultMode::RaOff;
            }
        }
    }

    // Bug #26: Refresh peer heartbeat timers when transitioning into FD_LEASE!
    if switched_to_fd {
        let now = Instant::now();
        *lock_or_recover(&state.fd_started_at) = now;
        for p in state.peers.write().await.values_mut() {
            p.last_heartbeat_at = now;
            p.suspected = false;
        }
        let is_synced_now = lock_or_recover(&state.engine).membership.is_synced;
        if !is_synced_now && !state.fault.read().await.is_dead() {
            state.fault.write().await.had_dead_crash = false;
            let st = Arc::clone(&state);
            tokio::spawn(async move {
                start_dynamic_rejoin(st).await;
            });
        }
    }

    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

pub async fn internal_test_start(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<TestStartRequest>,
) -> impl IntoResponse {
    if !state.config.test_mode {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "TEST_MODE_DISABLED" })),
        )
            .into_response();
    }
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if let Some(ref rid) = req.run_id {
        if !rid.trim().is_empty() && rid != &state.current_run_id() {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "RUN_ID_MISMATCH" })),
            )
                .into_response();
        }
    }
    if req.action.eq_ignore_ascii_case("RELEASE_BARRIER") {
        state.demo_cfg.write().await.barrier_hold_outbound = false;
        state.set_outbound_barrier(false);
        return (StatusCode::OK, Json(json!({ "released": true }))).into_response();
    }

    // Bug #57 & #70: Accept both spec-compliant nested `booking` object AND flat fields,
    // returning 400 Bad Request if showtime_id/seat_id are missing or invalid (no hardcoded 101/5!).
    let (showtime_id, seat_id, seat_ids, customer, client_request_id) = if let Some(b) = req.booking
    {
        (
            b.showtime_id,
            b.seat_id,
            vec![b.seat_id],
            b.customer_name,
            b.client_request_id.or_else(|| Some(Uuid::new_v4())),
        )
    } else {
        let (Some(sh), Some(st)) = (req.showtime_id, req.seat_id) else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "MISSING_SHOWTIME_OR_SEAT_ID" })),
            )
                .into_response();
        };
        (
            sh,
            st,
            vec![st],
            req.customer_name
                .unwrap_or_else(|| format!("Guest N{}", state.node_id())),
            Some(Uuid::new_v4()),
        )
    };
    let booking = CreateBookingRequest {
        showtime_id,
        seat_id,
        seat_ids,
        customer_name: customer,
        client_request_id,
    };
    create_booking(State(state), Json(booking))
        .await
        .into_response()
}

pub async fn internal_test_sandbox_book(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<TestSandboxRequest>,
) -> impl IntoResponse {
    // Bug #66: Allow live demo sandbox when demo_fault_controls OR test_mode is enabled!
    if !state.config.test_mode && !state.config.demo_fault_controls {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "SANDBOX_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if req.mode != "RA_ON" && req.mode != "RA_OFF" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_SANDBOX_MODE" })),
        )
            .into_response();
    }
    if req.showtime_id <= 0 || req.seat_id <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_RESOURCE" })),
        )
            .into_response();
    }
    // Spec invariant: NEVER allow use_read_barrier=true inside RA_ON CS (would deadlock!)
    if req.mode == "RA_ON" && req.use_read_barrier {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "READ_BARRIER_FORBIDDEN_IN_RA_ON" })),
        )
            .into_response();
    }

    let run_id = state.current_run_id();
    if let Some(ref req_rid) = req.run_id {
        if !req_rid.trim().is_empty() && req_rid != &run_id {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "RUN_ID_MISMATCH" })),
            )
                .into_response();
        }
    }

    let attempt_id = req.attempt_id.unwrap_or_else(Uuid::new_v4);
    let resource = ResourceId::new(req.showtime_id, req.seat_id);

    if req.mode == "RA_OFF" {
        let (epoch, clk) = {
            let eng = lock_or_recover(&state.engine);
            (eng.membership.epoch, eng.clock.value())
        };
        let storage_req = StorageSandboxRequest {
            attempt_id,
            run_id: run_id.clone(),
            mode: "RA_OFF".into(),
            showtime_id: req.showtime_id,
            seat_id: req.seat_id,
            node_id: state.node_id(),
            read_delay_ms: req.read_delay_ms.min(10_000),
            use_read_barrier: req.use_read_barrier,
            expected_participants: req.expected_participants,
        };
        return match state.storage.sandbox_book(&storage_req).await {
            Ok(resp) => {
                if resp.outcome == "SUCCESS" {
                    state.telemetry.emit(
                        run_id,
                        epoch,
                        clk,
                        EventKind::BookingSuccess,
                        Some(resource),
                        Some(attempt_id),
                        None,
                        None,
                        json!({ "mode": "RA_OFF", "sandbox": true }),
                    );
                    state.push_local_log(
                        clk,
                        "RA_OFF_OK",
                        format!(
                            "[RA_OFF] Sandbox ghi thẳng ({}:{}) — KHÔNG khóa CS!",
                            resource.showtime_id, resource.seat_id
                        ),
                    );
                } else {
                    state.telemetry.emit(
                        run_id,
                        epoch,
                        clk,
                        EventKind::BookingRejected,
                        Some(resource),
                        Some(attempt_id),
                        None,
                        None,
                        json!({ "mode": "RA_OFF", "sandbox": true, "outcome": resp.outcome }),
                    );
                }
                (StatusCode::OK, Json(resp)).into_response()
            }
            Err(e) => {
                state.telemetry.emit(
                    run_id,
                    epoch,
                    clk,
                    EventKind::BookingError,
                    Some(resource),
                    Some(attempt_id),
                    None,
                    None,
                    json!({ "mode": "RA_OFF", "error": e }),
                );
                (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response()
            }
        };
    }

    // RA_ON: acquire full Ricart–Agrawala CS with bounded timeout & full abort safety (#10, #17, #63)!
    if state.fault.read().await.is_dead() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_FAULT_DEAD" })),
        )
            .into_response();
    }
    let my_fault_gen = state.fault_gen.load(Ordering::SeqCst);
    let gate = state.local_gate(resource);
    let _guard = gate.lock().await;

    let begin_res = {
        let mut eng = lock_or_recover(&state.engine);
        eng.begin(resource, attempt_id)
    };
    let (_, acts) = match begin_res {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("{e}") })),
            )
                .into_response()
        }
    };
    state.dispatch_actions(run_id.clone(), acts);

    let notifier_guard = state.acquire_ready_notifier(attempt_id);
    let wait_started = Instant::now();
    let max_wait = Duration::from_secs(15);

    let enter_acts = loop {
        let notified = notifier_guard.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let live_quorum = state.has_live_quorum().await;
        let dead_or_gen_changed = state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
            || state.fault.read().await.is_dead();
        let timed_out = wait_started.elapsed() >= max_wait;

        enum SandboxWait {
            Entered(Vec<Action>),
            StillWaiting,
            Abort(StatusCode, &'static str, Vec<Action>),
        }

        let step = {
            let mut eng = lock_or_recover(&state.engine);
            if eng.run_id != run_id {
                SandboxWait::Abort(StatusCode::CONFLICT, "SESSION_RESET_ABORT", Vec::new())
            } else if dead_or_gen_changed {
                let c = eng.cancel_wanted(resource, attempt_id).unwrap_or_default();
                SandboxWait::Abort(StatusCode::SERVICE_UNAVAILABLE, "NODE_FAULT_DEAD", c)
            } else if eng.membership.mode == FaultMode::FdLease
                && (!eng.membership.has_majority(state.node_id()) || !live_quorum)
            {
                let c = eng.cancel_wanted(resource, attempt_id).unwrap_or_default();
                SandboxWait::Abort(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "PARTITION_BLOCKED_MINORITY",
                    c,
                )
            } else if !eng.membership.is_synced {
                let c = eng.cancel_wanted(resource, attempt_id).unwrap_or_default();
                SandboxWait::Abort(StatusCode::SERVICE_UNAVAILABLE, "NODE_SYNCING_REJOIN", c)
            } else if timed_out {
                let c = eng.cancel_wanted(resource, attempt_id).unwrap_or_default();
                SandboxWait::Abort(StatusCode::GATEWAY_TIMEOUT, "SANDBOX_RA_WAIT_TIMEOUT", c)
            } else {
                let active_ok = eng
                    .resources
                    .get(&resource)
                    .and_then(|r| r.active.as_ref())
                    .map(|a| a.id == attempt_id)
                    .unwrap_or(false);
                if !active_ok {
                    SandboxWait::Abort(StatusCode::CONFLICT, "SANDBOX_ABORTED", Vec::new())
                } else {
                    match eng.try_enter(resource, attempt_id) {
                        Ok((_, a)) => SandboxWait::Entered(a),
                        Err(RaError::NotReadyToEnter) => SandboxWait::StillWaiting,
                        Err(_) => {
                            let c = eng.cancel_wanted(resource, attempt_id).unwrap_or_default();
                            SandboxWait::Abort(StatusCode::CONFLICT, "ENTER_CS_ERR", c)
                        }
                    }
                }
            }
        };

        match step {
            SandboxWait::Entered(a) => break a,
            SandboxWait::Abort(code, err, cancel_acts) => {
                if !cancel_acts.is_empty() {
                    state.dispatch_actions(run_id, cancel_acts);
                }
                return (code, Json(json!({ "error": err }))).into_response();
            }
            SandboxWait::StillWaiting => {}
        }

        let _ = tokio::time::timeout(Duration::from_millis(400), notified).await;
    };
    drop(notifier_guard);
    state.dispatch_actions(run_id.clone(), enter_acts);

    let storage_req = StorageSandboxRequest {
        attempt_id,
        run_id: run_id.clone(),
        mode: "RA_ON".into(),
        showtime_id: req.showtime_id,
        seat_id: req.seat_id,
        node_id: state.node_id(),
        read_delay_ms: req.read_delay_ms.min(10_000),
        use_read_barrier: false,
        expected_participants: None,
    };
    let res = state.storage.sandbox_book(&storage_req).await;

    let (epoch, clk, fin_acts) = {
        let mut eng = lock_or_recover(&state.engine);
        let ep = eng.membership.epoch;
        let c = eng.clock.value();
        let acts = if eng.run_id == run_id {
            eng.finish(resource, attempt_id).unwrap_or_default()
        } else {
            Vec::new()
        };
        (ep, c, acts)
    };
    match &res {
        Ok(resp) if resp.outcome == "SUCCESS" => {
            state.telemetry.emit(
                run_id.clone(),
                epoch,
                clk,
                EventKind::BookingSuccess,
                Some(resource),
                Some(attempt_id),
                None,
                None,
                json!({ "mode": "RA_ON", "sandbox": true }),
            );
            state.push_local_log(
                clk,
                "RA_ON_OK",
                format!(
                    "[RA_ON] Sandbox đặt thành công ({}:{}) trong CS",
                    resource.showtime_id, resource.seat_id
                ),
            );
        }
        Ok(resp) => {
            state.telemetry.emit(
                run_id.clone(),
                epoch,
                clk,
                EventKind::BookingRejected,
                Some(resource),
                Some(attempt_id),
                None,
                None,
                json!({ "mode": "RA_ON", "sandbox": true, "outcome": resp.outcome }),
            );
            state.push_local_log(
                clk,
                "SEAT_TAKEN",
                format!(
                    "[RA_ON] Sandbox từ chối ({}:{}) — ghế đã có chủ",
                    resource.showtime_id, resource.seat_id
                ),
            );
        }
        Err(e) => {
            state.telemetry.emit(
                run_id.clone(),
                epoch,
                clk,
                EventKind::BookingError,
                Some(resource),
                Some(attempt_id),
                None,
                None,
                json!({ "mode": "RA_ON", "error": e }),
            );
        }
    }
    state.dispatch_actions(run_id, fin_acts);

    match res {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

/// Graceful shutdown: stops accepting new bookings and waits up to 4s for any active HELD
/// resources to finish committing and flush deferred REPLYs before stopping (#57).
pub async fn internal_admin_shutdown(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    state.shutting_down.store(true, Ordering::SeqCst);
    let st = Arc::clone(&state);
    tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(4);
        while Instant::now() < deadline {
            let any_held = lock_or_recover(&st.engine)
                .resources
                .values()
                .any(|r| r.current_state() == RaState::Held);
            if !any_held {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        st.shutdown_notify.notify_waiters();
    });
    (StatusCode::OK, Json(json!({ "shutting_down": true }))).into_response()
}

// ================= DYNAMIC WEB-BASED LAN CLUSTER CONNECT =================

/// Parses and normalizes Monitor URL via `reqwest::Url`, appending default `:8090` cleanly
/// to the host authority (never to the path) (#63).
fn normalize_monitor_url(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MONITOR_URL_EMPTY");
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let mut url = reqwest::Url::parse(&with_scheme).map_err(|_| "INVALID_MONITOR_URL")?;
    if url.host_str().is_none() {
        return Err("INVALID_MONITOR_HOST");
    }
    if url.port().is_none() && url.scheme() == "http" {
        let _ = url.set_port(Some(8090));
    }
    url.set_path("");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url.as_str().trim_end_matches('/').to_string())
}

fn parse_listen_port(bind_addr: &str) -> u16 {
    bind_addr
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(8080)
}

#[allow(clippy::too_many_arguments)]
async fn apply_peer_map(
    state: &Arc<AppState>,
    self_id: NodeId,
    run_id: String,
    fault_mode: FaultMode,
    cs_mode: shared::CsMode,
    cs_hold_ms: u64,
    lease_ttl_ms: u64,
    peer_urls: &std::collections::BTreeMap<NodeId, String>,
    force_reset: bool,
    is_reconnect_into_fd: bool,
) {
    let now = Instant::now();
    {
        let mut peers = state.peers.write().await;
        peers.retain(|id, _| *id != self_id && peer_urls.contains_key(id));
        for (&id, url) in peer_urls {
            if id == self_id || !(1..=4).contains(&id) {
                continue;
            }
            match peers.get_mut(&id) {
                Some(existing) if existing.url == *url => {
                    existing.last_heartbeat_at = now;
                    existing.suspected = false;
                }
                _ => {
                    peers.insert(
                        id,
                        PeerRuntimeState {
                            url: url.clone(),
                            reachable: false,
                            rtt_ms: None,
                            run_id_match: false,
                            last_heartbeat_at: now,
                            suspected: false,
                            held_resources: Vec::new(),
                            last_reply_granted_at: None,
                        },
                    );
                }
            }
        }
    }

    let safe_lease = lease_ttl_ms.clamp(500, 120_000);
    let safe_hold = cs_hold_ms.min(60_000);
    let mut all_members: BTreeSet<NodeId> = peer_urls
        .keys()
        .copied()
        .filter(|id| (1..=4).contains(id))
        .collect();
    all_members.insert(self_id);

    let (needs_reset, suspect_ms) = {
        let eng = lock_or_recover(&state.engine);
        (
            force_reset || eng.self_id != self_id || eng.run_id != run_id,
            eng.membership.suspect_timeout_ms,
        )
    };

    if needs_reset {
        state
            .reset_runtime_state(
                self_id,
                run_id,
                fault_mode,
                all_members,
                cs_mode,
                safe_hold,
                safe_lease,
                suspect_ms,
                0,
            )
            .await;
        // Bug #22: When reconnecting into an existing FD_LEASE cluster (>= 3 other peers already live),
        // run the 4-step Dynamic Re-join protocol instead of starting with clock=0 & is_synced=true!
        if is_reconnect_into_fd && fault_mode == FaultMode::FdLease && peer_urls.len() >= 3 {
            let st = Arc::clone(state);
            tokio::spawn(async move {
                start_dynamic_rejoin(st).await;
            });
        }
    } else {
        {
            let mut cfg = state.demo_cfg.write().await;
            cfg.cs_mode = cs_mode;
            cfg.cs_hold_ms = safe_hold;
            cfg.lease_ttl_ms = safe_lease;
        }
        let mut eng = lock_or_recover(&state.engine);
        eng.self_id = self_id;
        eng.membership.lease_ttl_ms = safe_lease;
        // Bug #22: In FD_LEASE, do NOT silently overwrite `active_members` from sync-peers;
        // let the reconnecting node enter cleanly via 4-step Dynamic Re-join (`JOIN`/`JOIN_ACK`)!
        if eng.membership.mode != FaultMode::FdLease || fault_mode != FaultMode::FdLease {
            eng.membership.active_members = all_members;
            eng.membership.mode = fault_mode;
        }
    }
}

#[derive(Deserialize)]
pub struct ClusterProbeQuery {
    pub monitor_url: String,
}

/// Proxies `GET {monitor_url}/api/cluster/info` so the Booking UI can show which Node 1..4 slots
/// are already taken (and by which laptop/label) before the user clicks Connect!
pub async fn cluster_probe(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ClusterProbeQuery>,
) -> impl IntoResponse {
    let monitor_url = match normalize_monitor_url(&q.monitor_url) {
        Ok(u) => u,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };
    let url = format!("{monitor_url}/api/cluster/info");
    match state
        .http
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json::<serde_json::Value>().await {
            Ok(v) => (StatusCode::OK, Json(v)).into_response(),
            Err(e) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("Monitor trả JSON không hợp lệ: {e}") })),
            )
                .into_response(),
        },
        Ok(r) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Monitor trả HTTP {}", r.status()) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Không chạm được tới Monitor ({monitor_url}): {e}") })),
        )
            .into_response(),
    }
}

/// Called by the Booking Web UI (`POST /api/cluster/connect`) so a laptop running `node`
/// with zero `.env` can select Node 1..4, enter Laptop 5's IP, and join the LAN cluster live!
pub async fn cluster_connect(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ClusterConnectRequest>,
) -> impl IntoResponse {
    if !(1..=4).contains(&req.node_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "NODE_ID phải từ 1 đến 4" })),
        )
            .into_response();
    }
    let monitor_url = match normalize_monitor_url(&req.monitor_url) {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Địa chỉ Laptop 5 (Monitor) không hợp lệ" })),
            )
                .into_response();
        }
    };

    let port = parse_listen_port(&state.config.bind_addr);
    let desired_label = req
        .node_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| state.node_label());
    let reg_req = ClusterRegisterRequest {
        node_id: req.node_id,
        port,
        node_label: Some(desired_label.clone()),
        advertise_host: req.advertise_host.filter(|s| !s.trim().is_empty()),
        force: req.force,
    };

    let endpoint = format!("{monitor_url}/internal/cluster/register");
    let resp = match state
        .http
        .post(&endpoint)
        .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
        .json(&reg_req)
        .timeout(Duration::from_secs(4))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": format!("Không kết nối được tới Monitor ({monitor_url}): {e}")
                })),
            )
                .into_response();
        }
    };

    if !resp.status().is_success() {
        let code = resp.status();
        let body_json = resp.json::<serde_json::Value>().await.ok();
        if code == StatusCode::CONFLICT {
            return (
                StatusCode::CONFLICT,
                Json(body_json.unwrap_or_else(
                    || json!({ "error": "Node này đã được máy khác chọn!", "code": "SLOT_TAKEN" }),
                )),
            )
                .into_response();
        }
        let msg = body_json
            .as_ref()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()))
            .map(String::from)
            .unwrap_or_else(|| format!("Monitor trả lỗi HTTP {code}"));
        return (StatusCode::BAD_GATEWAY, Json(json!({ "error": msg }))).into_response();
    }

    let reg: ClusterRegisterResponse = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("Phản hồi Monitor không hợp lệ: {e}") })),
            )
                .into_response();
        }
    };

    let final_label = if reg.node_label.trim().is_empty() {
        desired_label
    } else {
        reg.node_label.clone()
    };

    // Switch live identity, Monitor URL, Storage Gateway, Telemetry & Peer table
    state.node_id.store(req.node_id, Ordering::SeqCst);
    *write_or_recover(&state.node_label) = final_label.clone();
    *write_or_recover(&state.registered_url) = Some(reg.registered_url.clone());
    *write_or_recover(&state.monitor_url) = monitor_url.clone();
    state.storage.set_base_url(monitor_url.clone());
    state.telemetry.set_identity(req.node_id, &monitor_url);
    state
        .peers_version
        .store(reg.peers_version, Ordering::SeqCst);
    state.cluster_connected.store(true, Ordering::SeqCst);
    state.storage_reachable.store(true, Ordering::Relaxed);

    apply_peer_map(
        &state,
        req.node_id,
        reg.run_id.clone(),
        reg.fault_mode,
        reg.cs_mode,
        reg.cs_hold_ms,
        reg.lease_ttl_ms,
        &reg.peers,
        true,
        true,
    )
    .await;

    let peer_ids: Vec<NodeId> = reg.peers.keys().copied().collect();
    state.push_local_log(
        0,
        "CONNECTED",
        format!(
            "Đã kết nối Laptop 5 ({monitor_url}) là Node {} '{}' ({}) • Cụm hiện tại: {:?}",
            req.node_id, final_label, reg.registered_url, peer_ids
        ),
    );
    state.telemetry.emit(
        reg.run_id.clone(),
        1,
        0,
        EventKind::NodeStarted,
        None,
        None,
        None,
        None,
        json!({
            "bind_addr": reg.registered_url,
            "node_label": final_label,
            "fault_mode": reg.fault_mode,
            "dynamic_join": true,
        }),
    );

    (StatusCode::OK, Json(reg)).into_response()
}

/// Pushed by Laptop 5 Monitor whenever another laptop connects so all Nodes get updated LAN peer IPs.
/// Enforces monotonic `peers_version` so out-of-order pushes never overwrite newer peer lists (#38).
pub async fn internal_cluster_sync_peers(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ClusterSyncPeersRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if req.peers_version > 0 {
        let prev = state.peers_version.load(Ordering::SeqCst);
        if req.peers_version < prev {
            return (
                StatusCode::OK,
                Json(json!({ "ok": true, "ignored_stale_version": true })),
            )
                .into_response();
        }
        state
            .peers_version
            .fetch_max(req.peers_version, Ordering::SeqCst);
    }

    let self_id = state.node_id();
    apply_peer_map(
        &state,
        self_id,
        req.run_id,
        req.fault_mode,
        req.cs_mode,
        req.cs_hold_ms,
        req.lease_ttl_ms,
        &req.peers,
        false,
        false,
    )
    .await;

    let clk = lock_or_recover(&state.engine).clock.value();
    let members: Vec<NodeId> = req.peers.keys().copied().collect();
    state.push_local_log(
        clk,
        "PEERS_SYNC",
        format!("Đồng bộ danh sách cụm LAN từ Monitor: {:?}", members),
    );

    (
        StatusCode::OK,
        Json(json!({ "ok": true, "node_id": self_id })),
    )
        .into_response()
}

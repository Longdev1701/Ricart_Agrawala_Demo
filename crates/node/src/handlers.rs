use crate::app::{AppState, PeerRuntimeState, MAX_JOBS_PER_SESSION};
use crate::booking::run_booking_job;
use crate::failure_detector::{new_members_set, start_dynamic_rejoin};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    compute_booking_payload_hash, BookingJobRecord, ClusterConnectRequest, ClusterRegisterRequest,
    ClusterRegisterResponse, ClusterSyncPeersRequest, CreateBookingAccepted, CreateBookingRequest,
    CsConfigRequest, DemoResetRequest, EpochPropose, EpochProposeAck, EventKind, FaultKind,
    FaultMode, FdHeartbeat, FdJoin, FdJoinAck, JobStatus, NodeFaultRequest, NodeHealthDto, NodeId,
    NodeStatusDto, RaReply, RaRequest, RejoinRequired, ResourceId, ResourceStatusDto,
    StorageSandboxRequest, TestPrepareRequest, TestSandboxRequest, TestStartRequest,
    INTERNAL_TOKEN_HEADER, MAJORITY_QUORUM,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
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
    if extract_token(headers) == Some(expected) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
}

// ================= PUBLIC HEALTH & CATALOG PROXIES =================

pub async fn health(State(state): State<Arc<AppState>>) -> Json<NodeHealthDto> {
    let (run_id, epoch, fault_mode, is_synced) = {
        let eng = state.engine.lock().expect("engine lock");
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
    if req.customer_name.trim().is_empty() || req.showtime_id <= 0 || req.seat_id <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_BOOKING_INPUT" })),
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
        compute_booking_payload_hash(req.showtime_id, req.seat_id, &req.customer_name);
    let resource = ResourceId::new(req.showtime_id, req.seat_id);

    let (epoch, expected_replies, is_synced, has_majority, mode) = {
        let eng = state.engine.lock().expect("engine lock");
        (
            eng.membership.epoch,
            eng.membership.expected_replies(state.node_id()),
            eng.membership.is_synced,
            eng.membership.has_majority(),
            eng.membership.mode,
        )
    };

    if !is_synced {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_SYNCING_REJOIN" })),
        )
            .into_response();
    }
    if mode == FaultMode::FdLease && !has_majority {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PARTITION_BLOCKED_MINORITY" })),
        )
            .into_response();
    }

    // Idempotency & backpressure check inside JobStore
    {
        let mut jobs = state.jobs.lock().expect("jobs lock");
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
                    status: existing.status,
                    resource: existing.resource,
                }),
            )
                .into_response();
        }
        if jobs.len() >= MAX_JOBS_PER_SESSION {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({ "error": "JOB_STORE_LIMIT_REACHED" })),
            )
                .into_response();
        }
        let rec = BookingJobRecord {
            request_id,
            payload_hash,
            resource,
            customer_name: req.customer_name.trim().to_string(),
            status: JobStatus::Queued,
            epoch,
            request_ts: None,
            replies_received: 0,
            replies_expected: expected_replies,
            received_peers: Vec::new(),
            pending_peers: Vec::new(),
            fencing_token: None,
            lease_remaining_ms: None,
            ticket: None,
            error_code: None,
            updated_at: chrono::Utc::now(),
        };
        jobs.insert(request_id, rec);
    }

    let st = Arc::clone(&state);
    let cust = req.customer_name.trim().to_string();
    tokio::spawn(async move {
        run_booking_job(st, request_id, resource, cust).await;
    });

    (
        StatusCode::ACCEPTED,
        Json(CreateBookingAccepted {
            request_id,
            status: JobStatus::Queued,
            resource,
        }),
    )
        .into_response()
}

pub async fn get_booking_request(
    State(state): State<Arc<AppState>>,
    Path(request_id): Path<Uuid>,
) -> impl IntoResponse {
    let mut job = match state
        .jobs
        .lock()
        .expect("jobs lock")
        .get(&request_id)
        .cloned()
    {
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
        if let Some(deadline) = state
            .cs_deadlines
            .lock()
            .expect("deadlines lock")
            .get(&job.resource)
        {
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
    let deadlines = state.cs_deadlines.lock().expect("deadlines lock").clone();
    let (run_id, clock, epoch, is_synced, fault_mode, active_members, replies_expected, resources) = {
        let eng = state.engine.lock().expect("engine lock");
        let members: Vec<NodeId> = eng.membership.active_members.iter().copied().collect();
        let res_list: Vec<ResourceStatusDto> = eng
            .resources
            .iter()
            .map(|(&resource, rs)| {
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
                    pending_peers: pending,
                    deferred_peers: deferred,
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
            eng.membership.expected_replies(state.node_id()),
            res_list,
        )
    };

    let active_fault = state.fault.read().await.kind;
    let demo_cfg = state.demo_cfg.read().await.clone();
    let peer_health = state.peer_health_list().await;
    let local_ra_logs = state
        .local_logs
        .lock()
        .expect("local_logs lock")
        .iter()
        .cloned()
        .collect();

    Json(NodeStatusDto {
        node_id: state.node_id(),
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

    let (run_id, epoch, clk, mode) = {
        let eng = state.engine.lock().expect("engine lock");
        (
            eng.run_id.clone(),
            eng.membership.epoch,
            eng.clock.value(),
            eng.membership.mode,
        )
    };

    let prev_had_dead = state.fault.read().await.had_dead_crash;
    if req.fault == FaultKind::None
        && req.trigger_rejoin
        && prev_had_dead
        && mode == FaultMode::StrictRa
    {
        state.push_local_log(
            clk,
            "BLOCKED",
            "409 REJOIN_NOT_ALLOWED_IN_STRICT_RA — Đổi sang FD_LEASE hoặc Reset cụm!".into(),
        );
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "REJOIN_NOT_ALLOWED_IN_STRICT_RA" })),
        )
            .into_response();
    }

    {
        let mut f = state.fault.write().await;
        f.kind = req.fault;
        f.delay_ms = req.delay_ms;
        f.drop_rate = req.drop_rate;
        f.blocked_peers = req.blocked_peers.iter().copied().collect::<HashSet<_>>();
        if req.fault == FaultKind::Dead {
            f.had_dead_crash = true;
        } else if req.fault == FaultKind::None {
            f.had_dead_crash = false;
        }
    }

    if req.fault == FaultKind::Dead {
        state
            .engine
            .lock()
            .expect("engine lock")
            .simulate_crash_ram_loss();
        state.push_local_log(
            clk,
            "FAULT_DEAD",
            "Tự bật DEAD — ngừng RA & Heartbeat, xóa deferred_queue RAM".into(),
        );
    } else if req.fault == FaultKind::None {
        state.push_local_log(clk, "RECOVERED", "Đã tắt sự cố cục bộ".into());
        if req.trigger_rejoin && mode == FaultMode::FdLease {
            let st = Arc::clone(&state);
            tokio::spawn(async move {
                start_dynamic_rejoin(st).await;
            });
        }
    } else {
        state.push_local_log(
            clk,
            "FAULT_INJ",
            format!("Bật sự cố cục bộ {:?}", req.fault),
        );
    }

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
        }),
    );

    (
        StatusCode::OK,
        Json(json!({ "ok": true, "fault": req.fault })),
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
    apply_cs_config_internal(&state, &req).await;
    (StatusCode::OK, Json(json!({ "ok": true }))).into_response()
}

pub async fn release_local_cs(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let released = state.release_all_manual_cs();
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "released": released })),
    )
        .into_response()
}

async fn apply_cs_config_internal(state: &AppState, req: &CsConfigRequest) {
    {
        let mut cfg = state.demo_cfg.write().await;
        cfg.cs_mode = req.cs_mode;
        cfg.cs_hold_ms = req.cs_hold_ms;
        cfg.lease_ttl_ms = req.lease_ttl_ms;
    }
    let clk = {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.membership.lease_ttl_ms = req.lease_ttl_ms;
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
            req.cs_mode, req.cs_hold_ms, req.lease_ttl_ms
        ),
    );
}

// ================= INTERNAL RA HANDLERS (NEVER ACQUIRE local_gate!) =================

pub async fn internal_ra_request(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<RaRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(req.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    // Touch heartbeat timestamp if peer communicates (False Positive Lag recovery!)
    if let Some(p) = state.peers.write().await.get_mut(&req.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }

    let result = {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.on_request(&req)
    };
    match result {
        Ok(actions) => {
            let clk = state.engine.lock().expect("engine lock").clock.value();
            let deferred = actions.iter().any(|a| {
                matches!(
                    a,
                    ra_core::Action::EmitEvent {
                        kind: EventKind::ReplyDeferred,
                        ..
                    }
                )
            });
            if deferred {
                state.push_local_log(
                    clk,
                    "DEFER",
                    format!(
                        "Hoãn REPLY cho N{} (ts={}, {}:{} )",
                        req.sender_id,
                        req.request_ts,
                        req.resource.showtime_id,
                        req.resource.seat_id
                    ),
                );
            } else {
                state.push_local_log(
                    clk,
                    "SEND_REPLY",
                    format!(
                        "Nhận REQUEST từ N{}(ts={}) → trả REPLY ngay",
                        req.sender_id, req.request_ts
                    ),
                );
            }
            state.dispatch_actions(actions);
            (StatusCode::ACCEPTED, Json(json!({ "ack": true }))).into_response()
        }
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
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(reply.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    if let Some(p) = state.peers.write().await.get_mut(&reply.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }

    let result = {
        let mut eng = state.engine.lock().expect("engine lock");
        let res = eng.on_reply(&reply);
        let snap = eng
            .resources
            .get(&reply.resource)
            .and_then(|r| r.active.as_ref())
            .filter(|a| a.id == reply.request_id)
            .map(|a| {
                let mut pending: Vec<NodeId> = a.pending.iter().copied().collect();
                pending.sort();
                let mut received: Vec<NodeId> = a.received.iter().copied().collect();
                received.sort();
                (
                    a.epoch,
                    a.ts,
                    received,
                    pending,
                    eng.membership.expected_replies(state.node_id()),
                )
            });
        (res, snap, eng.clock.value())
    };
    match result {
        (Ok(actions), snap, clk) => {
            if let Some((epoch, ts, received, pending, expected)) = snap {
                let mut jobs = state.jobs.lock().expect("jobs lock");
                if let Some(job) = jobs.get_mut(&reply.request_id) {
                    job.epoch = epoch;
                    job.request_ts = Some(ts);
                    job.replies_received = received.len();
                    job.replies_expected = expected;
                    job.received_peers = received;
                    job.pending_peers = pending;
                    job.updated_at = chrono::Utc::now();
                }
            }
            state.push_local_log(
                clk,
                "RECV_REPLY",
                format!(
                    "Nhận REPLY từ N{} cho {}:{} [clk={}]",
                    reply.sender_id, reply.resource.showtime_id, reply.resource.seat_id, clk
                ),
            );
            state.dispatch_actions(actions);
            (StatusCode::ACCEPTED, Json(json!({ "ack": true }))).into_response()
        }
        (Err(e), _, _) => (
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
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(hb.sender_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if state.current_run_id() != hb.run_id {
        return StatusCode::CONFLICT.into_response();
    }
    if state.engine.lock().expect("engine lock").membership.mode != FaultMode::FdLease {
        return StatusCode::NO_CONTENT.into_response();
    }

    if let Some(p) = state.peers.write().await.get_mut(&hb.sender_id) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
        p.held_resources = hb.held_resources;
    }

    // Adopt higher majority epoch if peer already moved ahead
    if hb.active_members.len() >= MAJORITY_QUORUM {
        let actions = {
            let mut eng = state.engine.lock().expect("engine lock");
            if eng.membership.mode == FaultMode::FdLease && hb.epoch > eng.membership.epoch {
                let set = new_members_set(&hb.active_members);
                if set.contains(&state.node_id()) {
                    eng.apply_epoch_change(hb.epoch, set, "Đồng bộ Epoch từ Heartbeat")
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            }
        };
        state.dispatch_actions(actions);
    }

    StatusCode::ACCEPTED.into_response()
}

pub async fn internal_fd_epoch_propose(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(prop): Json<EpochPropose>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(prop.proposer_id) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if state.current_run_id() != prop.run_id {
        return StatusCode::CONFLICT.into_response();
    }

    let peer_suspected = state
        .peers
        .read()
        .await
        .get(&prop.suspected_peer)
        .map(|p| p.suspected || !p.reachable)
        .unwrap_or(true);

    let (accepted, cur_epoch, actions) = {
        let mut eng = state.engine.lock().expect("engine lock");
        if eng.membership.mode == FaultMode::FdLease
            && prop.proposed_epoch > eng.membership.epoch
            && prop.proposed_members.len() >= MAJORITY_QUORUM
            && peer_suspected
        {
            let set = new_members_set(&prop.proposed_members);
            let acts = eng.apply_epoch_change(prop.proposed_epoch, set, &prop.reason);
            (true, eng.membership.epoch, acts)
        } else {
            (false, eng.membership.epoch, Vec::new())
        }
    };

    if accepted {
        let clk = state.engine.lock().expect("engine lock").clock.value();
        state.push_local_log(
            clk,
            "EPOCH_CHG",
            format!(
                "Đồng ý Epoch {} (đề xuất bởi N{}, loại N{})",
                cur_epoch, prop.proposer_id, prop.suspected_peer
            ),
        );
        state.dispatch_actions(actions);
    }

    (
        StatusCode::OK,
        Json(EpochProposeAck {
            accepted,
            voter_id: state.node_id(),
            current_epoch: cur_epoch,
        }),
    )
        .into_response()
}

pub async fn internal_fd_join(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(join_msg): Json<FdJoin>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(join_msg.joining_node) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if state.current_run_id() != join_msg.run_id {
        return StatusCode::CONFLICT.into_response();
    }

    if let Some(p) = state.peers.write().await.get_mut(&join_msg.joining_node) {
        p.last_heartbeat_at = Instant::now();
        p.suspected = false;
    }

    let (ack, actions) = {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.handle_peer_join(join_msg.joining_node)
    };
    state.push_local_log(
        ack.clock,
        "JOIN_ACK",
        format!(
            "Bước 2: Nhận JOIN({}) → Epoch {}, gửi JOIN_ACK & REQUEST bù nếu đang WANTED",
            join_msg.joining_node, ack.epoch
        ),
    );
    state.dispatch_actions(actions);

    if let Some(url) = state
        .peers
        .read()
        .await
        .get(&join_msg.joining_node)
        .map(|p| p.url.clone())
    {
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        tokio::spawn(async move {
            let _ = http
                .post(format!("{url}/internal/fd/join-ack"))
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&ack)
                .timeout(Duration::from_millis(1500))
                .send()
                .await;
        });
    }

    StatusCode::ACCEPTED.into_response()
}

pub async fn internal_fd_join_ack(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(ack): Json<FdJoinAck>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let actions = {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.on_join_ack(&ack)
    };
    let (synced, clk, ep) = {
        let eng = state.engine.lock().expect("engine lock");
        (
            eng.membership.is_synced,
            eng.clock.value(),
            eng.membership.epoch,
        )
    };
    if synced {
        state.push_local_log(
            clk,
            "SYNCED",
            format!("Bước 3–4: Đủ JOIN_ACK → Clock={clk}, Epoch={ep}, bật is_synced=true!"),
        );
    }
    state.dispatch_actions(actions);
    StatusCode::ACCEPTED.into_response()
}

pub async fn internal_fd_rejoin_required(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(msg): Json<RejoinRequired>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let clk = state.engine.lock().expect("engine lock").clock.value();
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

    // Clear all faults, release any pending manual CS waits, reset EngineState & JobStore
    *state.fault.write().await = Default::default();
    state.release_all_manual_cs();
    state.cs_deadlines.lock().expect("deadlines lock").clear();
    state.jobs.lock().expect("jobs lock").clear();
    state.local_logs.lock().expect("local_logs lock").clear();
    state
        .ready_notifiers
        .lock()
        .expect("notifiers lock")
        .clear();
    state.telemetry.reset_sequence();

    {
        let mut cfg = state.demo_cfg.write().await;
        cfg.cs_mode = req.cs_mode;
        cfg.cs_hold_ms = req.cs_hold_ms;
        cfg.lease_ttl_ms = req.lease_ttl_ms;
        cfg.artificial_delay_ms = req.artificial_delay_ms;
        cfg.barrier_hold_outbound = false;
    }

    let mut all_members: BTreeSet<NodeId> = state.peers.read().await.keys().copied().collect();
    all_members.insert(state.node_id());

    let now = Instant::now();
    for p in state.peers.write().await.values_mut() {
        p.last_heartbeat_at = now;
        p.suspected = false;
        p.held_resources.clear();
    }

    {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.reset(
            req.new_run_id.clone(),
            req.fault_mode,
            all_members,
            req.suspect_timeout_ms,
            req.lease_ttl_ms,
        );
    }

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
    {
        let mut cfg = state.demo_cfg.write().await;
        if let Some(d) = req.delay_ms {
            cfg.artificial_delay_ms = d;
        }
        if let Some(h) = req.cs_hold_ms {
            cfg.cs_hold_ms = h;
        }
        if let Some(l) = req.lease_ttl_ms {
            cfg.lease_ttl_ms = l;
        }
        if let Some(b) = req.barrier_hold_outbound {
            cfg.barrier_hold_outbound = b;
            if !b {
                state.outbound_barrier.notify_waiters();
            }
        }
    }
    if let Some(m) = req.fault_mode {
        state.engine.lock().expect("engine lock").membership.mode = m;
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
    if req.action.eq_ignore_ascii_case("RELEASE_BARRIER") {
        state.demo_cfg.write().await.barrier_hold_outbound = false;
        state.outbound_barrier.notify_waiters();
        return (StatusCode::OK, Json(json!({ "released": true }))).into_response();
    }
    let showtime_id = req.showtime_id.unwrap_or(101);
    let seat_id = req.seat_id.unwrap_or(5);
    let customer = req
        .customer_name
        .unwrap_or_else(|| format!("Guest N{}", state.node_id()));
    let booking = CreateBookingRequest {
        showtime_id,
        seat_id,
        customer_name: customer,
        client_request_id: Some(Uuid::new_v4()),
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
    // Spec invariant: NEVER allow use_read_barrier=true inside RA_ON CS (would deadlock!)
    if req.mode == "RA_ON" && req.use_read_barrier {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "READ_BARRIER_FORBIDDEN_IN_RA_ON" })),
        )
            .into_response();
    }

    let attempt_id = Uuid::new_v4();
    let run_id = state.current_run_id();
    let resource = ResourceId::new(req.showtime_id, req.seat_id);

    if req.mode == "RA_OFF" {
        let (epoch, clk) = {
            let eng = state.engine.lock().expect("engine lock");
            (eng.membership.epoch, eng.clock.value())
        };
        let storage_req = StorageSandboxRequest {
            attempt_id,
            run_id: run_id.clone(),
            mode: "RA_OFF".into(),
            showtime_id: req.showtime_id,
            seat_id: req.seat_id,
            node_id: state.node_id(),
            read_delay_ms: req.read_delay_ms,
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
                            "⚡ Sandbox RA_OFF ghi thẳng ({}:{}) — KHÔNG khóa CS!",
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

    // RA_ON: acquire full Ricart–Agrawala CS before calling Storage Gateway sandbox_book!
    let gate = state.local_gate(resource);
    let _guard = gate.lock().await;
    let begin_res = {
        let mut eng = state.engine.lock().expect("engine lock");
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
    state.dispatch_actions(acts);

    let notifier = state.get_or_create_notifier(attempt_id);
    loop {
        let notified = notifier.notified();
        let ready = {
            let eng = state.engine.lock().expect("engine lock");
            eng.resources
                .get(&resource)
                .and_then(|r| r.active.as_ref())
                .map(|a| a.id == attempt_id && a.pending.is_empty())
                .unwrap_or(false)
        };
        if ready {
            break;
        }
        let _ = tokio::time::timeout(Duration::from_millis(400), notified).await;
    }

    let enter_acts = {
        let mut eng = state.engine.lock().expect("engine lock");
        match eng.try_enter(resource, attempt_id) {
            Ok((_, a)) => a,
            Err(e) => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": format!("{e}") })),
                )
                    .into_response()
            }
        }
    };
    state.dispatch_actions(enter_acts);

    let storage_req = StorageSandboxRequest {
        attempt_id,
        run_id: run_id.clone(),
        mode: "RA_ON".into(),
        showtime_id: req.showtime_id,
        seat_id: req.seat_id,
        node_id: state.node_id(),
        read_delay_ms: req.read_delay_ms,
        use_read_barrier: false,
        expected_participants: None,
    };
    let res = state.storage.sandbox_book(&storage_req).await;

    let (epoch, clk, fin_acts) = {
        let mut eng = state.engine.lock().expect("engine lock");
        let ep = eng.membership.epoch;
        let c = eng.clock.value();
        let acts = eng.finish(resource, attempt_id).unwrap_or_default();
        (ep, c, acts)
    };
    match &res {
        Ok(resp) if resp.outcome == "SUCCESS" => {
            state.telemetry.emit(
                run_id,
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
                    "🛡️ Sandbox RA_ON đặt thành công ({}:{}) trong CS ✓",
                    resource.showtime_id, resource.seat_id
                ),
            );
        }
        Ok(resp) => {
            state.telemetry.emit(
                run_id,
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
                    "🛡️ Sandbox RA_ON từ chối ({}:{}) — ghế đã có chủ",
                    resource.showtime_id, resource.seat_id
                ),
            );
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
                json!({ "mode": "RA_ON", "error": e }),
            );
        }
    }
    state.dispatch_actions(fin_acts);

    match res {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response(),
    }
}

pub async fn internal_admin_shutdown(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    state.shutdown_notify.notify_waiters();
    (StatusCode::OK, Json(json!({ "shutting_down": true }))).into_response()
}

// ================= DYNAMIC WEB-BASED LAN CLUSTER CONNECT =================

fn normalize_monitor_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    // Append default :8090 if host has no explicit port
    if let Some(after_scheme) = with_scheme
        .strip_prefix("http://")
        .or_else(|| with_scheme.strip_prefix("https://"))
    {
        let host_part = after_scheme.split('/').next().unwrap_or(after_scheme);
        if !host_part.contains(':') {
            return format!("{with_scheme}:8090");
        }
    }
    with_scheme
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
) {
    let now = Instant::now();
    {
        let mut peers = state.peers.write().await;
        peers.retain(|id, _| *id != self_id && peer_urls.contains_key(id));
        for (&id, url) in peer_urls {
            if id == self_id {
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
                        },
                    );
                }
            }
        }
    }

    {
        let mut cfg = state.demo_cfg.write().await;
        cfg.cs_mode = cs_mode;
        cfg.cs_hold_ms = cs_hold_ms;
        cfg.lease_ttl_ms = lease_ttl_ms;
    }

    let mut all_members: BTreeSet<NodeId> = peer_urls.keys().copied().collect();
    all_members.insert(self_id);

    let mut eng = state.engine.lock().expect("engine lock");
    let needs_reset = force_reset || eng.self_id != self_id || eng.run_id != run_id;
    eng.self_id = self_id;
    if needs_reset {
        let suspect_ms = eng.membership.suspect_timeout_ms;
        eng.reset(run_id, fault_mode, all_members, suspect_ms, lease_ttl_ms);
    } else {
        eng.membership.active_members = all_members;
        eng.membership.mode = fault_mode;
        eng.membership.lease_ttl_ms = lease_ttl_ms;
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
    if q.monitor_url.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Thiếu monitor_url" })),
        )
            .into_response();
    }
    let monitor_url = normalize_monitor_url(&q.monitor_url);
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
    if req.monitor_url.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Vui lòng nhập IP của Laptop 5 (Monitor)" })),
        )
            .into_response();
    }

    let monitor_url = normalize_monitor_url(&req.monitor_url);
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
    *state.node_label.write().expect("node_label lock") = final_label.clone();
    *state.registered_url.write().expect("registered_url lock") = Some(reg.registered_url.clone());
    *state.monitor_url.write().expect("monitor_url lock") = monitor_url.clone();
    state.storage.set_base_url(monitor_url.clone());
    state.telemetry.set_identity(req.node_id, &monitor_url);
    state.telemetry.reset_sequence();
    state.jobs.lock().expect("jobs lock").clear();
    *state.fault.write().await = Default::default();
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
pub async fn internal_cluster_sync_peers(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ClusterSyncPeersRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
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
    )
    .await;

    let clk = state.engine.lock().expect("engine lock").clock.value();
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

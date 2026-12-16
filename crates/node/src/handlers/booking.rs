use crate::app::{lock_or_recover, AppState, MAX_ACTIVE_INFLIGHT_JOBS, MAX_JOBS_PER_SESSION};
use crate::booking::run_booking_job;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    compute_booking_payload_hash_batch, BookingJobRecord, CreateBookingAccepted,
    CreateBookingRequest, FaultKind, FaultMode, JobStatus, NodeHealthDto, NodeId, NodeStatusDto,
    ResourceId, ResourceStatusDto,
};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

// ================= PUBLIC HEALTH & CATALOG PROXIES =================

pub async fn health(State(state): State<Arc<AppState>>) -> Json<NodeHealthDto> {
    let (run_id, epoch, fault_mode, is_synced) = {
        let eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        (eng.run_id().to_string(), m.epoch, m.mode, m.is_synced)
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

fn check_existing_idempotent_job(
    existing: &BookingJobRecord,
    request_id: Uuid,
    payload_hash: &str,
    self_id: NodeId,
) -> axum::response::Response {
    if existing.payload_hash != payload_hash {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "IDEMPOTENCY_PAYLOAD_MISMATCH" })),
        )
            .into_response();
    }
    (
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
        .into_response()
}

pub async fn create_booking(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateBookingRequest>,
) -> impl IntoResponse {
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

    let request_id = req.client_request_id.unwrap_or_else(Uuid::new_v4);
    let payload_hash =
        compute_booking_payload_hash_batch(req.showtime_id, &seat_ids, &req.customer_name);
    let self_id = state.node_id();

    // Perform idempotency lookup BEFORE transient 503 availability checks (`is_dead`, `!is_synced`,
    // `!has_live_quorum`, etc.) so duplicate retries always return existing job or 409 mismatch.
    if req.client_request_id.is_some() {
        let jobs = lock_or_recover(&state.jobs);
        if let Some(existing) = jobs.get(&request_id) {
            return check_existing_idempotent_job(existing, request_id, &payload_hash, self_id);
        }
    }

    if state.shutting_down.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_SHUTTING_DOWN" })),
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

    let resources: Vec<ResourceId> = seat_ids
        .iter()
        .map(|&sid| ResourceId::new(req.showtime_id, sid))
        .collect();
    let resource = resources[0];

    let (epoch, expected_replies, is_synced, has_majority, member_count, mode) = {
        let eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        (
            m.epoch,
            m.expected_replies(self_id),
            m.is_synced,
            m.has_majority(self_id),
            m.active_members.len(),
            m.mode,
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

    // Re-check idempotency atomically with insert, active concurrency cap & LRU eviction.
    {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(existing) = jobs.get(&request_id) {
            return check_existing_idempotent_job(existing, request_id, &payload_hash, self_id);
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
        if let Some((owner, deadline)) = lock_or_recover(&state.cs_deadlines).get(&job.resource) {
            if *owner == job.request_id {
                job.lease_remaining_ms = Some(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis() as u64,
                );
            }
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

// ================= NODE STATUS =================

pub async fn node_status(State(state): State<Arc<AppState>>) -> Json<NodeStatusDto> {
    let deadlines = lock_or_recover(&state.cs_deadlines).clone();
    let self_id = state.node_id();
    let (run_id, clock, epoch, is_synced, fault_mode, active_members, replies_expected, resources) = {
        let eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        let members: Vec<NodeId> = m.active_members.iter().copied().collect();
        let res_list: Vec<ResourceStatusDto> = eng
            .resources()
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
                deferred.dedup();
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
                    lease_remaining_ms: deadlines.get(&resource).map(|(_, dl)| {
                        dl.saturating_duration_since(Instant::now()).as_millis() as u64
                    }),
                }
            })
            .collect();
        (
            eng.run_id().to_string(),
            eng.clock(),
            m.epoch,
            m.is_synced,
            m.mode,
            members,
            m.expected_replies(self_id),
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

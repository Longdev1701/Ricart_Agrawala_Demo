use crate::app::{lock_or_recover, AppState};
use crate::booking::{wait_and_enter_cs_batch, CsLifecycleGuard, RaWaitOutcome};
use crate::failure_detector::start_dynamic_rejoin;
use crate::handlers::{booking::create_booking, check_token};
use crate::storage_client::StorageClient;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde_json::json;
use shared::{
    CreateBookingRequest, EventKind, FaultMode, ResourceId, StorageSandboxRequest,
    TestPrepareRequest, TestSandboxRequest, TestStartRequest,
};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

// ================= TEST MODE & SANDBOX HANDLERS =================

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
    }
    if let Some(b) = req.barrier_hold_outbound {
        state.set_outbound_barrier(b);
    }

    let mut switched_to_fd = false;
    {
        let mut eng = lock_or_recover(&state.engine);
        if let Some(m) = req.fault_mode {
            if eng.membership().mode != FaultMode::FdLease && m == FaultMode::FdLease {
                switched_to_fd = true;
            }
            eng.set_fault_mode(m);
        } else if let Some(ref sm) = req.sandbox_mode {
            if sm.eq_ignore_ascii_case("RA_OFF") {
                eng.set_fault_mode(FaultMode::RaOff);
            }
        }
    }

    if switched_to_fd {
        let now = Instant::now();
        *lock_or_recover(&state.fd_started_at) = now;
        for p in state.peers.write().await.values_mut() {
            p.last_heartbeat_at = now;
            p.suspected = false;
        }
        let is_synced_now = lock_or_recover(&state.engine).membership().is_synced;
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
        state.set_outbound_barrier(false);
        return (StatusCode::OK, Json(json!({ "released": true }))).into_response();
    }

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
    // Spec invariant: NEVER allow use_read_barrier=true inside RA_ON CS (would deadlock).
    if req.mode == "RA_ON" && req.use_read_barrier {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "READ_BARRIER_FORBIDDEN_IN_RA_ON" })),
        )
            .into_response();
    }

    // Reject DEAD nodes up front for BOTH `RA_OFF` and `RA_ON`.
    if state.fault.read().await.is_dead() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NODE_FAULT_DEAD" })),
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
    let safe_read_delay_ms = req.read_delay_ms.min(10_000);

    if req.mode == "RA_OFF" {
        let (epoch, clk) = {
            let eng = lock_or_recover(&state.engine);
            (eng.membership().epoch, eng.clock())
        };
        let storage_req = StorageSandboxRequest {
            attempt_id,
            run_id: run_id.clone(),
            mode: "RA_OFF".into(),
            showtime_id: req.showtime_id,
            seat_id: req.seat_id,
            node_id: state.node_id(),
            read_delay_ms: safe_read_delay_ms,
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
                            "[RA_OFF] Sandbox ghi trực tiếp ({}:{}) — không có điều phối loại trừ tương hỗ",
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
                    json!({ "mode": "RA_OFF", "error": e, "resources": [resource] }),
                );
                (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response()
            }
        };
    }

    // RA_ON: acquire full Ricart-Agrawala CS using shared wait helper, enforce lease_ttl_ms,
    // re-verify HELD && is_synced before storage call, and handle uncertain outcome safely.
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

    let entered = match wait_and_enter_cs_batch(
        &state,
        &run_id,
        my_fault_gen,
        &[resource],
        attempt_id,
        false,
        Some(Duration::from_secs(15)),
    )
    .await
    {
        RaWaitOutcome::Entered(res) => res,
        RaWaitOutcome::SessionChanged => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "SESSION_RESET_ABORT" })),
            )
                .into_response();
        }
        RaWaitOutcome::Abort {
            http_status,
            error_code,
            ..
        } => {
            return (http_status, Json(json!({ "error": error_code }))).into_response();
        }
    };

    let _cs_guard = CsLifecycleGuard::new(Arc::clone(&state), attempt_id, vec![resource]);
    state.dispatch_actions(run_id.clone(), entered.actions);

    let fault_mode = lock_or_recover(&state.engine).membership().mode;
    let lease_ttl_ms = state.demo_cfg.read().await.lease_ttl_ms;
    let lease_deadline = Instant::now() + Duration::from_millis(lease_ttl_ms);
    if fault_mode == FaultMode::FdLease {
        state.set_cs_deadlines_batch(attempt_id, &[resource], lease_deadline);
    }

    // Enforce lease TTL and re-verify `HELD && is_synced` right before calling Storage Gateway.
    let remaining_lease = lease_deadline.saturating_duration_since(Instant::now());
    if fault_mode == FaultMode::FdLease && remaining_lease < Duration::from_millis(50) {
        let acts = {
            let mut eng = lock_or_recover(&state.engine);
            eng.abort_held_on_lease_expired(resource, attempt_id)
                .unwrap_or_default()
        };
        state.dispatch_actions(run_id, acts);
        return (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({ "error": "CS_LEASE_EXPIRED" })),
        )
            .into_response();
    }

    let still_holding = {
        let eng = lock_or_recover(&state.engine);
        eng.run_id() == run_id
            && eng.is_holding_all(&[resource], attempt_id)
            && eng.membership().is_synced
    };
    if !still_holding {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "NODE_EVICTED_BEFORE_COMMIT" })),
        )
            .into_response();
    }

    let storage_timeout = if fault_mode == FaultMode::FdLease {
        remaining_lease
    } else {
        StorageClient::sandbox_book_timeout(safe_read_delay_ms)
    };
    let storage_req = StorageSandboxRequest {
        attempt_id,
        run_id: run_id.clone(),
        mode: "RA_ON".into(),
        showtime_id: req.showtime_id,
        seat_id: req.seat_id,
        node_id: state.node_id(),
        read_delay_ms: safe_read_delay_ms,
        use_read_barrier: false,
        expected_participants: None,
    };
    let res = state
        .storage
        .sandbox_book_with_timeout(&storage_req, storage_timeout)
        .await;
    state.clear_cs_deadlines_batch(attempt_id, &[resource]);

    let (epoch, clk) = {
        let eng = lock_or_recover(&state.engine);
        (eng.membership().epoch, eng.clock())
    };

    match res {
        Ok(resp) => {
            if resp.outcome == "SUCCESS" {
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
                        "[RA_ON] Sandbox xác nhận giao dịch ({}:{}) trong vùng găng (CS)",
                        resource.showtime_id, resource.seat_id
                    ),
                );
            } else {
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
                        "[RA_ON] Sandbox từ chối ({}:{}) — ghế đã được xác nhận đặt trước",
                        resource.showtime_id, resource.seat_id
                    ),
                );
            }
            let fin_acts = {
                let mut eng = lock_or_recover(&state.engine);
                if eng.run_id() == run_id {
                    eng.finish(resource, attempt_id).unwrap_or_default()
                } else {
                    Vec::new()
                }
            };
            state.dispatch_actions(run_id, fin_acts);
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(e) => {
            let definite_pre_begin =
                e == "STORAGE_CONNECT_REFUSED" || e.starts_with("STORAGE_HTTP_4");
            state.telemetry.emit(
                run_id.clone(),
                epoch,
                clk,
                EventKind::BookingError,
                Some(resource),
                Some(attempt_id),
                None,
                None,
                json!({
                    "mode": "RA_ON",
                    "error": e,
                    "pre_begin": definite_pre_begin,
                    "uncertain_outcome": !definite_pre_begin,
                    "resources": [resource],
                }),
            );
            if definite_pre_begin {
                let fin_acts = {
                    let mut eng = lock_or_recover(&state.engine);
                    if eng.run_id() == run_id {
                        eng.finish(resource, attempt_id).unwrap_or_default()
                    } else {
                        Vec::new()
                    }
                };
                state.dispatch_actions(run_id, fin_acts);
            } else if fault_mode == FaultMode::FdLease {
                // Indeterminate outcome in FD_LEASE: wait full lease_deadline before releasing CS.
                let wait_rem = lease_deadline.saturating_duration_since(Instant::now());
                if !wait_rem.is_zero() {
                    sleep(wait_rem).await;
                }
                if state.current_run_id() == run_id {
                    let fin_acts = {
                        let mut eng = lock_or_recover(&state.engine);
                        eng.abort_held_on_lease_expired(resource, attempt_id)
                            .unwrap_or_default()
                    };
                    state.dispatch_actions(run_id, fin_acts);
                }
            }
            // In STRICT_RA with uncertain outcome, do NOT blindly release CS.
            (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": e }))).into_response()
        }
    }
}

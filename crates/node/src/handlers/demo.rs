use crate::app::{lock_or_recover, AppState};
use crate::failure_detector::start_dynamic_rejoin;
use crate::handlers::check_token;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde_json::json;
use shared::{
    is_valid_node_id, CsConfigRequest, DemoResetRequest, EventKind, FaultKind, FaultMode,
    NodeFaultRequest, NodeId,
};
use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

// ================= LOCAL FAULT, CS CONTROLS & DEMO RESET =================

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

    let (prev_kind, prev_had_dead) = {
        let f = state.fault.read().await;
        (f.kind, f.had_dead_crash)
    };

    // Block direct transition from Dead (or post-Dead unrecovered state) into another fault kind
    // so `is_synced=false` never gets stranded in limbo without recovering cleanly first.
    if prev_had_dead && req.fault != FaultKind::Dead && req.fault != FaultKind::None {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "MUST_RECOVER_FROM_DEAD_FIRST" })),
        )
            .into_response();
    }

    let self_id = state.node_id();
    let (run_id, epoch, clk, mode, is_synced_before, in_active_before) = {
        let eng = lock_or_recover(&state.engine);
        let m = eng.membership();
        (
            eng.run_id().to_string(),
            m.epoch,
            eng.clock(),
            m.mode,
            m.is_synced,
            m.active_members.contains(&self_id),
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
            .filter(|id| is_valid_node_id(*id))
            .collect::<HashSet<_>>();
        if req.fault == FaultKind::Dead {
            f.had_dead_crash = true;
        } else if req.fault == FaultKind::None && !rejoin_hung_strict_ra {
            f.had_dead_crash = false;
        }
    }

    if req.fault == FaultKind::Dead {
        state.fault_gen.fetch_add(1, Ordering::SeqCst);
        lock_or_recover(&state.engine).simulate_crash_ram_loss();
        lock_or_recover(&state.cs_deadlines).clear();
        state.release_all_manual_cs();
        state.notify_all_ready();
        state.fail_inflight_jobs("NODE_FAULT_DEAD");
        state.push_local_log(
            clk,
            "FAULT_DEAD",
            "Kích hoạt mô phỏng sự cố dừng (DEAD) — ngắt giao thức RA & Heartbeat, xóa trạng thái bộ nhớ RAM".into(),
        );
    } else if req.fault == FaultKind::None {
        // Reset stale peer heartbeat timers on recovery so healthy peers are not falsely suspected.
        let now = Instant::now();
        *lock_or_recover(&state.fd_started_at) = now;
        for p in state.peers.write().await.values_mut() {
            p.last_heartbeat_at = now;
            p.suspected = false;
        }
        if rejoin_hung_strict_ra {
            state.push_local_log(
                clk,
                "REJOIN_REQ",
                "Đã thoát trạng thái DEAD trong STRICT_RA — kiểm tra khả năng tái gia nhập cụm..."
                    .into(),
            );
            state.push_local_log(
                clk,
                "BLOCKED",
                "[STRICT_RA] Bế tắc tái gia nhập (Sync: NO) — thuật toán Ricart–Agrawala nguyên bản (1981) không hỗ trợ giao thức JOIN/JOIN_ACK và Heartbeat. Nút không thể tự đồng bộ và các nút đang chờ REPLY tiếp tục bị chặn cho đến khi thực hiện Reset cụm hoặc chuyển sang FD_LEASE.".into(),
            );
        } else {
            state.push_local_log(
                clk,
                "RECOVERED",
                "Đã vô hiệu hóa mô phỏng sự cố cục bộ".into(),
            );
            // When healing a Partition on a still-synced active node without a Dead crash
            // (e.g., symmetric 2-2 partition heal), do NOT drop `is_synced` immediately!
            // Letting Heartbeat resume avoids 4-node mutual `!is_synced` deadlock; if a majority
            // DID evict this node during a 3-1 partition, the first Heartbeat / REJOIN_REQUIRED
            // immediately triggers `start_dynamic_rejoin`.
            let healing_clean_partition = prev_kind == FaultKind::Partition
                && !prev_had_dead
                && in_active_before
                && is_synced_before;
            let needs_rejoin = if healing_clean_partition {
                req.trigger_rejoin
            } else {
                req.trigger_rejoin || prev_had_dead || !is_synced_before || !in_active_before
            };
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
            format!("Kích hoạt mô phỏng sự cố cục bộ: {:?}", req.fault),
        );
    }

    let is_synced_after = lock_or_recover(&state.engine).membership().is_synced;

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
    let clk = lock_or_recover(&state.engine).clock();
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

/// Graceful shutdown: stops accepting new bookings and waits up to 4s for any active HELD
/// resources to finish committing and flush deferred REPLYs before stopping.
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
            let any_held = !lock_or_recover(&st.engine).held_resources().is_empty();
            if !any_held {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        st.shutdown_notify.notify_waiters();
    });
    (StatusCode::OK, Json(json!({ "shutting_down": true }))).into_response()
}

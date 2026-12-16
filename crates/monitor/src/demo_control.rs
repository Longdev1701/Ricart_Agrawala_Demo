use crate::state::{lock_or_recover, MonitorState, ResetInProgressGuard};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    is_valid_node_id, CsConfigRequest, DemoResetRequest, FaultKind, NodeHealthDto,
    TestSandboxRequest, INTERNAL_TOKEN_HEADER,
};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tracing::error;

/// Serialized, safe Demo Reset (#29, #39, #C7):
/// 1. Locks `demo_reset_lock` & acquires RAII `reset_in_progress` guard so in-flight
///    `internal_book` / `internal_sandbox_book` reject cleanly with 503.
/// 2. Brief 150ms drain lets already-running queries finish before DB cleanup.
/// 3. Runs DB TRUNCATE (or showtime-scoped DELETE) FIRST with `SET LOCAL lock_timeout = '3s'`;
///    does NOT overwrite `expected_run_id` / `current_fault_mode` if DB cleanup fails!
/// 4. Commits new Monitor state, resets `ingest_enabled = true`, truncates same-run_id JSONL,
///    and broadcasts WS `demo_reset` BEFORE fan-out to Nodes so `ws.rs` transitions before
///    new-run `DemoSessionReset` events arrive.
/// 5. Fan-outs `/internal/demo/reset` to all registered Nodes in parallel and returns accurate
///    `db_truncated = req.clear_showtime_id.is_none()`.
pub async fn demo_reset(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<DemoResetRequest>,
) -> impl IntoResponse {
    if !state.config.demo_reset_enabled {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "DEMO_RESET_DISABLED" })),
        )
            .into_response();
    }
    if req.new_run_id.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "EMPTY_RUN_ID" })),
        )
            .into_response();
    }

    let _reset_guard = state.demo_reset_lock.lock().await;
    let _in_progress = ResetInProgressGuard::acquire(&state.reset_in_progress);

    let safe_lease = req.lease_ttl_ms.clamp(500, 120_000);
    let safe_hold = req.cs_hold_ms.min(60_000);
    let safe_suspect = req.suspect_timeout_ms.clamp(500, 60_000);
    let mut sanitized_req = req.clone();
    sanitized_req.new_run_id = req.new_run_id.trim().to_string();
    sanitized_req.lease_ttl_ms = safe_lease;
    sanitized_req.cs_hold_ms = safe_hold;
    sanitized_req.suspect_timeout_ms = safe_suspect;

    // Clear sandbox barriers and briefly drain active DB queries before TRUNCATE (#C7).
    state.sandbox_barriers.lock().await.clear();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // 1. Clean PostgreSQL transactional tables FIRST before mutating expected_run_id / fault_mode (#C7).
    let db_ok = match state.pool.begin().await {
        Ok(mut tx) => {
            let res: Result<(), sqlx::Error> = async {
                sqlx::query("SET LOCAL lock_timeout = '3s'")
                    .execute(&mut *tx)
                    .await?;
                if let Some(sid) = sanitized_req.clear_showtime_id {
                    sqlx::query("DELETE FROM bookings WHERE showtime_id = $1")
                        .bind(sid)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query("DELETE FROM resource_fencing WHERE showtime_id = $1")
                        .bind(sid)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query("DELETE FROM sandbox_attempts WHERE showtime_id = $1")
                        .bind(sid)
                        .execute(&mut *tx)
                        .await?;
                } else {
                    sqlx::query("TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;")
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await?;
                Ok(())
            }
            .await;
            if let Err(e) = res {
                error!("demo_reset db cleanup failed: {e}");
                false
            } else {
                true
            }
        }
        Err(e) => {
            error!("demo_reset db begin failed: {e}");
            false
        }
    };

    if !db_ok {
        let current_run_id = state.expected_run_id.read().await.clone();
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "ok": false,
                "error": "DB_RESET_FAILED",
                "run_id": current_run_id,
                "db_truncated": false,
                "all_nodes_ok": false,
                "nodes": {},
            })),
        )
            .into_response();
    }

    // 2. DB cleanup succeeded -> atomically commit new Monitor session state & reset ingest_enabled = true (#C7).
    let prev_ingest = state.ingest_enabled.swap(true, Ordering::SeqCst);
    *state.expected_run_id.write().await = sanitized_req.new_run_id.clone();
    *state.current_fault_mode.write().await = sanitized_req.fault_mode;
    *state.current_cs_mode.write().await = sanitized_req.cs_mode;
    state.current_cs_hold_ms.store(safe_hold, Ordering::Relaxed);
    state
        .current_lease_ttl_ms
        .store(safe_lease, Ordering::Relaxed);
    {
        let mut runs = lock_or_recover(&state.runs);
        runs.insert_fresh(sanitized_req.new_run_id.clone(), &sanitized_req.new_run_id);
    }
    state.truncate_jsonl(&sanitized_req.new_run_id).await;
    state.peer_last_hb.write().await.clear();
    *state.connectivity_cache.write().await = None;

    // 3. Broadcast WS demo_reset AFTER DB cleanup & BEFORE releasing nodes so ws.rs transitions
    //    `current_run_id` prior to new-run DemoSessionReset events arriving!
    if !prev_ingest {
        state.broadcast_ws(&json!({
            "type": "ingest_toggled",
            "enabled": true,
        }));
    }
    state.broadcast_ws(&json!({
        "type": "demo_reset",
        "run_id": sanitized_req.new_run_id,
        "fault_mode": sanitized_req.fault_mode,
        "cs_mode": sanitized_req.cs_mode,
        "cs_hold_ms": safe_hold,
        "lease_ttl_ms": safe_lease,
    }));

    // 4. Fan-out reset to all registered Nodes in parallel
    let peers_snapshot = state.peers.read().await.clone();
    let mut handles = Vec::new();
    for (&nid, url) in &peers_snapshot {
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/demo/reset");
        let payload = sanitized_req.clone();
        handles.push(tokio::spawn(async move {
            let ok = http
                .post(&endpoint)
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&payload)
                .timeout(Duration::from_secs(3))
                .send()
                .await
                .map(|r| r.status().is_success())
                .unwrap_or(false);
            (nid, ok)
        }));
    }

    let mut node_results = serde_json::Map::new();
    let mut all_nodes_ok = true;
    for h in handles {
        if let Ok((nid, ok)) = h.await {
            if !ok {
                all_nodes_ok = false;
            }
            node_results.insert(format!("N{nid}"), json!(ok));
        } else {
            all_nodes_ok = false;
        }
    }

    let status = if all_nodes_ok {
        StatusCode::OK
    } else {
        StatusCode::BAD_GATEWAY
    };

    (
        status,
        Json(json!({
            "ok": all_nodes_ok,
            "run_id": sanitized_req.new_run_id,
            "db_truncated": sanitized_req.clear_showtime_id.is_none(),
            "all_nodes_ok": all_nodes_ok,
            "nodes": node_results,
        })),
    )
        .into_response()
}

/// Live-updates CS configuration (`AUTO` 0ms..60s, `MANUAL_HOLD`, `lease_ttl_ms`, or `release_held`)
/// across all 4 Nodes or a single target node without resetting the session (#50)!
pub async fn demo_cs_config(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<CsConfigRequest>,
) -> impl IntoResponse {
    if !state.config.demo_reset_enabled && !state.config.test_mode {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": "DEMO_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    if req.lease_ttl_ms < 500 || req.lease_ttl_ms > 120_000 || req.cs_hold_ms > 60_000 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "INVALID_CS_CONFIG_BOUNDS" })),
        )
            .into_response();
    }
    if let Some(target) = req.target_node_id {
        if !is_valid_node_id(target) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "ok": false, "error": "INVALID_TARGET_NODE_ID" })),
            )
                .into_response();
        }
    }

    if req.target_node_id.is_none() {
        *state.current_cs_mode.write().await = req.cs_mode;
        state
            .current_cs_hold_ms
            .store(req.cs_hold_ms, Ordering::Relaxed);
        state
            .current_lease_ttl_ms
            .store(req.lease_ttl_ms, Ordering::Relaxed);
    }

    let peers_snapshot = state.peers.read().await.clone();
    let mut handles = Vec::new();
    for (&nid, url) in &peers_snapshot {
        if let Some(target) = req.target_node_id {
            if target != nid {
                continue;
            }
        }
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/demo/cs-config");
        let payload = req.clone();
        handles.push(tokio::spawn(async move {
            let ok = http
                .post(&endpoint)
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&payload)
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .map(|r| r.status().is_success())
                .unwrap_or(false);
            (nid, ok)
        }));
    }

    if req.target_node_id.is_some() && handles.is_empty() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "ok": false, "error": "TARGET_NODE_NOT_REGISTERED", "nodes": {} })),
        )
            .into_response();
    }

    let mut results = serde_json::Map::new();
    let mut all_ok = true;
    for h in handles {
        if let Ok((nid, ok)) = h.await {
            if !ok {
                all_ok = false;
            }
            results.insert(format!("N{nid}"), json!(ok));
        } else {
            all_ok = false;
        }
    }

    state.broadcast_ws(&json!({
        "type": "cs_config_updated",
        "target_node_id": req.target_node_id,
        "cs_mode": req.cs_mode,
        "cs_hold_ms": req.cs_hold_ms,
        "lease_ttl_ms": req.lease_ttl_ms,
        "release_held": req.release_held,
    }));

    let status = if all_ok {
        StatusCode::OK
    } else {
        StatusCode::BAD_GATEWAY
    };
    (status, Json(json!({ "ok": all_ok, "nodes": results }))).into_response()
}

#[derive(Deserialize)]
pub struct SandboxTriggerRequest {
    pub mode: String, // strictly "RA_ON" | "RA_OFF"
    pub showtime_id: Option<i64>,
    pub seat_id: Option<i64>,
}

/// Triggers parallel sandbox booking attempts across connected Laptops 1..4 to prove TC17 vs TC18 live!
/// Hardened for #C7, #50 & #70: serialized via `sandbox_run_lock`, validates strict mode and DB room,
/// parses `NodeHealthDto` to exclude `FaultKind::Dead` or mismatched `run_id` nodes.
pub async fn demo_sandbox_run(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<SandboxTriggerRequest>,
) -> impl IntoResponse {
    if !state.config.demo_reset_enabled && !state.config.test_mode {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "SANDBOX_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    if state.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }
    if req.mode != "RA_ON" && req.mode != "RA_OFF" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_SANDBOX_MODE" })),
        )
            .into_response();
    }
    let (Some(showtime_id), Some(seat_id)) = (req.showtime_id, req.seat_id) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "MISSING_SHOWTIME_OR_SEAT_ID" })),
        )
            .into_response();
    };
    if showtime_id <= 0 || seat_id <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_SHOWTIME_OR_SEAT_ID" })),
        )
            .into_response();
    }

    let seat_ok = sqlx::query_scalar::<_, i64>(
        "SELECT 1::bigint FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = $2",
    )
    .bind(showtime_id)
    .bind(seat_id)
    .fetch_optional(&state.pool)
    .await;
    match seat_ok {
        Ok(Some(_)) => {}
        Ok(None) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "SEAT_NOT_IN_SHOWTIME_ROOM" })),
            )
                .into_response();
        }
        Err(e) => {
            error!("demo_sandbox_run db check failed: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response();
        }
    }

    // #C7: Serialize concurrent sandbox clicks so they never wipe each other's barriers!
    let _sandbox_guard = state.sandbox_run_lock.lock().await;
    if state.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }

    let mode = req.mode.as_str();
    let use_read_barrier = mode == "RA_OFF";
    let run_id = state.expected_run_id.read().await.clone();

    state
        .sandbox_barriers
        .lock()
        .await
        .remove(&(run_id.clone(), showtime_id, seat_id));

    let peers_snapshot = state.peers.read().await.clone();
    if peers_snapshot.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "NO_NODES_REGISTERED" })),
        )
            .into_response();
    }

    // #C7: Parse NodeHealthDto from each peer's /health and exclude FaultKind::Dead or stale run_id!
    let mut online_peers = Vec::new();
    let mut offline_ids = Vec::new();
    let mut probe_handles = Vec::new();
    for (nid, url) in peers_snapshot {
        let http = state.http.clone();
        let expected_run = run_id.clone();
        probe_handles.push(tokio::spawn(async move {
            let ok = match http
                .get(format!("{url}/health"))
                .timeout(Duration::from_millis(600))
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => r
                    .json::<NodeHealthDto>()
                    .await
                    .map(|h| {
                        h.node_id == nid
                            && h.active_fault != FaultKind::Dead
                            && h.run_id == expected_run
                    })
                    .unwrap_or(false),
                _ => false,
            };
            (nid, url, ok)
        }));
    }
    for h in probe_handles {
        if let Ok((nid, url, ok)) = h.await {
            if ok {
                online_peers.push((nid, url));
            } else {
                offline_ids.push(nid);
            }
        }
    }

    let participant_count = online_peers.len();
    let mut handles = Vec::new();
    for (nid, url) in online_peers {
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/test/sandbox-book");
        let payload = TestSandboxRequest {
            run_id: Some(run_id.clone()),
            attempt_id: None,
            mode: mode.into(),
            showtime_id,
            seat_id,
            read_delay_ms: 120,
            use_read_barrier: use_read_barrier && participant_count >= 2,
            expected_participants: Some(participant_count),
        };
        handles.push(tokio::spawn(async move {
            let res = http
                .post(&endpoint)
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&payload)
                .timeout(Duration::from_secs(16))
                .send()
                .await;
            let outcome = match res {
                Ok(r) => {
                    let status = r.status();
                    let body = r.json::<serde_json::Value>().await.ok();
                    if status.is_success() {
                        body.as_ref()
                            .and_then(|v| {
                                v.get("outcome").and_then(|o| o.as_str()).map(String::from)
                            })
                            .unwrap_or_else(|| "ERROR_DECODE".into())
                    } else {
                        body.as_ref()
                            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(String::from))
                            .unwrap_or_else(|| format!("HTTP_{}", status.as_u16()))
                    }
                }
                Err(_) => "UNREACHABLE".into(),
            };
            (nid, outcome)
        }));
    }

    let mut outcomes = serde_json::Map::new();
    for nid in offline_ids {
        outcomes.insert(format!("N{nid}"), json!("OFFLINE"));
    }
    let mut success_count = 0usize;
    for h in handles {
        if let Ok((nid, outcome)) = h.await {
            if outcome == "SUCCESS" {
                success_count += 1;
            }
            outcomes.insert(format!("N{nid}"), json!(outcome));
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "mode": mode,
            "showtime_id": showtime_id,
            "seat_id": seat_id,
            "participants": participant_count,
            "success_count": success_count,
            "outcomes": outcomes,
        })),
    )
        .into_response()
}

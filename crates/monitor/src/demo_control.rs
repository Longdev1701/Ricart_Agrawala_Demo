use crate::projection::RunProjection;
use crate::state::MonitorState;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{CsConfigRequest, DemoResetRequest, TestSandboxRequest, INTERNAL_TOKEN_HEADER};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

/// Fan-outs `POST /internal/demo/reset` to all 4 Booking Nodes and runs fast `< 50ms` TRUNCATE
/// on local PostgreSQL transactional tables (`bookings`, `resource_fencing`, `sandbox_attempts`).
/// Preserves catalog tables (`movies`, `rooms`, `seats`, `showtimes`) and stable IDs!
pub async fn demo_reset(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<DemoResetRequest>,
) -> impl IntoResponse {
    // 1. Switch expected_run_id & initialize clean projection FIRST so that
    //    DEMO_SESSION_RESET telemetry events from the 4 Nodes are never wiped out!
    *state.expected_run_id.write().await = req.new_run_id.clone();
    *state.current_fault_mode.write().await = req.fault_mode;
    *state.current_cs_mode.write().await = req.cs_mode;
    state
        .current_cs_hold_ms
        .store(req.cs_hold_ms, Ordering::Relaxed);
    state
        .current_lease_ttl_ms
        .store(req.lease_ttl_ms, Ordering::Relaxed);
    {
        let mut runs = state.runs.lock().expect("runs lock");
        runs.insert(
            req.new_run_id.clone(),
            RunProjection::new(req.new_run_id.clone()),
        );
    }
    state.sandbox_barriers.lock().await.clear();

    // Notify connected dashboards first so they clear old run buffers before new events stream in
    state.broadcast_ws(&json!({
        "type": "demo_reset",
        "run_id": req.new_run_id,
        "fault_mode": req.fault_mode,
        "cs_mode": req.cs_mode,
        "cs_hold_ms": req.cs_hold_ms,
        "lease_ttl_ms": req.lease_ttl_ms,
    }));

    // 2. Fast TRUNCATE transactional tables (< 50ms) on internal PG 127.0.0.1
    let db_ok = sqlx::query("TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;")
        .execute(&state.pool)
        .await
        .is_ok();

    // 3. Fan-out reset to all registered Nodes in parallel (each Node will emit DEMO_SESSION_RESET into the fresh run)
    let peers_snapshot = state.peers.read().await.clone();
    let mut handles = Vec::new();
    for (&nid, url) in &peers_snapshot {
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/demo/reset");
        let payload = req.clone();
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
    for h in handles {
        if let Ok((nid, ok)) = h.await {
            node_results.insert(format!("N{nid}"), json!(ok));
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "ok": db_ok,
            "run_id": req.new_run_id,
            "db_truncated": db_ok,
            "nodes": node_results,
        })),
    )
}

/// Live-updates CS configuration (`AUTO` 0ms..60s, `MANUAL_HOLD`, `lease_ttl_ms`, or `release_held`)
/// across all 4 Nodes or a single target node without resetting the session!
pub async fn demo_cs_config(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<CsConfigRequest>,
) -> impl IntoResponse {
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

    let mut results = serde_json::Map::new();
    for h in handles {
        if let Ok((nid, ok)) = h.await {
            results.insert(format!("N{nid}"), json!(ok));
        }
    }

    state.broadcast_ws(&json!({
        "type": "cs_config_updated",
        "cs_mode": req.cs_mode,
        "cs_hold_ms": req.cs_hold_ms,
        "lease_ttl_ms": req.lease_ttl_ms,
        "release_held": req.release_held,
    }));

    Json(json!({ "ok": true, "nodes": results }))
}

#[derive(Deserialize)]
pub struct SandboxTriggerRequest {
    pub mode: String, // "RA_ON" | "RA_OFF"
    pub showtime_id: Option<i64>,
    pub seat_id: Option<i64>,
}

/// Triggers 4 parallel sandbox booking attempts across Laptops 1..4 to prove TC17 vs TC18 live!
pub async fn demo_sandbox_run(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<SandboxTriggerRequest>,
) -> impl IntoResponse {
    let showtime_id = req.showtime_id.unwrap_or(101);
    let seat_id = req.seat_id.unwrap_or(5);
    let mode = if req.mode == "RA_OFF" {
        "RA_OFF"
    } else {
        "RA_ON"
    };
    let use_read_barrier = mode == "RA_OFF";

    state.sandbox_barriers.lock().await.clear();

    let peers_snapshot = state.peers.read().await.clone();
    let mut handles = Vec::new();
    for (&nid, url) in &peers_snapshot {
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/test/sandbox-book");
        let payload = TestSandboxRequest {
            mode: mode.into(),
            showtime_id,
            seat_id,
            read_delay_ms: 120,
            use_read_barrier,
            expected_participants: Some(peers_snapshot.len()),
        };
        handles.push(tokio::spawn(async move {
            let res = http
                .post(&endpoint)
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&payload)
                .timeout(Duration::from_secs(10))
                .send()
                .await;
            let outcome = match res {
                Ok(r) => r
                    .json::<serde_json::Value>()
                    .await
                    .ok()
                    .and_then(|v| v.get("outcome").and_then(|o| o.as_str()).map(String::from))
                    .unwrap_or_else(|| "ERROR".into()),
                Err(_) => "UNREACHABLE".into(),
            };
            (nid, outcome)
        }));
    }

    let mut outcomes = serde_json::Map::new();
    let mut success_count = 0usize;
    for h in handles {
        if let Ok((nid, outcome)) = h.await {
            if outcome == "SUCCESS" {
                success_count += 1;
            }
            outcomes.insert(format!("N{nid}"), json!(outcome));
        }
    }

    Json(json!({
        "mode": mode,
        "showtime_id": showtime_id,
        "seat_id": seat_id,
        "success_count": success_count,
        "outcomes": outcomes,
    }))
}

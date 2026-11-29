use crate::metrics::{compute_metrics, format_csv};
use crate::projection::RunProjection;
use crate::state::{lock_or_recover, MonitorState};
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    EventIngestPayload, EventKind, IngestToggleRequest, TelemetryEvent, INTERNAL_TOKEN_HEADER,
};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tracing::warn;

fn check_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if !expected.trim().is_empty()
        && headers
            .get(INTERNAL_TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            == Some(expected)
    {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
}

/// Returns HTTP 503 when PostgreSQL is unavailable so Nodes & LAN scripts detect DB outages (#45).
pub async fn health(State(state): State<Arc<MonitorState>>) -> impl IntoResponse {
    let db_ready = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pool)
        .await
        .is_ok();
    let run_id = state.expected_run_id.read().await.clone();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let status = if db_ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "status": if db_ready { "ok" } else { "degraded" },
            "run_id": run_id,
            "db_ready": db_ready,
            "ingest_enabled": ingest_enabled,
        })),
    )
}

pub async fn ingest_events(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(payload): Json<EventIngestPayload>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }

    let expected_run = state.expected_run_id.read().await.clone();

    // TC11: Allows toggling telemetry collector independently while Storage Gateway stays online!
    // Bug #35: Mark ingest_gap_seen on active run so turning ingest back ON cannot yield a false PASS!
    if !state.ingest_enabled.load(Ordering::Relaxed) {
        if let Some(proj) = lock_or_recover(&state.runs).get_mut(&expected_run) {
            proj.mark_ingest_gap();
        }
        return (
            StatusCode::ACCEPTED,
            Json(json!({ "ingested": 0, "ingest_enabled": false })),
        )
            .into_response();
    }

    let events: Vec<TelemetryEvent> = match payload {
        EventIngestPayload::Single(e) => vec![e],
        EventIngestPayload::Batch(v) => v,
    };

    let mut ingested_count = 0usize;
    let mut broadcast_batch = Vec::new();
    let mut jsonl_lines: HashMap<String, Vec<String>> = HashMap::new();
    let mut hb_nodes: Vec<shared::NodeId> = Vec::new();

    {
        let mut runs = lock_or_recover(&state.runs);
        for ev in events {
            if ev.run_id.trim().is_empty() {
                continue;
            }
            if ev.kind == EventKind::Heartbeat && (1..=4).contains(&ev.node_id) {
                hb_nodes.push(ev.node_id);
            }
            let run_id = ev.run_id.clone();
            let proj = runs.get_or_insert(&run_id);
            if let Some(ie) = proj.ingest(ev) {
                ingested_count += 1;
                if let Ok(line) = serde_json::to_string(&ie) {
                    jsonl_lines.entry(run_id.clone()).or_default().push(line);
                }
                // Bug #51: Only broadcast events belonging to the active expected_run_id!
                if run_id == expected_run {
                    broadcast_batch.push(ie);
                }
            }
        }
    }

    // Bug #71: Track real last Heartbeat arrival timestamp per Node!
    if !hb_nodes.is_empty() {
        let now = Instant::now();
        let mut hb_map = state.peer_last_hb.write().await;
        for nid in hb_nodes {
            hb_map.insert(nid, now);
        }
    }

    // Bug #46: Non-blocking bounded channel write to dedicated `spawn_blocking` JSONL writer!
    for (run_id, lines) in jsonl_lines {
        if state.jsonl_tx.try_send((run_id, lines)).is_err() {
            warn!("jsonl_writer_channel_full: dropped telemetry lines from disk buffer");
        }
    }

    for ie in broadcast_batch {
        state.broadcast_ws(&json!({
            "type": "event",
            "ingest_seq": ie.ingest_seq,
            "event": ie.event,
        }));
    }

    (
        StatusCode::ACCEPTED,
        Json(json!({ "ingested": ingested_count })),
    )
        .into_response()
}

/// Internal endpoint (`POST /internal/monitor/ingest-toggle`): requires `x-internal-token` (#53).
pub async fn toggle_ingest(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<IngestToggleRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    apply_ingest_toggle(&state, req.enabled).await
}

/// Public Dashboard endpoint (`POST /api/demo/ingest-toggle`): gated by demo_reset_enabled || test_mode (#53).
pub async fn demo_toggle_ingest(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<IngestToggleRequest>,
) -> impl IntoResponse {
    if !state.config.demo_reset_enabled && !state.config.test_mode {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "DEMO_CONTROLS_DISABLED" })),
        )
            .into_response();
    }
    apply_ingest_toggle(&state, req.enabled).await
}

async fn apply_ingest_toggle(state: &MonitorState, enabled: bool) -> axum::response::Response {
    state.ingest_enabled.store(enabled, Ordering::Relaxed);
    if !enabled {
        let expected_run = state.expected_run_id.read().await.clone();
        if let Some(proj) = lock_or_recover(&state.runs).get_mut(&expected_run) {
            proj.mark_ingest_gap();
        }
    }
    state.broadcast_ws(&json!({
        "type": "ingest_toggled",
        "enabled": enabled,
    }));
    (StatusCode::OK, Json(json!({ "ingest_enabled": enabled }))).into_response()
}

#[derive(Deserialize)]
pub struct RunQuery {
    pub run_id: Option<String>,
    pub after: Option<u64>,
    pub test_case: Option<String>,
}

/// Read-only `.get()` on `state.runs` so unauthenticated GET queries cannot exhaust RAM (#47).
pub async fn get_snapshot(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let snap = {
        let mut runs = lock_or_recover(&state.runs);
        if let Some(proj) = runs.get_mut(&run_id) {
            let _ = proj.verify_causal_mutex_cached();
            proj.snapshot(ingest_enabled)
        } else {
            RunProjection::new(run_id).snapshot(ingest_enabled)
        }
    };
    Json(snap)
}

pub async fn get_events(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let after = q.after.unwrap_or(0);
    let items = {
        let runs = lock_or_recover(&state.runs);
        runs.get(&run_id)
            .map(|p| {
                p.events
                    .iter()
                    .filter(|e| e.ingest_seq > after)
                    .take(200)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    Json(json!({ "run_id": run_id, "after": after, "events": items }))
}

pub async fn get_metrics(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let m = {
        let runs = lock_or_recover(&state.runs);
        if let Some(proj) = runs.get(&run_id) {
            compute_metrics(proj, ingest_enabled)
        } else {
            let empty = RunProjection::new(run_id);
            compute_metrics(&empty, ingest_enabled)
        }
    };
    Json(m)
}

pub async fn export_csv(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let tc = q.test_case.unwrap_or_else(|| "DEMO".into());
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let csv = {
        let runs = lock_or_recover(&state.runs);
        if let Some(proj) = runs.get(&run_id) {
            let m = compute_metrics(proj, ingest_enabled);
            format_csv(&m, &tc)
        } else {
            let empty = RunProjection::new(run_id);
            let m = compute_metrics(&empty, ingest_enabled);
            format_csv(&m, &tc)
        }
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/csv; charset=utf-8")],
        csv,
    )
}

pub async fn export_jsonl(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let body = {
        let runs = lock_or_recover(&state.runs);
        runs.get(&run_id)
            .map(|p| {
                p.events
                    .iter()
                    .filter_map(|e| serde_json::to_string(e).ok())
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default()
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        body,
    )
}

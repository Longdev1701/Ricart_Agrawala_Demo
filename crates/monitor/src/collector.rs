use crate::metrics::{compute_metrics, format_csv};
use crate::projection::RunProjection;
use crate::state::MonitorState;
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{EventIngestPayload, IngestToggleRequest, TelemetryEvent, INTERNAL_TOKEN_HEADER};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub async fn health(State(state): State<Arc<MonitorState>>) -> impl IntoResponse {
    let db_ready = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pool)
        .await
        .is_ok();
    let run_id = state.expected_run_id.read().await.clone();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    Json(json!({
        "status": if db_ready { "ok" } else { "degraded" },
        "run_id": run_id,
        "db_ready": db_ready,
        "ingest_enabled": ingest_enabled,
    }))
}

pub async fn ingest_events(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(payload): Json<EventIngestPayload>,
) -> impl IntoResponse {
    if headers
        .get(INTERNAL_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        != Some(state.config.internal_token.as_str())
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        )
            .into_response();
    }

    // TC11: Allows toggling telemetry collector independently while Storage Gateway stays online!
    if !state.ingest_enabled.load(Ordering::Relaxed) {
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
    let mut jsonl_lines: HashMap<String, Vec<String>> = std::collections::HashMap::new();

    {
        let mut runs = state.runs.lock().expect("runs lock");
        for ev in events {
            let run_id = ev.run_id.clone();
            let proj = runs
                .entry(run_id.clone())
                .or_insert_with(|| RunProjection::new(run_id.clone()));
            if let Some(ie) = proj.ingest(ev) {
                ingested_count += 1;
                if let Ok(line) = serde_json::to_string(&ie) {
                    jsonl_lines.entry(run_id).or_default().push(line);
                }
                broadcast_batch.push(ie);
            }
        }
    }

    // Persist JSONL atomically under log_file_lock (prevents interleaved lines from concurrent nodes)
    if !jsonl_lines.is_empty() {
        let _file_guard = state.log_file_lock.lock().expect("log_file_lock");
        let dir = PathBuf::from(&state.config.telemetry_dir);
        let _ = std::fs::create_dir_all(&dir);
        for (run_id, lines) in jsonl_lines {
            let safe_name: String = run_id
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let path = dir.join(format!("{safe_name}.jsonl"));
            if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
                for line in lines {
                    let _ = writeln!(file, "{line}");
                }
            }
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

pub async fn toggle_ingest(
    State(state): State<Arc<MonitorState>>,
    Json(req): Json<IngestToggleRequest>,
) -> impl IntoResponse {
    state.ingest_enabled.store(req.enabled, Ordering::Relaxed);
    state.broadcast_ws(&json!({
        "type": "ingest_toggled",
        "enabled": req.enabled,
    }));
    Json(json!({ "ingest_enabled": req.enabled }))
}

#[derive(Deserialize)]
pub struct RunQuery {
    pub run_id: Option<String>,
    pub after: Option<u64>,
    pub test_case: Option<String>,
}

pub async fn get_snapshot(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let snap = {
        let mut runs = state.runs.lock().expect("runs lock");
        let proj = runs
            .entry(run_id.clone())
            .or_insert_with(|| RunProjection::new(run_id));
        proj.snapshot(ingest_enabled)
    };
    Json(snap)
}

pub async fn get_events(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let after = q.after.unwrap_or(0);
    let items = {
        let runs = state.runs.lock().expect("runs lock");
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
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let m = {
        let mut runs = state.runs.lock().expect("runs lock");
        let proj = runs
            .entry(run_id.clone())
            .or_insert_with(|| RunProjection::new(run_id));
        compute_metrics(proj, ingest_enabled)
    };
    Json(m)
}

pub async fn export_csv(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let tc = q.test_case.unwrap_or_else(|| "DEMO".into());
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let csv = {
        let mut runs = state.runs.lock().expect("runs lock");
        let proj = runs
            .entry(run_id.clone())
            .or_insert_with(|| RunProjection::new(run_id));
        let m = compute_metrics(proj, ingest_enabled);
        format_csv(&m, &tc)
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
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    let body = {
        let runs = state.runs.lock().expect("runs lock");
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

use std::collections::HashMap;

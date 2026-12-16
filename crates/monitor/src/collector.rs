use crate::metrics::{compute_metrics, format_csv};
use crate::projection::RunProjection;
use crate::state::{
    check_internal_token, jsonl_path_for_run, lock_or_recover, JsonlCommand, MonitorState,
};
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    is_valid_node_id, EventIngestPayload, EventKind, IngestToggleRequest, TelemetryEvent,
};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tracing::warn;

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
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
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
    let mut invalid_count = 0usize;
    let mut broadcast_batch = Vec::new();
    let mut jsonl_lines: HashMap<String, Vec<String>> = HashMap::new();
    let mut hb_nodes: Vec<shared::NodeId> = Vec::new();

    {
        let mut runs = lock_or_recover(&state.runs);
        for ev in events {
            // #C7: Validate run_id, node_id (1..=4), and node_seq (>= 1) so malformed events
            // never corrupt per-node sequence trackers or DAG state!
            if ev.run_id.trim().is_empty() || !is_valid_node_id(ev.node_id) || ev.node_seq == 0 {
                invalid_count += 1;
                continue;
            }
            let run_id = ev.run_id.clone();
            let is_hb = ev.kind == EventKind::Heartbeat;
            let ev_node_id = ev.node_id;
            let proj = runs.get_or_insert(&run_id, &expected_run);
            if let Some(ie) = proj.ingest(ev) {
                ingested_count += 1;
                // #C7: Only update peer_last_hb for non-duplicate Heartbeats belonging to expected_run!
                if is_hb && run_id == expected_run {
                    hb_nodes.push(ev_node_id);
                }
                if let Ok(line) = serde_json::to_string(&ie) {
                    jsonl_lines.entry(run_id.clone()).or_default().push(line);
                }
                if run_id == expected_run {
                    broadcast_batch.push(ie);
                }
            }
        }
    }

    if invalid_count > 0 {
        warn!(
            "ingest_events skipped {} invalid event(s) (empty run_id, invalid node_id, or node_seq=0)",
            invalid_count
        );
    }

    if !hb_nodes.is_empty() {
        let now = Instant::now();
        let mut hb_map = state.peer_last_hb.write().await;
        for nid in hb_nodes {
            hb_map.insert(nid, now);
        }
    }

    // Non-blocking bounded channel write; if channel is full, mark ingest gap so DAG never falsely reports PASS (#C7).
    let mut dropped_runs: Vec<String> = Vec::new();
    for (run_id, lines) in jsonl_lines {
        let rid_ref = run_id.clone();
        if state
            .jsonl_tx
            .try_send(JsonlCommand::Append { run_id, lines })
            .is_err()
        {
            warn!(
                "jsonl_writer_channel_full: dropped telemetry lines for run_id={}",
                rid_ref
            );
            dropped_runs.push(rid_ref);
        }
    }
    if !dropped_runs.is_empty() {
        let mut runs = lock_or_recover(&state.runs);
        for rid in dropped_runs {
            if let Some(proj) = runs.get_mut(&rid) {
                proj.mark_ingest_gap();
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
        Json(json!({ "ingested": ingested_count, "rejected": invalid_count })),
    )
        .into_response()
}

/// Internal endpoint (`POST /internal/monitor/ingest-toggle`): requires `x-internal-token` (#53).
pub async fn toggle_ingest(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<IngestToggleRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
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

/// Read-only `.get_mut()` on `state.runs` so unauthenticated GET queries cannot exhaust RAM (#47).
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
        let mut runs = lock_or_recover(&state.runs);
        if let Some(proj) = runs.get_mut(&run_id) {
            compute_metrics(proj, ingest_enabled)
        } else {
            let mut empty = RunProjection::new(run_id);
            compute_metrics(&mut empty, ingest_enabled)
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
        let mut runs = lock_or_recover(&state.runs);
        if let Some(proj) = runs.get_mut(&run_id) {
            let m = compute_metrics(proj, ingest_enabled);
            format_csv(&m, &tc)
        } else {
            let mut empty = RunProjection::new(run_id);
            let m = compute_metrics(&mut empty, ingest_enabled);
            format_csv(&m, &tc)
        }
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/csv; charset=utf-8")],
        csv,
    )
}

/// Exports complete JSONL history for `run_id`: flushes buffered writes and reads the full
/// on-disk `{run_id}.jsonl` file when present (never truncated at 20,000 events), falling back
/// to RAM `p.events` if no disk file exists (#C7).
pub async fn export_jsonl(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<RunQuery>,
) -> impl IntoResponse {
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };
    state.flush_jsonl().await;

    let disk_body = match jsonl_path_for_run(&state.config.telemetry_dir, &run_id) {
        Some(path) if path.exists() => tokio::fs::read_to_string(&path).await.ok(),
        _ => None,
    };

    let body = match disk_body {
        Some(content) => content,
        None => {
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
        }
    };
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        body,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::MAX_RUNS_IN_RAM;
    use axum::http::HeaderValue;
    use chrono::Utc;
    use shared::{MonitorConfig, ResourceId, INTERNAL_TOKEN_HEADER};
    use sqlx::postgres::PgPoolOptions;
    use std::collections::BTreeMap;
    use uuid::Uuid;

    fn test_monitor_state(run_id: &str, telemetry_dir: String) -> Arc<MonitorState> {
        let cfg = MonitorConfig {
            bind_addr: "127.0.0.1:0".into(),
            run_id: run_id.into(),
            peers: BTreeMap::new(),
            internal_token: "test-secret".into(),
            database_url: "postgres://cinema_app:cinema@127.0.0.1:5432/cinema".into(),
            db_max_connections: 2,
            demo_reset_enabled: true,
            test_mode: true,
            static_dir: None,
            telemetry_dir,
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy(&cfg.database_url)
            .expect("lazy pool");
        MonitorState::new(cfg, pool)
    }

    fn mk_event(run_id: &str, node_id: u32, node_seq: u64, kind: EventKind) -> TelemetryEvent {
        TelemetryEvent {
            event_id: Uuid::new_v4(),
            run_id: run_id.into(),
            node_id,
            node_seq,
            epoch: 1,
            clock: node_seq,
            mono_ms: node_seq * 10,
            kind,
            peer_id: None,
            request_id: Some(Uuid::new_v4()),
            message_id: None,
            resource: Some(ResourceId::new(101, 5)),
            local_time: Utc::now(),
            data: json!({}),
        }
    }

    #[tokio::test]
    async fn collector_rejects_invalid_node_id_and_never_evicts_expected_run() {
        let tmp_dir = std::env::temp_dir().join(format!("monitor-test-{}", Uuid::new_v4()));
        let state = test_monitor_state("active-run", tmp_dir.to_string_lossy().to_string());
        let mut headers = HeaderMap::new();
        headers.insert(
            INTERNAL_TOKEN_HEADER,
            HeaderValue::from_static("test-secret"),
        );

        // 1. Ingest a valid event into expected_run + invalid node_id (0, 5) + invalid node_seq (0)
        let batch = vec![
            mk_event("active-run", 1, 1, EventKind::NodeStarted),
            mk_event("active-run", 0, 1, EventKind::Heartbeat),
            mk_event("active-run", 5, 1, EventKind::EnterCs),
            mk_event("active-run", 2, 0, EventKind::EnterCs),
            mk_event("   ", 2, 1, EventKind::EnterCs),
        ];
        let resp = ingest_events(
            State(Arc::clone(&state)),
            headers.clone(),
            Json(EventIngestPayload::Batch(batch)),
        )
        .await
        .into_response();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        {
            let runs = lock_or_recover(&state.runs);
            let active = runs.get("active-run").expect("active run present");
            assert_eq!(
                active.next_ingest_seq, 1,
                "only the 1 valid event should ingest"
            );
            assert!(active.nodes.contains_key(&1));
            assert!(!active.nodes.contains_key(&0));
            assert!(!active.nodes.contains_key(&5));
            assert!(!active.nodes.contains_key(&2));
        }
        // Invalid node 0 Heartbeat must NOT pollute peer_last_hb
        assert!(state.peer_last_hb.read().await.is_empty());

        // 2. Flood collector with > MAX_RUNS_IN_RAM stray old run_ids (and stale Heartbeats)
        let mut stray_batch = Vec::new();
        for i in 0..(MAX_RUNS_IN_RAM + 6) {
            stray_batch.push(mk_event(
                &format!("stray-old-{i}"),
                2,
                1,
                EventKind::Heartbeat,
            ));
        }
        let resp2 = ingest_events(
            State(Arc::clone(&state)),
            headers,
            Json(EventIngestPayload::Batch(stray_batch)),
        )
        .await
        .into_response();
        assert_eq!(resp2.status(), StatusCode::ACCEPTED);

        // Expected run MUST NEVER be evicted from RAM, and stray-run Heartbeats MUST NOT update peer_last_hb!
        {
            let runs = lock_or_recover(&state.runs);
            assert!(
                runs.map.len() <= MAX_RUNS_IN_RAM,
                "RAM run count must remain bounded"
            );
            let active = runs
                .get("active-run")
                .expect("expected_run_id MUST NEVER be evicted by stray old runs");
            assert_eq!(active.next_ingest_seq, 1);
        }
        assert!(
            state.peer_last_hb.read().await.is_empty(),
            "Heartbeats from stale run_ids must NOT overwrite peer_last_hb"
        );

        state.flush_jsonl().await;
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}

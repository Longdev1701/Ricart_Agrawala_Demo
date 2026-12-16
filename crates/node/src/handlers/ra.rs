use crate::app::{lock_or_recover, AppState};
use crate::handlers::verify_peer_envelope;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use ra_core::{Action, RaError, State as RaState};
use serde_json::json;
use shared::{EventKind, NodeId, RaReply, RaRequest};
use std::sync::Arc;
use std::time::Instant;

// ================= INTERNAL RA HANDLERS (NEVER ACQUIRE local_gate!) =================

pub async fn internal_ra_request(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<RaRequest>,
) -> impl IntoResponse {
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &req.run_id,
        req.sender_id,
        req.receiver_id,
    ) {
        return err.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(req.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    let (result, run_id, clk, local_state_desc, deferred_peers, sender_active) = {
        let mut eng = lock_or_recover(&state.engine);
        let state_desc = match eng.resource(&req.resource) {
            Some(rs) => match rs.current_state() {
                RaState::Held => "HELD (đang trong CS)".to_string(),
                RaState::Wanted => {
                    let own_ts = rs.active.as_ref().map(|a| a.ts).unwrap_or(0);
                    format!("WANTED(ts={own_ts}, N{})", eng.self_id())
                }
                RaState::Released => "RELEASED".to_string(),
            },
            None => "RELEASED".to_string(),
        };
        let res = eng.on_request(&req);
        let mut def: Vec<NodeId> = eng
            .resource(&req.resource)
            .map(|rs| rs.deferred.values().map(|d| d.sender).collect())
            .unwrap_or_default();
        def.sort();
        def.dedup();
        let active = eng.membership().active_members.contains(&req.sender_id);
        (
            res,
            eng.run_id().to_string(),
            eng.clock(),
            state_desc,
            def,
            active,
        )
    };
    match result {
        Ok(actions) => {
            // Only refresh peer liveness AFTER envelope & epoch validation succeeded and sender is active.
            let sent_rejoin = actions
                .iter()
                .any(|a| matches!(a, Action::SendRejoinRequired { .. }));
            if !sent_rejoin && sender_active {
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
                        "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → trạng thái {} → Trì hoãn REPLY [Hàng đợi hoãn: {}]",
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
                    if is_fast_path {
                        "FAST_REPLY"
                    } else {
                        "SEND_REPLY"
                    },
                    if is_fast_path {
                        format!(
                            "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → Không tranh chấp (RELEASED) → Gửi REPLY tức thì (Fast-Path) → N{}",
                            req.request_ts,
                            req.sender_id,
                            req.resource.showtime_id,
                            req.resource.seat_id,
                            req.sender_id
                        )
                    } else {
                        format!(
                            "Nhận REQUEST(ts={}) từ N{} (#{}:{}) → Tranh chấp ({}) với độ ưu tiên thấp hơn N{} → Cấp REPLY → N{}",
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
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "EPOCH_AHEAD_RETRY" })),
        )
            .into_response(),
        Err(RaError::NotSynced) => (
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
    if let Err(err) = verify_peer_envelope(
        &state,
        &headers,
        &reply.run_id,
        reply.sender_id,
        reply.receiver_id,
    ) {
        return err.into_response();
    }
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(reply.sender_id) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "PEER_FAULT_BLOCKED" })),
        )
            .into_response();
    }

    let (result, run_id, clk, should_refresh_liveness) = {
        let mut eng = lock_or_recover(&state.engine);
        let res = eng.on_reply(&reply);
        let m = eng.membership();
        let refresh =
            m.active_members.contains(&reply.sender_id) && reply.epoch == m.epoch && m.is_synced;
        (res, eng.run_id().to_string(), eng.clock(), refresh)
    };
    match result {
        Ok(actions) => {
            if should_refresh_liveness {
                if let Some(p) = state.peers.write().await.get_mut(&reply.sender_id) {
                    p.last_heartbeat_at = Instant::now();
                    p.suspected = false;
                }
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
                                "Tiến độ: {}/{} REPLY (OK:[{}]) → Đủ điều kiện vào CS",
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
                        "N{} → N{} (#{}:{} | ts={} | rep_clk={}) | {}",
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
        Err(RaError::EpochAhead) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "EPOCH_AHEAD_RETRY" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

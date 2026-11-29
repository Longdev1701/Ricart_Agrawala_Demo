use crate::projection::RunProjection;
use crate::state::{lock_or_recover, MonitorState};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::broadcast::error::RecvError;

pub async fn ws_events(
    ws: WebSocketUpgrade,
    State(state): State<Arc<MonitorState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn build_current_snapshot(state: &MonitorState) -> crate::projection::RunSnapshot {
    let run_id = state.expected_run_id.read().await.clone();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let mut runs = lock_or_recover(&state.runs);
    if let Some(proj) = runs.get_mut(&run_id) {
        let _ = proj.verify_causal_mutex_cached();
        proj.snapshot(ingest_enabled)
    } else {
        RunProjection::new(run_id).snapshot(ingest_enabled)
    }
}

async fn handle_socket(socket: WebSocket, state: Arc<MonitorState>) {
    let (mut sender, mut receiver) = socket.split();

    // Bug #41: Subscribe BEFORE taking initial snapshot so ZERO events are lost in the gap!
    let mut rx = state.ws_tx.subscribe();

    let init_snap = build_current_snapshot(&state).await;
    let mut watermark_seq = init_snap.watermark_seq;
    let mut current_run_id = init_snap.run_id.clone();

    if let Ok(init_txt) =
        serde_json::to_string(&json!({ "type": "snapshot", "snapshot": init_snap }))
    {
        if sender.send(Message::Text(init_txt)).await.is_err() {
            return;
        }
    }

    // Bug #51: Single `tokio::select!` loop handles both outbound broadcast & inbound close frames,
    // filters duplicates <= watermark_seq, and resends a fresh snapshot on `RecvError::Lagged`!
    loop {
        tokio::select! {
            recv_res = rx.recv() => {
                match recv_res {
                    Ok(msg) => {
                        if let Ok(val) = serde_json::from_str::<Value>(&msg) {
                            let msg_type = val.get("type").and_then(|t| t.as_str()).unwrap_or("");
                            if msg_type == "demo_reset" {
                                if let Some(new_rid) = val.get("run_id").and_then(|r| r.as_str()) {
                                    current_run_id = new_rid.to_string();
                                    watermark_seq = 0;
                                }
                            } else if msg_type == "event" {
                                let ev_run = val
                                    .get("event")
                                    .and_then(|e| e.get("run_id"))
                                    .and_then(|r| r.as_str());
                                let ev_seq = val
                                    .get("ingest_seq")
                                    .and_then(|s| s.as_u64())
                                    .unwrap_or(0);
                                if ev_run == Some(current_run_id.as_str()) {
                                    if ev_seq <= watermark_seq {
                                        continue;
                                    }
                                    watermark_seq = ev_seq;
                                }
                            }
                        }
                        if sender.send(Message::Text(msg)).await.is_err() {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        let snap = build_current_snapshot(&state).await;
                        watermark_seq = snap.watermark_seq;
                        current_run_id = snap.run_id.clone();
                        if let Ok(txt) = serde_json::to_string(&json!({ "type": "snapshot", "snapshot": snap })) {
                            if sender.send(Message::Text(txt)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            ws_in = receiver.next() => {
                match ws_in {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(Message::Ping(p))) => {
                        if sender.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

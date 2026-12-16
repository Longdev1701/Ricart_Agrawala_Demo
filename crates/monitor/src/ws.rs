use crate::projection::RunProjection;
use crate::state::{lock_or_recover, MonitorState};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use futures_util::stream::SplitSink;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;

const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);
const WS_PING_INTERVAL: Duration = Duration::from_secs(30);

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

async fn send_with_timeout(sender: &mut SplitSink<WebSocket, Message>, msg: Message) -> bool {
    matches!(
        tokio::time::timeout(WS_SEND_TIMEOUT, sender.send(msg)).await,
        Ok(Ok(()))
    )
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
        if !send_with_timeout(&mut sender, Message::Text(init_txt)).await {
            return;
        }
    }

    let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;
    let mut awaiting_pong = false;

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                if awaiting_pong {
                    break;
                }
                awaiting_pong = true;
                if !send_with_timeout(&mut sender, Message::Ping(Vec::new())).await {
                    break;
                }
            }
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
                                // #C7: Strictly filter out stale-run events!
                                let ev_run = val
                                    .get("event")
                                    .and_then(|e| e.get("run_id"))
                                    .and_then(|r| r.as_str());
                                if ev_run != Some(current_run_id.as_str()) {
                                    continue;
                                }
                                let ev_seq = val
                                    .get("ingest_seq")
                                    .and_then(|s| s.as_u64())
                                    .unwrap_or(0);
                                if ev_seq <= watermark_seq {
                                    continue;
                                }
                                watermark_seq = ev_seq;
                            } else if msg_type == "seat_updated" {
                                // #C7: Strictly filter out stale-run seat_updated frames!
                                let ev_run = val.get("run_id").and_then(|r| r.as_str());
                                if ev_run != Some(current_run_id.as_str()) {
                                    continue;
                                }
                            }
                        }
                        if !send_with_timeout(&mut sender, Message::Text(msg)).await {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(_)) => {
                        let snap = build_current_snapshot(&state).await;
                        watermark_seq = snap.watermark_seq;
                        current_run_id = snap.run_id.clone();
                        if let Ok(txt) = serde_json::to_string(&json!({ "type": "snapshot", "snapshot": snap })) {
                            if !send_with_timeout(&mut sender, Message::Text(txt)).await {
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
                    Some(Ok(Message::Pong(_))) => {
                        awaiting_pong = false;
                    }
                    Some(Ok(Message::Ping(p))) => {
                        awaiting_pong = false;
                        if !send_with_timeout(&mut sender, Message::Pong(p)).await {
                            break;
                        }
                    }
                    Some(Ok(_)) => {
                        awaiting_pong = false;
                    }
                }
            }
        }
    }
}

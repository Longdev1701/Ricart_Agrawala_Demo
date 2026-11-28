use crate::projection::RunProjection;
use crate::state::MonitorState;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub async fn ws_events(
    ws: WebSocketUpgrade,
    State(state): State<Arc<MonitorState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: Arc<MonitorState>) {
    let (mut sender, mut receiver) = socket.split();

    // Send initial full snapshot + watermark immediately upon connect / reconnect
    let run_id = state.expected_run_id.read().await.clone();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let snap = {
        let mut runs = state.runs.lock().expect("runs lock");
        let proj = runs
            .entry(run_id.clone())
            .or_insert_with(|| RunProjection::new(run_id));
        proj.snapshot(ingest_enabled)
    };
    if let Ok(init_txt) = serde_json::to_string(&json!({ "type": "snapshot", "snapshot": snap })) {
        let _ = sender.send(Message::Text(init_txt)).await;
    }

    let mut rx = state.ws_tx.subscribe();
    let send_task = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    if sender.send(Message::Text(msg)).await.is_err() {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    // Keep reading control frames until client disconnects
    while let Some(Ok(_)) = receiver.next().await {}
    send_task.abort();
}

use crate::state::{lock_or_recover, MonitorState};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::Json;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tracing::info;
use uuid::Uuid;

/// Pure testing utility for browser extensions to synchronize UI clicks across LAN machines.
/// Strictly decoupled from Ricart–Agrawala: never grants CS, never sends RA REPLY, never touches DB.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncPeerInfo {
    pub client_id: String,
    pub role: String,
    pub node_id: Option<u32>,
    pub node_label: String,
    pub page_url: String,
    pub fault_mode: Option<String>,
    pub clock_offset_ms: Option<f64>,
    pub rtt_min_ms: Option<f64>,
    pub jitter_ms: Option<f64>,
    pub clock_res_ms: Option<f64>,
    pub selected_seats: Vec<String>,
    pub ready: bool,
    pub connected_at_ms: u64,
    pub last_seen_ms: u64,
}

pub struct SyncHub {
    started_at: Instant,
    peers: StdMutex<HashMap<String, SyncPeerInfo>>,
    tx: broadcast::Sender<String>,
}

impl Default for SyncHub {
    fn default() -> Self {
        Self::new()
    }
}

impl SyncHub {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(512);
        Self {
            started_at: Instant::now(),
            peers: StdMutex::new(HashMap::new()),
            tx,
        }
    }

    pub fn now_mono_us(&self) -> u64 {
        self.started_at.elapsed().as_micros() as u64
    }

    pub fn upsert_peer(&self, peer: SyncPeerInfo) -> Vec<SyncPeerInfo> {
        let mut map = lock_or_recover(&self.peers);
        map.insert(peer.client_id.clone(), peer);
        sorted_peers_from(&map)
    }

    pub fn remove_peer(&self, client_id: &str) -> Vec<SyncPeerInfo> {
        let mut map = lock_or_recover(&self.peers);
        map.remove(client_id);
        sorted_peers_from(&map)
    }

    pub fn list_peers(&self) -> Vec<SyncPeerInfo> {
        let map = lock_or_recover(&self.peers);
        sorted_peers_from(&map)
    }

    pub fn broadcast(&self, payload: &Value) {
        if let Ok(txt) = serde_json::to_string(payload) {
            let _ = self.tx.send(txt);
        }
    }
}

fn sorted_peers_from(map: &HashMap<String, SyncPeerInfo>) -> Vec<SyncPeerInfo> {
    let mut out: Vec<SyncPeerInfo> = map.values().cloned().collect();
    out.sort_by(|a, b| {
        let a_key = (
            a.node_id.unwrap_or(99),
            a.role.as_str(),
            a.client_id.as_str(),
        );
        let b_key = (
            b.node_id.unwrap_or(99),
            b.role.as_str(),
            b.client_id.as_str(),
        );
        a_key.cmp(&b_key)
    });
    out
}

pub async fn sync_time(State(state): State<Arc<MonitorState>>) -> Json<Value> {
    let mono_us = state.sync_hub.now_mono_us();
    Json(json!({
        "server_mono_us": mono_us,
        "server_mono_ms": mono_us as f64 / 1000.0,
        "server_epoch_ms": Utc::now().timestamp_millis(),
    }))
}

pub async fn ws_sync(
    ws: WebSocketUpgrade,
    State(state): State<Arc<MonitorState>>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_sync_socket(socket, state))
}

async fn handle_sync_socket(socket: WebSocket, state: Arc<MonitorState>) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.sync_hub.tx.subscribe();
    let mut registered_client_id: Option<String> = None;

    let init_us = state.sync_hub.now_mono_us();
    let welcome = json!({
        "type": "welcome",
        "hub": "monitor",
        "server_mono_us": init_us,
        "server_mono_ms": init_us as f64 / 1000.0,
        "server_epoch_ms": Utc::now().timestamp_millis(),
        "peers": state.sync_hub.list_peers(),
    });
    if let Ok(txt) = serde_json::to_string(&welcome) {
        if sender.send(Message::Text(txt)).await.is_err() {
            return;
        }
    }

    loop {
        tokio::select! {
            recv_res = rx.recv() => {
                match recv_res {
                    Ok(msg) => {
                        if sender.send(Message::Text(msg)).await.is_err() {
                            break;
                        }
                    }
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => break,
                }
            }
            ws_in = receiver.next() => {
                match ws_in {
                    Some(Ok(Message::Text(txt))) => {
                        let recv_us = state.sync_hub.now_mono_us();
                        let Ok(val) = serde_json::from_str::<Value>(&txt) else {
                            continue;
                        };
                        let kind = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
                        match kind {
                            "ping" => {
                                // Direct unicast reply with zero broadcast overhead for sub-ms clock sync
                                let pong = json!({
                                    "type": "pong",
                                    "seq": val.get("seq").cloned().unwrap_or(Value::Null),
                                    "t0": val.get("t0").cloned().unwrap_or(Value::Null),
                                    "server_mono_us": recv_us,
                                    "server_mono_ms": recv_us as f64 / 1000.0,
                                });
                                if let Ok(p_txt) = serde_json::to_string(&pong) {
                                    if sender.send(Message::Text(p_txt)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            "hello" => {
                                let cid = val
                                    .get("client_id")
                                    .and_then(|v| v.as_str())
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(|s| s.chars().take(64).collect::<String>())
                                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                                let now_ms = recv_us / 1000;
                                let prev_connected = {
                                    let map = lock_or_recover(&state.sync_hub.peers);
                                    map.get(&cid).map(|p| p.connected_at_ms).unwrap_or(now_ms)
                                };
                                let selected_seats = val
                                    .get("selected_seats")
                                    .and_then(|v| v.as_array())
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|x| x.as_str().map(|s| s.chars().take(16).collect()))
                                            .take(20)
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                let peer = SyncPeerInfo {
                                    client_id: cid.clone(),
                                    role: val
                                        .get("role")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("NODE")
                                        .chars()
                                        .take(16)
                                        .collect(),
                                    node_id: val
                                        .get("node_id")
                                        .and_then(|v| v.as_u64())
                                        .and_then(|n| u32::try_from(n).ok()),
                                    node_label: val
                                        .get("node_label")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .chars()
                                        .take(40)
                                        .collect(),
                                    page_url: val
                                        .get("page_url")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .chars()
                                        .take(160)
                                        .collect(),
                                    fault_mode: val
                                        .get("fault_mode")
                                        .and_then(|v| v.as_str())
                                        .map(|s| s.chars().take(24).collect()),
                                    clock_offset_ms: val
                                        .get("clock_offset_ms")
                                        .and_then(|v| v.as_f64())
                                        .filter(|x| x.is_finite()),
                                    rtt_min_ms: val
                                        .get("rtt_min_ms")
                                        .and_then(|v| v.as_f64())
                                        .filter(|x| x.is_finite()),
                                    jitter_ms: val
                                        .get("jitter_ms")
                                        .and_then(|v| v.as_f64())
                                        .filter(|x| x.is_finite()),
                                    clock_res_ms: val
                                        .get("clock_res_ms")
                                        .and_then(|v| v.as_f64())
                                        .filter(|x| x.is_finite()),
                                    selected_seats,
                                    ready: val.get("ready").and_then(|v| v.as_bool()).unwrap_or(true),
                                    connected_at_ms: prev_connected,
                                    last_seen_ms: now_ms,
                                };
                                let is_new = registered_client_id.is_none();
                                let peer_role = peer.role.clone();
                                let peer_nid = peer.node_id;
                                let peer_lbl = peer.node_label.clone();
                                registered_client_id = Some(cid.clone());
                                let peers = state.sync_hub.upsert_peer(peer);
                                if is_new {
                                    info!(
                                        "[SYNC-HUB] Peer connected: cid={} role={} node={:?} label='{}' (total={})",
                                        cid, peer_role, peer_nid, peer_lbl, peers.len()
                                    );
                                }
                                state.sync_hub.broadcast(&json!({
                                    "type": "peers",
                                    "server_mono_us": recv_us,
                                    "peers": peers,
                                }));
                            }
                            "request_peers" => {
                                let msg = json!({
                                    "type": "peers",
                                    "server_mono_us": recv_us,
                                    "peers": state.sync_hub.list_peers(),
                                });
                                if let Ok(p_txt) = serde_json::to_string(&msg) {
                                    if sender.send(Message::Text(p_txt)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            "select_seat" => {
                                state.sync_hub.broadcast(&json!({
                                    "type": "select_seat",
                                    "server_mono_us": recv_us,
                                    "showtime_id": val.get("showtime_id").cloned().unwrap_or(Value::Null),
                                    "seat_labels": val.get("seat_labels").cloned().unwrap_or_else(|| json!([])),
                                    "target_node_ids": val.get("target_node_ids").cloned().unwrap_or(Value::Null),
                                    "target_client_ids": val.get("target_client_ids").cloned().unwrap_or(Value::Null),
                                }));
                            }
                            "schedule_fire" => {
                                let delay_ms = val
                                    .get("delay_ms")
                                    .and_then(|v| v.as_f64())
                                    .filter(|x| x.is_finite())
                                    .unwrap_or(2500.0)
                                    .clamp(200.0, 3_600_000.0);
                                let delay_us = (delay_ms * 1000.0).round() as u64;
                                let fire_at_us = recv_us.saturating_add(delay_us);
                                let fire_id = val
                                    .get("fire_id")
                                    .and_then(|v| v.as_str())
                                    .filter(|s| !s.trim().is_empty())
                                    .map(|s| s.to_string())
                                    .unwrap_or_else(|| Uuid::new_v4().to_string());

                                info!(
                                    "[SYNC-HUB] schedule_fire id={} delay={}ms method={} seats={} targets={}",
                                    fire_id,
                                    delay_ms.round() as u64,
                                    val.get("trigger_method").and_then(|v| v.as_str()).unwrap_or("DOM_CLICK"),
                                    val.get("seat_labels").cloned().unwrap_or_else(|| json!([])),
                                    val.get("target_node_ids").cloned().unwrap_or(serde_json::Value::Null),
                                );
                                state.sync_hub.broadcast(&json!({
                                    "type": "fire_command",
                                    "fire_id": fire_id,
                                    "issued_at_server_us": recv_us,
                                    "fire_at_server_us": fire_at_us,
                                    "fire_at_server_ms": fire_at_us as f64 / 1000.0,
                                    "delay_ms": delay_ms,
                                    "target_wall_time": val.get("target_wall_time").cloned().unwrap_or(Value::Null),
                                    "seat_labels": val.get("seat_labels").cloned().unwrap_or_else(|| json!([])),
                                    "showtime_id": val.get("showtime_id").cloned().unwrap_or(Value::Null),
                                    "trigger_method": val.get("trigger_method").cloned().unwrap_or_else(|| json!("DOM_CLICK")),
                                    "per_node_offset_ms": val.get("per_node_offset_ms").cloned().unwrap_or_else(|| json!({})),
                                    "target_node_ids": val.get("target_node_ids").cloned().unwrap_or(Value::Null),
                                    "target_client_ids": val.get("target_client_ids").cloned().unwrap_or(Value::Null),
                                    "custom_selector": val.get("custom_selector").cloned().unwrap_or(Value::Null),
                                    "seat_mode": val.get("seat_mode").cloned().unwrap_or_else(|| json!("SPECIFIED")),
                                }));

                                // Send a prepare pulse at T-1500ms so backgrounded tabs pre-select seats reliably
                                if delay_ms > 2000.0 {
                                    let prep_wait_ms = (delay_ms - 1500.0).max(50.0) as u64;
                                    let st_prep = Arc::clone(&state);
                                    let fid_prep = fire_id.clone();
                                    tokio::spawn(async move {
                                        tokio::time::sleep(Duration::from_millis(prep_wait_ms)).await;
                                        let now_u = st_prep.sync_hub.now_mono_us();
                                        st_prep.sync_hub.broadcast(&json!({
                                            "type": "prepare",
                                            "fire_id": fid_prep,
                                            "server_mono_us": now_u,
                                        }));
                                    });
                                }

                                // Send a wake-up pulse ~65ms before T=0 so backgrounded tabs jump straight into spin
                                if delay_ms > 150.0 {
                                    let wake_wait_ms = (delay_ms - 65.0).max(10.0) as u64;
                                    let st = Arc::clone(&state);
                                    let fid = fire_id.clone();
                                    tokio::spawn(async move {
                                        tokio::time::sleep(Duration::from_millis(wake_wait_ms)).await;
                                        let now_u = st.sync_hub.now_mono_us();
                                        st.sync_hub.broadcast(&json!({
                                            "type": "wake",
                                            "fire_id": fid,
                                            "server_mono_us": now_u,
                                            "server_mono_ms": now_u as f64 / 1000.0,
                                        }));
                                    });
                                }
                            }
                            "cancel_fire" => {
                                info!(
                                    "[SYNC-HUB] cancel_fire id={}",
                                    val.get("fire_id").and_then(|v| v.as_str()).unwrap_or("all"),
                                );
                                state.sync_hub.broadcast(&json!({
                                    "type": "cancel_fire",
                                    "fire_id": val.get("fire_id").cloned().unwrap_or(Value::Null),
                                    "server_mono_us": recv_us,
                                }));
                            }
                            "fire_report" => {
                                let mut obj = match val {
                                    Value::Object(m) => m,
                                    _ => continue,
                                };
                                info!(
                                    "[SYNC-HUB] fire_report id={} node={:?} outcome={} ts={:?}",
                                    obj.get("fire_id").and_then(|v| v.as_str()).unwrap_or("-"),
                                    obj.get("node_id").and_then(|v| v.as_u64()),
                                    obj.get("outcome").and_then(|v| v.as_str()).unwrap_or("-"),
                                    obj.get("request_ts").and_then(|v| v.as_u64()),
                                );
                                obj.insert("server_recv_us".into(), json!(recv_us));
                                obj.insert("server_recv_ms".into(), json!(recv_us as f64 / 1000.0));
                                state.sync_hub.broadcast(&Value::Object(obj));
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        if sender.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => {}
                }
            }
        }
    }

    if let Some(cid) = registered_client_id {
        let peers = state.sync_hub.remove_peer(&cid);
        info!(
            "[SYNC-HUB] Peer disconnected: cid={} (remaining={})",
            cid,
            peers.len()
        );
        let now_u = state.sync_hub.now_mono_us();
        state.sync_hub.broadcast(&json!({
            "type": "peers",
            "server_mono_us": now_u,
            "peers": peers,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_hub_monotonic_and_peer_sorting() {
        let hub = SyncHub::new();
        let t1 = hub.now_mono_us();
        std::thread::sleep(Duration::from_millis(2));
        let t2 = hub.now_mono_us();
        assert!(t2 > t1);

        let mk = |cid: &str, nid: Option<u32>| SyncPeerInfo {
            client_id: cid.into(),
            role: "NODE".into(),
            node_id: nid,
            node_label: format!("N{:?}", nid),
            page_url: "http://localhost:8080".into(),
            fault_mode: Some("STRICT_RA".into()),
            clock_offset_ms: Some(1.23),
            rtt_min_ms: Some(0.8),
            jitter_ms: Some(0.05),
            clock_res_ms: Some(0.1),
            selected_seats: vec!["A05".into()],
            ready: true,
            connected_at_ms: 10,
            last_seen_ms: 10,
        };
        hub.upsert_peer(mk("c3", Some(3)));
        hub.upsert_peer(mk("c1", Some(1)));
        let list = hub.upsert_peer(mk("c2", Some(2)));
        let ids: Vec<Option<u32>> = list.iter().map(|p| p.node_id).collect();
        assert_eq!(ids, vec![Some(1), Some(2), Some(3)]);

        let after_rm = hub.remove_peer("c2");
        let ids2: Vec<Option<u32>> = after_rm.iter().map(|p| p.node_id).collect();
        assert_eq!(ids2, vec![Some(1), Some(3)]);
    }
}

use crate::state::{lock_or_recover, MonitorState};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, State};
use axum::response::IntoResponse;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinHandle;
use tracing::info;
use uuid::Uuid;

pub const MAX_SYNC_PEERS: usize = 32;
pub const MAX_SYNC_WS_FRAME_BYTES: usize = 256 * 1024;

/// Pure testing utility for browser extensions to synchronize UI clicks across LAN machines.
/// Strictly decoupled from Ricart-Agrawala: never grants CS, never sends RA REPLY, never touches DB.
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
    /// Maps `client_id -> (owner_conn_id, peer_info)` so closing a stale socket never removes a live reconnected peer (#C7).
    peers: StdMutex<HashMap<String, (Uuid, SyncPeerInfo)>>,
    /// Active scheduled `prepare` / `wake` timer tasks keyed by `fire_id` so `cancel_fire` and replacement `schedule_fire` abort them cleanly (#C7).
    scheduled_tasks: StdMutex<HashMap<String, Vec<JoinHandle<()>>>>,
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
            scheduled_tasks: StdMutex::new(HashMap::new()),
            tx,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<String> {
        self.tx.subscribe()
    }

    pub fn now_mono_us(&self) -> u64 {
        self.started_at.elapsed().as_micros() as u64
    }

    pub fn upsert_peer(
        &self,
        conn_id: Uuid,
        prev_client_id: Option<&str>,
        peer: SyncPeerInfo,
    ) -> Result<Vec<SyncPeerInfo>, &'static str> {
        let mut map = lock_or_recover(&self.peers);
        if let Some(old_cid) = prev_client_id {
            if old_cid != peer.client_id
                && map.get(old_cid).map(|(owner, _)| *owner) == Some(conn_id)
            {
                map.remove(old_cid);
            }
        }
        if !map.contains_key(&peer.client_id) && map.len() >= MAX_SYNC_PEERS {
            return Err("SYNC_HUB_MAX_PEERS_REACHED");
        }
        map.insert(peer.client_id.clone(), (conn_id, peer));
        Ok(sorted_peers_from(&map))
    }

    /// Removes `client_id` ONLY if the closing socket (`conn_id`) is still its active owner (#C7).
    pub fn remove_peer_if_owner(
        &self,
        conn_id: Uuid,
        client_id: &str,
    ) -> Option<Vec<SyncPeerInfo>> {
        let mut map = lock_or_recover(&self.peers);
        if map.get(client_id).map(|(owner, _)| *owner) == Some(conn_id) {
            map.remove(client_id);
            Some(sorted_peers_from(&map))
        } else {
            None
        }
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

    pub fn abort_fire_timers(&self, fire_id: Option<&str>) -> usize {
        let mut map = lock_or_recover(&self.scheduled_tasks);
        let mut aborted = 0usize;
        match fire_id
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "all")
        {
            Some(fid) => {
                if let Some(handles) = map.remove(fid) {
                    for h in handles {
                        h.abort();
                        aborted += 1;
                    }
                }
            }
            None => {
                for (_, handles) in map.drain() {
                    for h in handles {
                        h.abort();
                        aborted += 1;
                    }
                }
            }
        }
        aborted
    }

    fn replace_fire_timers(&self, fire_id: String, handles: Vec<JoinHandle<()>>) {
        let mut map = lock_or_recover(&self.scheduled_tasks);
        // Abort any pending timers from a previous schedule_fire before storing the replacement (#C7).
        for (_, prev_handles) in map.drain() {
            for h in prev_handles {
                h.abort();
            }
        }
        if !handles.is_empty() {
            map.insert(fire_id, handles);
        }
    }

    #[cfg(test)]
    pub fn active_fire_timer_count(&self) -> usize {
        let map = lock_or_recover(&self.scheduled_tasks);
        map.values().map(Vec::len).sum()
    }
}

fn sorted_peers_from(map: &HashMap<String, (Uuid, SyncPeerInfo)>) -> Vec<SyncPeerInfo> {
    let mut out: Vec<SyncPeerInfo> = map.values().map(|(_, p)| p.clone()).collect();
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

pub async fn ws_sync(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    ws: WebSocketUpgrade,
    State(state): State<Arc<MonitorState>>,
) -> impl IntoResponse {
    let is_loopback = crate::is_loopback_ip(addr.ip());
    ws.max_message_size(MAX_SYNC_WS_FRAME_BYTES)
        .max_frame_size(MAX_SYNC_WS_FRAME_BYTES)
        .on_upgrade(move |socket| handle_sync_socket(socket, state, is_loopback))
}

/// Processes one incoming text message on `/ws/sync`.
/// Returns an optional unicast JSON response string for the sender.
pub(crate) fn process_sync_text(
    hub: &SyncHub,
    conn_id: Uuid,
    is_loopback: bool,
    registered_client_id: &mut Option<String>,
    txt: &str,
) -> Option<String> {
    if txt.len() > MAX_SYNC_WS_FRAME_BYTES {
        return serde_json::to_string(&json!({
            "type": "error",
            "error": "FRAME_TOO_LARGE",
        }))
        .ok();
    }
    let recv_us = hub.now_mono_us();
    let Ok(val) = serde_json::from_str::<Value>(txt) else {
        return None;
    };
    let kind = val.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match kind {
        "ping" => {
            let pong = json!({
                "type": "pong",
                "seq": val.get("seq").cloned().unwrap_or(Value::Null),
                "t0": val.get("t0").cloned().unwrap_or(Value::Null),
                "server_mono_us": recv_us,
                "server_mono_ms": recv_us as f64 / 1000.0,
            });
            serde_json::to_string(&pong).ok()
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
                let map = lock_or_recover(&hub.peers);
                map.get(&cid)
                    .map(|(_, p)| p.connected_at_ms)
                    .unwrap_or(now_ms)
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
            let is_new = registered_client_id.as_deref() != Some(cid.as_str());
            let peer_role = peer.role.clone();
            let peer_nid = peer.node_id;
            let peer_lbl = peer.node_label.clone();
            match hub.upsert_peer(conn_id, registered_client_id.as_deref(), peer) {
                Ok(peers) => {
                    *registered_client_id = Some(cid.clone());
                    if is_new {
                        info!(
                            "[SYNC-HUB] Peer connected: cid={} role={} node={:?} label='{}' (total={})",
                            cid, peer_role, peer_nid, peer_lbl, peers.len()
                        );
                    }
                    hub.broadcast(&json!({
                        "type": "peers",
                        "server_mono_us": recv_us,
                        "peers": peers,
                    }));
                    None
                }
                Err(code) => serde_json::to_string(&json!({
                    "type": "error",
                    "error": code,
                }))
                .ok(),
            }
        }
        "request_peers" => {
            let msg = json!({
                "type": "peers",
                "server_mono_us": recv_us,
                "peers": hub.list_peers(),
            });
            serde_json::to_string(&msg).ok()
        }
        "select_seat" | "schedule_fire" | "cancel_fire" if !is_loopback => {
            // #C7: Coordinator commands are strictly restricted to Laptop 5 localhost!
            serde_json::to_string(&json!({
                "type": "error",
                "error": "COORDINATOR_LOCALHOST_ONLY",
                "command": kind,
            }))
            .ok()
        }
        "select_seat" => {
            hub.broadcast(&json!({
                "type": "select_seat",
                "server_mono_us": recv_us,
                "showtime_id": val.get("showtime_id").cloned().unwrap_or(Value::Null),
                "seat_labels": val.get("seat_labels").cloned().unwrap_or_else(|| json!([])),
                "target_node_ids": val.get("target_node_ids").cloned().unwrap_or(Value::Null),
                "target_client_ids": val.get("target_client_ids").cloned().unwrap_or(Value::Null),
            }));
            None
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
                val.get("trigger_method")
                    .and_then(|v| v.as_str())
                    .unwrap_or("DOM_CLICK"),
                val.get("seat_labels").cloned().unwrap_or_else(|| json!([])),
                val.get("target_node_ids")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null),
            );
            hub.broadcast(&json!({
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

            let mut task_handles = Vec::new();
            let started_at = hub.started_at;

            // Send a prepare pulse at T-1500ms so backgrounded tabs pre-select seats reliably
            if delay_ms > 2000.0 {
                let prep_wait_ms = (delay_ms - 1500.0).max(50.0) as u64;
                let tx_prep = hub.tx.clone();
                let fid_prep = fire_id.clone();
                task_handles.push(tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(prep_wait_ms)).await;
                    let now_u = started_at.elapsed().as_micros() as u64;
                    if let Ok(msg) = serde_json::to_string(&json!({
                        "type": "prepare",
                        "fire_id": fid_prep,
                        "server_mono_us": now_u,
                    })) {
                        let _ = tx_prep.send(msg);
                    }
                }));
            }

            // Send a wake-up pulse ~65ms before T=0 (delay_ms is always >= 200ms after clamp)
            let wake_wait_ms = (delay_ms - 65.0).max(10.0) as u64;
            let tx_wake = hub.tx.clone();
            let fid_wake = fire_id.clone();
            task_handles.push(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(wake_wait_ms)).await;
                let now_u = started_at.elapsed().as_micros() as u64;
                if let Ok(msg) = serde_json::to_string(&json!({
                    "type": "wake",
                    "fire_id": fid_wake,
                    "server_mono_us": now_u,
                    "server_mono_ms": now_u as f64 / 1000.0,
                })) {
                    let _ = tx_wake.send(msg);
                }
            }));

            hub.replace_fire_timers(fire_id, task_handles);
            None
        }
        "cancel_fire" => {
            let fid = val.get("fire_id").and_then(|v| v.as_str());
            let aborted = hub.abort_fire_timers(fid);
            info!(
                "[SYNC-HUB] cancel_fire id={} aborted_timers={}",
                fid.unwrap_or("all"),
                aborted
            );
            hub.broadcast(&json!({
                "type": "cancel_fire",
                "fire_id": val.get("fire_id").cloned().unwrap_or(Value::Null),
                "server_mono_us": recv_us,
            }));
            None
        }
        "fire_report" => {
            let mut obj = match val {
                Value::Object(m) => m,
                _ => return None,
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
            hub.broadcast(&Value::Object(obj));
            None
        }
        _ => None,
    }
}

async fn handle_sync_socket(socket: WebSocket, state: Arc<MonitorState>, is_loopback: bool) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.sync_hub.subscribe();
    let conn_id = Uuid::new_v4();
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
                    Err(RecvError::Lagged(_)) => {
                        // #C7: Resync peers immediately when broadcast receiver lags.
                        let now_u = state.sync_hub.now_mono_us();
                        let resync = json!({
                            "type": "peers",
                            "server_mono_us": now_u,
                            "peers": state.sync_hub.list_peers(),
                        });
                        if let Ok(txt) = serde_json::to_string(&resync) {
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
                    Some(Ok(Message::Text(txt))) => {
                        if let Some(reply) = process_sync_text(
                            &state.sync_hub,
                            conn_id,
                            is_loopback,
                            &mut registered_client_id,
                            &txt,
                        ) {
                            if sender.send(Message::Text(reply)).await.is_err() {
                                break;
                            }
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
        if let Some(peers) = state.sync_hub.remove_peer_if_owner(conn_id, &cid) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::broadcast::error::TryRecvError;

    #[test]
    fn sync_hub_monotonic_and_peer_sorting_with_conn_ownership() {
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
        let c1 = Uuid::new_v4();
        let c2 = Uuid::new_v4();
        let c3 = Uuid::new_v4();
        hub.upsert_peer(c3, None, mk("c3", Some(3))).unwrap();
        hub.upsert_peer(c1, None, mk("c1", Some(1))).unwrap();
        let list = hub.upsert_peer(c2, None, mk("c2", Some(2))).unwrap();
        let ids: Vec<Option<u32>> = list.iter().map(|p| p.node_id).collect();
        assert_eq!(ids, vec![Some(1), Some(2), Some(3)]);

        // Reconnect c2 on a newer socket conn_id -> old socket closing MUST NOT delete live peer!
        let c2_new = Uuid::new_v4();
        hub.upsert_peer(c2_new, None, mk("c2", Some(2))).unwrap();
        assert!(hub.remove_peer_if_owner(c2, "c2").is_none());
        assert_eq!(hub.list_peers().len(), 3);

        // Sending a 2nd hello with a new client_id on c2_new removes the old "c2" entry!
        hub.upsert_peer(c2_new, Some("c2"), mk("c2-renamed", Some(2)))
            .unwrap();
        let names: Vec<String> = hub.list_peers().into_iter().map(|p| p.client_id).collect();
        assert_eq!(names, vec!["c1", "c2-renamed", "c3"]);
    }

    #[tokio::test]
    async fn sync_hub_cancel_fire_aborts_scheduled_timers_and_blocks_non_loopback_schedule_fire() {
        let hub = SyncHub::new();
        let mut rx = hub.subscribe();
        let lan_conn = Uuid::new_v4();
        let mut lan_cid: Option<String> = None;

        // 1. Non-loopback client MUST be blocked from schedule_fire, select_seat, and cancel_fire
        for cmd in [
            json!({ "type": "schedule_fire", "fire_id": "lan-bad", "delay_ms": 220 }),
            json!({ "type": "select_seat", "showtime_id": 101, "seat_labels": ["A05"] }),
            json!({ "type": "cancel_fire", "fire_id": "lan-bad" }),
        ] {
            let reply = process_sync_text(&hub, lan_conn, false, &mut lan_cid, &cmd.to_string())
                .expect("non-loopback coordinator command must return unicast error");
            let v: Value = serde_json::from_str(&reply).unwrap();
            assert_eq!(v["error"], "COORDINATOR_LOCALHOST_ONLY");
        }
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(hub.active_fire_timer_count(), 0);

        // Non-loopback LAN booking tabs CAN still send hello, ping, request_peers, fire_report
        let hello = json!({ "type": "hello", "client_id": "lan-tab-1", "node_id": 2 }).to_string();
        assert!(process_sync_text(&hub, lan_conn, false, &mut lan_cid, &hello).is_none());
        let peers_bcast: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(peers_bcast["type"], "peers");
        let ping_resp = process_sync_text(
            &hub,
            lan_conn,
            false,
            &mut lan_cid,
            &json!({ "type": "ping", "seq": 1 }).to_string(),
        )
        .expect("LAN ping must work");
        assert_eq!(
            serde_json::from_str::<Value>(&ping_resp).unwrap()["type"],
            "pong"
        );

        // 2. Loopback coordinator schedules fire (delay=220ms -> wake would fire at 155ms),
        //    then cancels immediately -> timer task MUST be aborted so no wake ever arrives!
        let local_conn = Uuid::new_v4();
        let mut local_cid: Option<String> = None;
        let sched = json!({ "type": "schedule_fire", "fire_id": "f-cancel", "delay_ms": 220.0 })
            .to_string();
        assert!(process_sync_text(&hub, local_conn, true, &mut local_cid, &sched).is_none());
        let cmd_msg: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(cmd_msg["type"], "fire_command");
        assert_eq!(cmd_msg["fire_id"], "f-cancel");
        assert_eq!(hub.active_fire_timer_count(), 1);

        let cancel = json!({ "type": "cancel_fire", "fire_id": "f-cancel" }).to_string();
        assert!(process_sync_text(&hub, local_conn, true, &mut local_cid, &cancel).is_none());
        let cancel_msg: Value = serde_json::from_str(&rx.try_recv().unwrap()).unwrap();
        assert_eq!(cancel_msg["type"], "cancel_fire");
        assert_eq!(hub.active_fire_timer_count(), 0);

        // Wait well past 155ms wake deadline -> zero stray wake messages!
        tokio::time::sleep(Duration::from_millis(240)).await;
        assert!(
            matches!(rx.try_recv(), Err(TryRecvError::Empty)),
            "cancelled schedule_fire timer MUST NOT emit stray wake broadcast"
        );

        // 3. Replacement schedule_fire MUST also abort previous pending timers!
        let sched2 =
            json!({ "type": "schedule_fire", "fire_id": "f-old", "delay_ms": 220.0 }).to_string();
        process_sync_text(&hub, local_conn, true, &mut local_cid, &sched2);
        let _ = rx.try_recv().unwrap();
        let sched3 =
            json!({ "type": "schedule_fire", "fire_id": "f-new", "delay_ms": 5000.0 }).to_string();
        process_sync_text(&hub, local_conn, true, &mut local_cid, &sched3);
        let _ = rx.try_recv().unwrap();

        tokio::time::sleep(Duration::from_millis(240)).await;
        assert!(
            matches!(rx.try_recv(), Err(TryRecvError::Empty)),
            "replaced schedule_fire timer MUST NOT emit stray wake broadcast"
        );
        hub.abort_fire_timers(None);
    }
}

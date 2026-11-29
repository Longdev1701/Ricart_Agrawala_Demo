use crate::state::MonitorState;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use chrono::Utc;
use serde_json::json;
use shared::{
    ClusterRegisterRequest, ClusterRegisterResponse, ClusterSyncPeersRequest,
    ConnectivityReportDto, MonitorInfoDto, NodeConnectivityDto, NodeHealthDto, NodeId,
    INTERNAL_TOKEN_HEADER,
};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Pure-Rust non-sending UDP probe to discover this machine's outbound LAN IPv4 address(es).
pub fn detect_lan_urls(bind_addr: &str) -> Vec<String> {
    let port = bind_addr.rsplit(':').next().unwrap_or("8090");
    let mut ips: Vec<String> = Vec::new();
    for probe in [
        "8.8.8.8:80",
        "192.168.1.1:80",
        "10.0.0.1:80",
        "172.16.0.1:80",
    ] {
        if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
            if sock.connect(probe).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    let ip = local.ip().to_string();
                    if !ip.starts_with("127.") && !ip.starts_with("169.254.") && !ips.contains(&ip)
                    {
                        ips.push(ip);
                    }
                }
            }
        }
    }
    if ips.is_empty() {
        ips.push("127.0.0.1".to_string());
    }
    ips.into_iter()
        .map(|ip| format!("http://{ip}:{port}"))
        .collect()
}

pub async fn cluster_info(State(state): State<Arc<MonitorState>>) -> Json<MonitorInfoDto> {
    let run_id = state.expected_run_id.read().await.clone();
    let registered_nodes = state.peers.read().await.clone();
    let node_labels = state.peer_labels.read().await.clone();
    Json(MonitorInfoDto {
        bind_addr: state.config.bind_addr.clone(),
        lan_urls: detect_lan_urls(&state.config.bind_addr),
        run_id,
        registered_nodes,
        node_labels,
    })
}

/// Called by Laptop 1..4 (`POST /internal/cluster/register`) when the user clicks "Kết nối" on Web UI.
/// Automatically detects the laptop's real LAN IP from the TCP peer address, prevents accidental
/// overwriting of an active slot owned by another laptop, and syncs all connected Nodes!
pub async fn register_node(
    State(state): State<Arc<MonitorState>>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<ClusterRegisterRequest>,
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
    if !(1..=4).contains(&req.node_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "NODE_ID must be 1..=4" })),
        )
            .into_response();
    }

    let host = match req.advertise_host.as_deref().map(str::trim) {
        Some(h) if !h.is_empty() => h.to_string(),
        _ => match peer_addr.ip() {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                Some(v4) => v4.to_string(),
                None if v6.is_loopback() => "127.0.0.1".to_string(),
                None => format!("[{v6}]"),
            },
        },
    };
    let port = if req.port == 0 { 8080 } else { req.port };
    let registered_url = format!("http://{host}:{port}");
    let label = req
        .node_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(32).collect::<String>())
        .unwrap_or_else(|| format!("Máy N{}", req.node_id));

    // Guard: if another laptop already holds this node_id AND is currently alive, return 409 Conflict unless force=true
    if !req.force {
        let existing_url = state.peers.read().await.get(&req.node_id).cloned();
        if let Some(old_url) = existing_url {
            if old_url != registered_url {
                let old_alive = state
                    .http
                    .get(format!("{old_url}/health"))
                    .timeout(Duration::from_millis(700))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if old_alive {
                    let old_lbl = state
                        .peer_labels
                        .read()
                        .await
                        .get(&req.node_id)
                        .cloned()
                        .unwrap_or_else(|| format!("Node {}", req.node_id));
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({
                            "error": format!(
                                "Node {} đã được máy '{}' ({}) sử dụng! Hãy chọn Node trống khác.",
                                req.node_id, old_lbl, old_url
                            ),
                            "code": "SLOT_TAKEN",
                            "owner_url": old_url,
                            "owner_label": old_lbl,
                        })),
                    )
                        .into_response();
                }
            }
        }
    }

    // If this same laptop (same URL) previously held another Node ID, free the old slot automatically
    let peers_snapshot = {
        let mut peers = state.peers.write().await;
        let mut labels = state.peer_labels.write().await;
        let stale_ids: Vec<NodeId> = peers
            .iter()
            .filter(|(&id, u)| id != req.node_id && **u == registered_url)
            .map(|(&id, _)| id)
            .collect();
        for old_id in stale_ids {
            peers.remove(&old_id);
            labels.remove(&old_id);
        }
        peers.insert(req.node_id, registered_url.clone());
        labels.insert(req.node_id, label.clone());
        peers.clone()
    };

    let run_id = state.expected_run_id.read().await.clone();
    let fault_mode = *state.current_fault_mode.read().await;
    let cs_mode = *state.current_cs_mode.read().await;
    let cs_hold_ms = state.current_cs_hold_ms.load(Ordering::Relaxed);
    let lease_ttl_ms = state.current_lease_ttl_ms.load(Ordering::Relaxed);

    // Push updated full-mesh peer map to all OTHER registered laptops in the background
    let sync_payload = ClusterSyncPeersRequest {
        run_id: run_id.clone(),
        fault_mode,
        cs_mode,
        cs_hold_ms,
        lease_ttl_ms,
        peers: peers_snapshot.clone(),
    };
    for (&nid, url) in &peers_snapshot {
        if nid == req.node_id {
            continue;
        }
        let http = state.http.clone();
        let token = state.config.internal_token.clone();
        let endpoint = format!("{url}/internal/cluster/sync-peers");
        let payload = sync_payload.clone();
        tokio::spawn(async move {
            let _ = http
                .post(&endpoint)
                .header(INTERNAL_TOKEN_HEADER, &token)
                .json(&payload)
                .timeout(Duration::from_secs(3))
                .send()
                .await;
        });
    }

    let labels_snapshot = state.peer_labels.read().await.clone();
    state.broadcast_ws(&json!({
        "type": "cluster_updated",
        "node_id": req.node_id,
        "node_label": label,
        "registered_url": registered_url,
        "peers": peers_snapshot,
        "node_labels": labels_snapshot,
    }));

    (
        StatusCode::OK,
        Json(ClusterRegisterResponse {
            ok: true,
            run_id,
            fault_mode,
            cs_mode,
            cs_hold_ms,
            lease_ttl_ms,
            registered_url,
            node_label: label,
            peers: peers_snapshot,
        }),
    )
        .into_response()
}

pub async fn check_connectivity(
    State(state): State<Arc<MonitorState>>,
) -> Json<ConnectivityReportDto> {
    let expected_run_id = state.expected_run_id.read().await.clone();
    let db_ready = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pool)
        .await
        .is_ok();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let peers_snapshot = state.peers.read().await.clone();
    let labels_snapshot = state.peer_labels.read().await.clone();

    let mut handles = Vec::new();
    for node_id in 1..=4u32 {
        let saved_label = labels_snapshot.get(&node_id).cloned().unwrap_or_default();
        let Some(url) = peers_snapshot.get(&node_id).cloned() else {
            handles.push(tokio::spawn(async move {
                (
                    NodeConnectivityDto {
                        node_id,
                        node_label: String::new(),
                        url: String::new(),
                        monitor_reachable: false,
                        rtt_ms: None,
                        run_id: None,
                        run_id_match: false,
                        storage_reachable: false,
                        epoch: None,
                        fault_mode: None,
                        active_fault: None,
                        last_heartbeat_ms_ago: None,
                    },
                    HashMap::new(),
                )
            }));
            continue;
        };
        let http = state.http.clone();
        let u = url;
        let exp_run = expected_run_id.clone();
        handles.push(tokio::spawn(async move {
            let start = Instant::now();
            let res = http
                .get(format!("{u}/health"))
                .timeout(Duration::from_millis(1200))
                .send()
                .await;
            match res {
                Ok(r) if r.status().is_success() => {
                    let rtt = start.elapsed().as_millis() as u64;
                    let health = r.json::<NodeHealthDto>().await.ok();
                    let label = health
                        .as_ref()
                        .map(|h| h.node_label.trim())
                        .filter(|s| !s.is_empty())
                        .map(String::from)
                        .unwrap_or(saved_label);
                    let dto = NodeConnectivityDto {
                        node_id,
                        node_label: label,
                        url: u,
                        monitor_reachable: true,
                        rtt_ms: Some(rtt),
                        run_id: health.as_ref().map(|h| h.run_id.clone()),
                        run_id_match: health
                            .as_ref()
                            .map(|h| h.run_id == exp_run)
                            .unwrap_or(false),
                        storage_reachable: health
                            .as_ref()
                            .map(|h| h.storage_reachable)
                            .unwrap_or(false),
                        epoch: health.as_ref().map(|h| h.epoch),
                        fault_mode: health.as_ref().map(|h| h.fault_mode),
                        active_fault: health.as_ref().map(|h| h.active_fault),
                        last_heartbeat_ms_ago: health.as_ref().and_then(|h| {
                            (h.fault_mode == shared::FaultMode::FdLease).then_some(0)
                        }),
                    };
                    let peers_ok = health.map(|h| h.peer_health).unwrap_or_default();
                    (dto, peers_ok)
                }
                _ => {
                    let dto = NodeConnectivityDto {
                        node_id,
                        node_label: saved_label,
                        url: u,
                        monitor_reachable: false,
                        rtt_ms: None,
                        run_id: None,
                        run_id_match: false,
                        storage_reachable: false,
                        epoch: None,
                        fault_mode: None,
                        active_fault: None,
                        last_heartbeat_ms_ago: None,
                    };
                    (dto, HashMap::new())
                }
            }
        }));
    }

    let mut nodes = Vec::new();
    let mut mesh_matrix: HashMap<NodeId, HashMap<NodeId, bool>> = HashMap::new();
    let mut mesh_ok_links = 0usize;

    for h in handles {
        if let Ok((dto, peer_map)) = h.await {
            let src = dto.node_id;
            let mut row = HashMap::new();
            for dst in 1..=4u32 {
                if dst == src {
                    continue;
                }
                let ok = dto.monitor_reachable && *peer_map.get(&dst).unwrap_or(&false);
                if ok {
                    mesh_ok_links += 1;
                }
                row.insert(dst, ok);
            }
            mesh_matrix.insert(src, row);
            nodes.push(dto);
        }
    }
    nodes.sort_by_key(|n| n.node_id);

    Json(ConnectivityReportDto {
        checked_at: Utc::now(),
        expected_run_id,
        db_ready,
        ingest_enabled,
        nodes,
        mesh_matrix,
        mesh_ok_links,
        mesh_total_links: 12,
    })
}

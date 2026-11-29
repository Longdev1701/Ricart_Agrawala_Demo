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
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::warn;

fn parse_bind_port(bind_addr: &str) -> u16 {
    if let Ok(sa) = bind_addr.parse::<SocketAddr>() {
        return sa.port();
    }
    bind_addr
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(8090)
}

fn is_likely_virtual_ipv4(ip: Ipv4Addr) -> bool {
    let oct = ip.octets();
    // Skip loopback (127/8), link-local APIPA (169.254/16), and common WSL2/Hyper-V/Docker bridges (172.17..=31/12)
    ip.is_loopback()
        || (oct[0] == 169 && oct[1] == 254)
        || (oct[0] == 172 && (17..=31).contains(&oct[1]))
}

/// Pure-Rust non-sending UDP probe to discover this machine's real LAN IPv4 address(es),
/// prioritizing `192.168.*` & `10.*` and filtering virtual Docker/WSL adapters (#52).
pub fn detect_lan_urls(bind_addr: &str) -> Vec<String> {
    let port = parse_bind_port(bind_addr);
    let mut preferred: Vec<String> = Vec::new();
    let mut fallback: Vec<String> = Vec::new();

    for probe in [
        "192.168.1.1:80",
        "192.168.0.1:80",
        "192.168.137.1:80", // Windows Mobile Hotspot subnet
        "10.0.0.1:80",
        "8.8.8.8:80",
        "172.16.0.1:80",
    ] {
        if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
            if sock.connect(probe).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    if let IpAddr::V4(v4) = local.ip() {
                        let s = v4.to_string();
                        if !v4.is_loopback() && !(v4.octets()[0] == 169 && v4.octets()[1] == 254) {
                            if !is_likely_virtual_ipv4(v4) {
                                if !preferred.contains(&s) {
                                    preferred.push(s);
                                }
                            } else if !fallback.contains(&s) {
                                fallback.push(s);
                            }
                        }
                    }
                }
            }
        }
    }

    let mut ips = if !preferred.is_empty() {
        preferred
    } else {
        fallback
    };
    if ips.is_empty() {
        ips.push("127.0.0.1".to_string());
    }
    ips.into_iter()
        .map(|ip| format!("http://{ip}:{port}"))
        .collect()
}

/// Validates `advertise_host` strictly to prevent SSRF / token leakage (#54):
/// accepts valid IPv4/IPv6 addresses or clean RFC-1123 hostnames without `/ : @ # ?` or whitespace.
fn validate_advertise_host(raw: &str) -> Result<String, &'static str> {
    let host = raw.trim();
    if host.is_empty() || host.len() > 253 {
        return Err("INVALID_ADVERTISE_HOST");
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(match ip {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        });
    }
    if host
        .chars()
        .any(|c| c.is_whitespace() || matches!(c, '/' | '\\' | ':' | '@' | '#' | '?' | '%'))
    {
        return Err("INVALID_ADVERTISE_HOST");
    }
    let valid_labels = host.split('.').all(|lbl| {
        !lbl.is_empty()
            && lbl.len() <= 63
            && !lbl.starts_with('-')
            && !lbl.ends_with('-')
            && lbl.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    });
    if !valid_labels {
        return Err("INVALID_ADVERTISE_HOST");
    }
    Ok(host.to_string())
}

pub async fn cluster_info(State(state): State<Arc<MonitorState>>) -> Json<MonitorInfoDto> {
    let run_id = state.expected_run_id.read().await.clone();
    let fault_mode = *state.current_fault_mode.read().await;
    let cs_mode = *state.current_cs_mode.read().await;
    let cs_hold_ms = state.current_cs_hold_ms.load(Ordering::Relaxed);
    let lease_ttl_ms = state.current_lease_ttl_ms.load(Ordering::Relaxed);
    let registered_nodes = state.peers.read().await.clone();
    let node_labels = state.peer_labels.read().await.clone();
    Json(MonitorInfoDto {
        bind_addr: state.config.bind_addr.clone(),
        lan_urls: detect_lan_urls(&state.config.bind_addr),
        run_id,
        fault_mode,
        cs_mode,
        cs_hold_ms,
        lease_ttl_ms,
        registered_nodes,
        node_labels,
    })
}

/// Called by Laptop 1..4 (`POST /internal/cluster/register`) when the user clicks "Kết nối" on Web UI.
/// Serialized via `register_lock` (#37), SSRF-hardened (#54), and pushes versioned `peers_version`
/// with bounded retry (#38).
pub async fn register_node(
    State(state): State<Arc<MonitorState>>,
    ConnectInfo(peer_addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<ClusterRegisterRequest>,
) -> impl IntoResponse {
    if state.config.internal_token.trim().is_empty()
        || headers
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
        Some(h) if !h.is_empty() => match validate_advertise_host(h) {
            Ok(valid) => valid,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
            }
        },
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

    // Bug #37: Serialize registration under AsyncMutex so two laptops cannot race on the same slot!
    let _reg_guard = state.register_lock.lock().await;

    let mut displaced_old_url: Option<String> = None;
    let existing_url = state.peers.read().await.get(&req.node_id).cloned();
    if let Some(old_url) = existing_url {
        if old_url != registered_url {
            if !req.force {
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
            } else {
                displaced_old_url = Some(old_url);
            }
        }
    }

    if let Some(ref old_u) = displaced_old_url {
        warn!(
            "force=true displaced existing Node {} owner ({}) with {}",
            req.node_id, old_u, registered_url
        );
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
    *state.connectivity_cache.write().await = None;

    let peers_version = state.peers_version.fetch_add(1, Ordering::SeqCst) + 1;
    let run_id = state.expected_run_id.read().await.clone();
    let fault_mode = *state.current_fault_mode.read().await;
    let cs_mode = *state.current_cs_mode.read().await;
    let cs_hold_ms = state.current_cs_hold_ms.load(Ordering::Relaxed);
    let lease_ttl_ms = state.current_lease_ttl_ms.load(Ordering::Relaxed);

    // Bug #38: Push versioned peer map with bounded retry + warning log on failure!
    let sync_payload = ClusterSyncPeersRequest {
        run_id: run_id.clone(),
        peers_version,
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
            for attempt in 0u32..3 {
                let ok = http
                    .post(&endpoint)
                    .header(INTERNAL_TOKEN_HEADER, &token)
                    .json(&payload)
                    .timeout(Duration::from_secs(3))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if ok {
                    return;
                }
                if attempt < 2 {
                    sleep(Duration::from_millis(300 * (attempt as u64 + 1))).await;
                }
            }
            warn!(
                "sync_peers failed after 3 attempts for Node {} ({}) v{}",
                nid, endpoint, payload.peers_version
            );
        });
    }

    let labels_snapshot = state.peer_labels.read().await.clone();
    state.broadcast_ws(&json!({
        "type": "cluster_updated",
        "node_id": req.node_id,
        "node_label": label,
        "registered_url": registered_url,
        "peers_version": peers_version,
        "peers": peers_snapshot,
        "node_labels": labels_snapshot,
    }));

    (
        StatusCode::OK,
        Json(ClusterRegisterResponse {
            ok: true,
            run_id,
            peers_version,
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

/// Cached `GET /api/cluster/connectivity` (1.5s TTL) so periodic polls never hammer 4 Nodes (#52).
pub async fn get_connectivity_cached(
    State(state): State<Arc<MonitorState>>,
) -> Json<ConnectivityReportDto> {
    if let Some((ts, report)) = state.connectivity_cache.read().await.as_ref() {
        if ts.elapsed() < Duration::from_millis(1500) {
            return Json(report.clone());
        }
    }
    let report = probe_connectivity_live(&state).await;
    *state.connectivity_cache.write().await = Some((Instant::now(), report.clone()));
    Json(report)
}

/// Live `POST /api/cluster/connectivity/check` always forces a fresh probe and updates cache.
pub async fn check_connectivity(
    State(state): State<Arc<MonitorState>>,
) -> Json<ConnectivityReportDto> {
    let report = probe_connectivity_live(&state).await;
    *state.connectivity_cache.write().await = Some((Instant::now(), report.clone()));
    Json(report)
}

async fn probe_connectivity_live(state: &Arc<MonitorState>) -> ConnectivityReportDto {
    let expected_run_id = state.expected_run_id.read().await.clone();
    let db_ready = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pool)
        .await
        .is_ok();
    let ingest_enabled = state.ingest_enabled.load(Ordering::Relaxed);
    let peers_snapshot = state.peers.read().await.clone();
    let labels_snapshot = state.peer_labels.read().await.clone();
    let hb_snapshot = state.peer_last_hb.read().await.clone();

    let mut handles = Vec::new();
    for node_id in 1..=4u32 {
        let saved_label = labels_snapshot.get(&node_id).cloned().unwrap_or_default();
        let last_hb_ms = hb_snapshot
            .get(&node_id)
            .map(|t| t.elapsed().as_millis() as u64);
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
                    // Bug #52: Require valid NodeHealthDto AND `h.node_id == node_id`!
                    if let Ok(h) = r.json::<NodeHealthDto>().await {
                        if h.node_id == node_id {
                            let label = if h.node_label.trim().is_empty() {
                                saved_label
                            } else {
                                h.node_label.trim().to_string()
                            };
                            let dto = NodeConnectivityDto {
                                node_id,
                                node_label: label,
                                url: u,
                                monitor_reachable: true,
                                rtt_ms: Some(rtt),
                                run_id: Some(h.run_id.clone()),
                                run_id_match: h.run_id == exp_run,
                                storage_reachable: h.storage_reachable,
                                epoch: Some(h.epoch),
                                fault_mode: Some(h.fault_mode),
                                active_fault: Some(h.active_fault),
                                // Bug #71: Real elapsed ms since last Heartbeat telemetry received!
                                last_heartbeat_ms_ago: if h.fault_mode == shared::FaultMode::FdLease
                                {
                                    last_hb_ms
                                } else {
                                    None
                                },
                            };
                            return (dto, h.peer_health);
                        }
                    }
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

    ConnectivityReportDto {
        checked_at: Utc::now(),
        expected_run_id,
        db_ready,
        ingest_enabled,
        nodes,
        mesh_matrix,
        mesh_ok_links,
        mesh_total_links: 12,
    }
}

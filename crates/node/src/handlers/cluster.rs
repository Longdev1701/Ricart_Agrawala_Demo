use crate::app::{lock_or_recover, write_or_recover, AppState, PeerRuntimeState};
use crate::failure_detector::start_dynamic_rejoin;
use crate::handlers::check_token;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use shared::{
    is_valid_node_id, ClusterConnectRequest, ClusterRegisterRequest, ClusterRegisterResponse,
    ClusterSyncPeersRequest, CsMode, EventKind, FaultMode, NodeId, INTERNAL_TOKEN_HEADER,
    MAJORITY_QUORUM,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

// ================= DYNAMIC WEB-BASED LAN CLUSTER CONNECT =================

fn is_allowed_lan_or_loopback_v4(v4: Ipv4Addr) -> bool {
    let [a, b, _, _] = v4.octets();
    if v4.is_unspecified() {
        // Forbid 0.0.0.0
        return false;
    }
    if a == 169 && b == 254 {
        // Forbid APIPA / cloud metadata 169.254.x.x
        return false;
    }
    if v4.is_loopback() {
        // 127.0.0.0/8
        return true;
    }
    // RFC1918 private LAN ranges only: 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16
    a == 10 || (a == 172 && (16..=31).contains(&b)) || (a == 192 && b == 168)
}

fn is_allowed_monitor_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    match bare.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => is_allowed_lan_or_loopback_v4(v4),
        Ok(IpAddr::V6(v6)) => {
            v6.is_loopback()
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(is_allowed_lan_or_loopback_v4)
        }
        Err(_) => false,
    }
}

/// Validates and normalizes Monitor URL strictly to prevent SSRF and `INTERNAL_TOKEN` exfiltration:
/// - Allows ONLY `http://` (prepends `http://` when no scheme is supplied; rejects `https://`, `file://`, etc.).
/// - Rejects embedded userinfo credentials.
/// - Allows ONLY loopback (`127.0.0.0/8`, `localhost`, `::1`) or RFC1918 private LAN IPs
///   (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`).
/// - Forbids `0.0.0.0`, `169.254.x.x`, public IPs, and external domains.
/// - Defaults port to `:8090` and strips path/query/fragment.
pub fn validate_and_normalize_monitor_url(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MONITOR_URL_EMPTY");
    }
    let with_scheme = if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("http://{rest}")
    } else if trimmed.contains("://") {
        return Err("UNSUPPORTED_MONITOR_SCHEME");
    } else {
        format!("http://{trimmed}")
    };
    let mut url = reqwest::Url::parse(&with_scheme).map_err(|_| "INVALID_MONITOR_URL")?;
    if url.scheme() != "http" {
        return Err("UNSUPPORTED_MONITOR_SCHEME");
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("INVALID_MONITOR_CREDENTIALS");
    }
    let Some(host) = url.host_str() else {
        return Err("INVALID_MONITOR_HOST");
    };
    if !is_allowed_monitor_host(host) {
        return Err("FORBIDDEN_MONITOR_HOST");
    }
    if url.port().is_none() {
        let _ = url.set_port(Some(8090));
    }
    url.set_path("");
    url.set_query(None);
    url.set_fragment(None);
    Ok(url.as_str().trim_end_matches('/').to_string())
}

fn parse_listen_port(bind_addr: &str) -> u16 {
    bind_addr
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(8080)
}

/// Applies an updated LAN peer directory under `peers_sync_lock` with monotonic `peers_version`.
/// Returns `false` iff the update was ignored as a stale `peers_version`.
#[allow(clippy::too_many_arguments)]
pub async fn apply_peer_map(
    state: &Arc<AppState>,
    self_id: NodeId,
    run_id: String,
    fault_mode: FaultMode,
    cs_mode: CsMode,
    cs_hold_ms: u64,
    lease_ttl_ms: u64,
    incoming_peers_version: u64,
    peer_urls: &BTreeMap<NodeId, String>,
    force_reset: bool,
    is_reconnect_into_fd: bool,
) -> bool {
    let _sync_guard = state.peers_sync_lock.lock().await;

    let same_session = {
        let eng = lock_or_recover(&state.engine);
        eng.run_id() == run_id && eng.self_id() == self_id
    };

    if incoming_peers_version > 0 {
        if !force_reset && same_session {
            let prev = state.peers_version.load(Ordering::SeqCst);
            if incoming_peers_version < prev {
                return false;
            }
            state
                .peers_version
                .fetch_max(incoming_peers_version, Ordering::SeqCst);
        } else if !same_session {
            state
                .peers_version
                .store(incoming_peers_version, Ordering::SeqCst);
        } else {
            state
                .peers_version
                .fetch_max(incoming_peers_version, Ordering::SeqCst);
        }
    }

    let now = Instant::now();
    {
        let mut peers = state.peers.write().await;
        peers.retain(|id, _| *id != self_id && peer_urls.contains_key(id));
        for (&id, url) in peer_urls {
            if id == self_id || !is_valid_node_id(id) {
                continue;
            }
            // Do NOT reset `suspected` or `last_heartbeat_at` on existing peers whose URL did not change.
            let unchanged = peers.get(&id).is_some_and(|existing| existing.url == *url);
            if !unchanged {
                peers.insert(
                    id,
                    PeerRuntimeState {
                        url: url.clone(),
                        reachable: false,
                        rtt_ms: None,
                        run_id_match: false,
                        last_heartbeat_at: now,
                        suspected: false,
                        held_resources: Vec::new(),
                        last_reply_granted_at: None,
                    },
                );
            }
        }
    }

    let safe_lease = lease_ttl_ms.clamp(500, 120_000);
    let safe_hold = cs_hold_ms.min(60_000);
    let mut all_members: BTreeSet<NodeId> = peer_urls
        .keys()
        .copied()
        .filter(|id| is_valid_node_id(*id))
        .collect();
    all_members.insert(self_id);

    let suspect_ms = state.demo_cfg.read().await.suspect_timeout_ms;
    let needs_reset = {
        let eng = lock_or_recover(&state.engine);
        force_reset || eng.self_id() != self_id || eng.run_id() != run_id
    };

    if needs_reset {
        state
            .reset_runtime_state(
                self_id,
                run_id,
                fault_mode,
                all_members.clone(),
                cs_mode,
                safe_hold,
                safe_lease,
                suspect_ms,
                0,
            )
            .await;

        // Only trigger Dynamic Re-join when joining an ALREADY-ESTABLISHED FD_LEASE cluster
        // (`>= MAJORITY_QUORUM` OTHER peers already present). During sequential fresh bootstrap
        // (1st, 2nd, 3rd node connecting one-by-one), other_peers < 3 so the node starts synced.
        let other_peers_count = all_members.iter().filter(|&&id| id != self_id).count();
        if is_reconnect_into_fd
            && fault_mode == FaultMode::FdLease
            && other_peers_count >= MAJORITY_QUORUM
        {
            let st = Arc::clone(state);
            tokio::spawn(async move {
                start_dynamic_rejoin(st).await;
            });
        }
    } else {
        {
            let mut cfg = state.demo_cfg.write().await;
            cfg.cs_mode = cs_mode;
            cfg.cs_hold_ms = safe_hold;
            cfg.lease_ttl_ms = safe_lease;
        }
        let mut reset_fd_clock = false;
        {
            let mut eng = lock_or_recover(&state.engine);
            let cur_mode = eng.membership().mode;
            let cur_epoch = eng.membership().epoch;
            if cur_mode != FaultMode::FdLease || fault_mode != FaultMode::FdLease {
                if eng
                    .set_bootstrap_members(self_id, all_members.clone(), fault_mode)
                    .is_ok()
                {
                    if all_members.len() >= MAJORITY_QUORUM {
                        state.has_ever_reached_quorum.store(true, Ordering::SeqCst);
                    }
                    if cur_mode != FaultMode::FdLease && fault_mode == FaultMode::FdLease {
                        reset_fd_clock = true;
                    }
                }
            } else if cur_epoch == 1 && !state.has_ever_reached_quorum.load(Ordering::SeqCst) {
                // Sequential fresh bootstrap in FD_LEASE: allow active_members to grow until
                // quorum (>= 3) is first reached, preventing fresh startup deadlock.
                if eng
                    .set_bootstrap_members(self_id, all_members.clone(), fault_mode)
                    .is_ok()
                    && all_members.len() >= MAJORITY_QUORUM
                {
                    state.has_ever_reached_quorum.store(true, Ordering::SeqCst);
                    reset_fd_clock = true;
                }
            }
        }
        if reset_fd_clock {
            *lock_or_recover(&state.fd_started_at) = Instant::now();
        }
    }
    true
}

#[derive(Deserialize)]
pub struct ClusterProbeQuery {
    pub monitor_url: String,
}

/// Proxies `GET {monitor_url}/api/cluster/info` so the Booking UI can show which Node 1..4 slots
/// are already taken before the user clicks Connect.
pub async fn cluster_probe(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ClusterProbeQuery>,
) -> impl IntoResponse {
    let monitor_url = match validate_and_normalize_monitor_url(&q.monitor_url) {
        Ok(u) => u,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };
    let url = format!("{monitor_url}/api/cluster/info");
    match state
        .no_redirect_http
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => match r.json::<serde_json::Value>().await {
            Ok(v) => (StatusCode::OK, Json(v)).into_response(),
            Err(e) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("Monitor trả JSON không hợp lệ: {e}") })),
            )
                .into_response(),
        },
        Ok(r) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Monitor trả HTTP {}", r.status()) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "error": format!("Không thể kết nối tới Monitor ({monitor_url}): {e}") })),
        )
            .into_response(),
    }
}

/// Called by the Booking Web UI (`POST /api/cluster/connect`) so a laptop running `node`
/// with zero `.env` can select Node 1..4, enter Laptop 5's IP, and join the LAN cluster live.
pub async fn cluster_connect(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ClusterConnectRequest>,
) -> impl IntoResponse {
    if !is_valid_node_id(req.node_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "NODE_ID phải từ 1 đến 4" })),
        )
            .into_response();
    }
    let monitor_url = match validate_and_normalize_monitor_url(&req.monitor_url) {
        Ok(u) => u,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    };

    let port = parse_listen_port(&state.config.bind_addr);
    let desired_label = req
        .node_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| state.node_label());
    let reg_req = ClusterRegisterRequest {
        node_id: req.node_id,
        port,
        node_label: Some(desired_label.clone()),
        advertise_host: req.advertise_host.filter(|s| !s.trim().is_empty()),
        force: req.force,
    };

    let endpoint = format!("{monitor_url}/internal/cluster/register");
    let resp = match state
        .no_redirect_http
        .post(&endpoint)
        .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
        .json(&reg_req)
        .timeout(Duration::from_secs(4))
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": format!("Không kết nối được tới Monitor ({monitor_url}): {e}")
                })),
            )
                .into_response();
        }
    };

    if !resp.status().is_success() {
        let code = resp.status();
        let body_json = resp.json::<serde_json::Value>().await.ok();
        if code == StatusCode::CONFLICT {
            return (
                StatusCode::CONFLICT,
                Json(body_json.unwrap_or_else(
                    || json!({ "error": "Node này hiện đang được nút khác sử dụng.", "code": "SLOT_TAKEN" }),
                )),
            )
                .into_response();
        }
        let msg = body_json
            .as_ref()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()))
            .map(String::from)
            .unwrap_or_else(|| format!("Monitor trả lỗi HTTP {code}"));
        return (StatusCode::BAD_GATEWAY, Json(json!({ "error": msg }))).into_response();
    }

    let reg: ClusterRegisterResponse = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("Phản hồi Monitor không hợp lệ: {e}") })),
            )
                .into_response();
        }
    };

    let final_label = if reg.node_label.trim().is_empty() {
        desired_label
    } else {
        reg.node_label.clone()
    };

    // Switch live identity, Monitor URL, Storage Gateway, Telemetry & Peer table
    state.node_id.store(req.node_id, Ordering::SeqCst);
    *write_or_recover(&state.node_label) = final_label.clone();
    *write_or_recover(&state.registered_url) = Some(reg.registered_url.clone());
    *write_or_recover(&state.monitor_url) = monitor_url.clone();
    state.storage.set_base_url(monitor_url.clone());
    state.telemetry.set_identity(req.node_id, &monitor_url);
    state.cluster_connected.store(true, Ordering::SeqCst);
    state.storage_reachable.store(true, Ordering::Relaxed);

    apply_peer_map(
        &state,
        req.node_id,
        reg.run_id.clone(),
        reg.fault_mode,
        reg.cs_mode,
        reg.cs_hold_ms,
        reg.lease_ttl_ms,
        reg.peers_version,
        &reg.peers,
        true,
        true,
    )
    .await;

    let (current_epoch, current_clk) = {
        let eng = lock_or_recover(&state.engine);
        (eng.membership().epoch, eng.clock())
    };
    let peer_ids: Vec<NodeId> = reg.peers.keys().copied().collect();
    state.push_local_log(
        current_clk,
        "CONNECTED",
        format!(
            "Đã kết nối Laptop 5 ({monitor_url}) là Node {} '{}' ({}) | Cụm hiện tại: {:?}",
            req.node_id, final_label, reg.registered_url, peer_ids
        ),
    );
    state.telemetry.emit(
        reg.run_id.clone(),
        current_epoch,
        current_clk,
        EventKind::NodeStarted,
        None,
        None,
        None,
        None,
        json!({
            "bind_addr": reg.registered_url,
            "node_label": final_label,
            "fault_mode": reg.fault_mode,
            "dynamic_join": true,
        }),
    );

    (StatusCode::OK, Json(reg)).into_response()
}

/// Pushed by Laptop 5 Monitor whenever another laptop connects so all Nodes get updated LAN peer IPs.
/// Enforces serialized `apply_peer_map` + monotonic `peers_version` so out-of-order pushes never
/// overwrite newer peer lists.
pub async fn internal_cluster_sync_peers(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ClusterSyncPeersRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }

    let self_id = state.node_id();
    let applied = apply_peer_map(
        &state,
        self_id,
        req.run_id,
        req.fault_mode,
        req.cs_mode,
        req.cs_hold_ms,
        req.lease_ttl_ms,
        req.peers_version,
        &req.peers,
        false,
        false,
    )
    .await;

    if !applied {
        return (
            StatusCode::OK,
            Json(json!({ "ok": true, "ignored_stale_version": true })),
        )
            .into_response();
    }

    let clk = lock_or_recover(&state.engine).clock();
    let members: Vec<NodeId> = req.peers.keys().copied().collect();
    state.push_local_log(
        clk,
        "PEERS_SYNC",
        format!("Đồng bộ danh sách cụm LAN từ Monitor: {:?}", members),
    );

    (
        StatusCode::OK,
        Json(json!({ "ok": true, "node_id": self_id })),
    )
        .into_response()
}

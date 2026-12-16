pub mod booking;
pub mod cluster;
pub mod demo;
pub mod fd;
pub mod ra;
pub mod test;

pub use booking::{
    create_booking, get_booking_request, health, list_movies, list_seats, list_showtimes,
    lookup_booking, node_status, BookingLookupQuery, ShowtimeQuery,
};
pub use cluster::{
    apply_peer_map, cluster_connect, cluster_probe, internal_cluster_sync_peers,
    validate_and_normalize_monitor_url, ClusterProbeQuery,
};
pub use demo::{
    internal_admin_shutdown, internal_demo_cs_config, internal_demo_reset, release_local_cs,
    set_local_cs_config, set_local_fault,
};
pub use fd::{
    internal_fd_epoch_commit, internal_fd_epoch_propose, internal_fd_heartbeat, internal_fd_join,
    internal_fd_join_ack, internal_fd_rejoin_required,
};
pub use ra::{internal_ra_reply, internal_ra_request};
pub use test::{internal_test_prepare, internal_test_sandbox_book, internal_test_start};

use crate::app::AppState;
use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use shared::{validate_internal_envelope, NodeId, ProtocolError, INTERNAL_TOKEN_HEADER};
use std::net::{IpAddr, SocketAddr};

pub(crate) fn extract_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(INTERNAL_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
}

pub(crate) fn check_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if !expected.trim().is_empty() && extract_token(headers) == Some(expected) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
}

pub(crate) fn map_protocol_err(err: ProtocolError) -> (StatusCode, Json<serde_json::Value>) {
    match err {
        ProtocolError::Unauthorized => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ),
        ProtocolError::RunIdMismatch { .. } => (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        ),
        ProtocolError::InvalidSender(_) | ProtocolError::ReceiverMismatch { .. } => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_ENVELOPE" })),
        ),
    }
}

pub(crate) fn verify_peer_envelope(
    state: &AppState,
    headers: &HeaderMap,
    msg_run_id: &str,
    sender_id: NodeId,
    receiver_id: NodeId,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    let expected_run_id = state.current_run_id();
    validate_internal_envelope(
        extract_token(headers),
        &state.config.internal_token,
        msg_run_id,
        &expected_run_id,
        sender_id,
        receiver_id,
        state.node_id(),
    )
    .map_err(map_protocol_err)
}

/// Returns true iff `addr` is IPv4 `127.0.0.0/8`, IPv6 `::1`, or IPv4-mapped IPv6 `::ffff:127.x.x.x`.
pub fn is_loopback_socket_addr(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
    }
}

/// Middleware protecting local node admin routes (`/api/cluster/*`, `/api/node/fault`,
/// `/api/node/cs/*`) so remote LAN peers cannot tamper with another laptop's local controls.
/// Fails closed (403 Forbidden) if `ConnectInfo<SocketAddr>` is missing or non-loopback.
pub async fn require_localhost_for_node_admin(req: Request, next: Next) -> Response {
    let allowed = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| is_loopback_socket_addr(*addr))
        .unwrap_or(false);
    if !allowed {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "LOCALHOST_ONLY_ADMIN_ENDPOINT" })),
        )
            .into_response();
    }
    next.run(req).await
}

pub mod app;
pub mod booking;
pub mod failure_detector;
pub mod fault_injector;
pub mod handlers;
pub mod storage_client;
pub mod telemetry;
pub mod transport;

#[cfg(test)]
mod tests;

use app::AppState;
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware;
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::services::{ServeDir, ServeFile};
use tracing::info;

async fn api_not_found() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "ENDPOINT_NOT_FOUND" })),
    )
}

/// Allows cross-origin requests ONLY from local development origins (`http://localhost:*`,
/// `http://127.0.0.1:*`, `http://[::1]:*`), preventing external websites from CSRF-ing localhost.
pub fn is_allowed_cors_origin(origin: &HeaderValue) -> bool {
    let Ok(s) = origin.to_str() else {
        return false;
    };
    let Ok(url) = reqwest::Url::parse(s) else {
        return false;
    };
    if url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    if url.path() != "/" && !url.path().is_empty() {
        return false;
    }
    matches!(
        url.host_str(),
        Some("localhost") | Some("127.0.0.1") | Some("[::1]")
    )
}

/// Builds the complete Booking Node Axum Router with localhost admin guards,
/// restricted CORS, all public/internal RA/FD/Cluster/Demo/Test routes, and optional static UI.
pub fn build_router(state: Arc<AppState>) -> Router {
    let local_admin_routes = Router::new()
        .route("/api/cluster/probe", get(handlers::cluster_probe))
        .route("/api/cluster/connect", post(handlers::cluster_connect))
        .route("/api/node/fault", post(handlers::set_local_fault))
        .route("/api/node/cs/config", post(handlers::set_local_cs_config))
        .route("/api/node/cs/release", post(handlers::release_local_cs))
        .route_layer(middleware::from_fn(
            handlers::require_localhost_for_node_admin,
        ));

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(|origin, _req_parts| {
            is_allowed_cors_origin(origin)
        }))
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([header::CONTENT_TYPE, header::ACCEPT]);

    let static_dir = state.config.static_dir.clone();

    let mut router = Router::new()
        .route("/health", get(handlers::health))
        .route("/api/movies", get(handlers::list_movies))
        .route("/api/showtimes", get(handlers::list_showtimes))
        .route("/api/showtimes/:id/seats", get(handlers::list_seats))
        .route(
            "/api/bookings",
            post(handlers::create_booking).get(handlers::lookup_booking),
        )
        .route(
            "/api/booking-requests/:id",
            get(handlers::get_booking_request),
        )
        .route("/api/node/status", get(handlers::node_status))
        .merge(local_admin_routes)
        .route(
            "/internal/cluster/sync-peers",
            post(handlers::internal_cluster_sync_peers),
        )
        .route("/internal/ra/request", post(handlers::internal_ra_request))
        .route("/internal/ra/reply", post(handlers::internal_ra_reply))
        .route(
            "/internal/fd/heartbeat",
            post(handlers::internal_fd_heartbeat),
        )
        .route(
            "/internal/fd/epoch-propose",
            post(handlers::internal_fd_epoch_propose),
        )
        .route(
            "/internal/fd/epoch-commit",
            post(handlers::internal_fd_epoch_commit),
        )
        .route("/internal/fd/join", post(handlers::internal_fd_join))
        .route(
            "/internal/fd/join-ack",
            post(handlers::internal_fd_join_ack),
        )
        .route(
            "/internal/fd/rejoin-required",
            post(handlers::internal_fd_rejoin_required),
        )
        .route("/internal/demo/reset", post(handlers::internal_demo_reset))
        .route(
            "/internal/demo/cs-config",
            post(handlers::internal_demo_cs_config),
        )
        .route(
            "/internal/test/prepare",
            post(handlers::internal_test_prepare),
        )
        .route("/internal/test/start", post(handlers::internal_test_start))
        .route(
            "/internal/test/sandbox-book",
            post(handlers::internal_test_sandbox_book),
        )
        .route(
            "/internal/admin/shutdown",
            post(handlers::internal_admin_shutdown),
        )
        .route("/api/*path", any(api_not_found))
        .route("/internal/*path", any(api_not_found))
        .layer(cors)
        .with_state(state);

    if let Some(dir) = static_dir {
        let p = PathBuf::from(&dir);
        if p.exists() {
            let index = p.join("index.html");
            router = router.fallback_service(ServeDir::new(p).fallback(ServeFile::new(index)));
            info!("Serving Booking Client static UI from {}", dir);
        }
    }

    router
}

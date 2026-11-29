mod collector;
mod connectivity;
mod demo_control;
mod metrics;
mod projection;
mod state;
mod storage_api;
mod sync_hub;
mod ws;

use axum::http::StatusCode;
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde_json::json;
use shared::MonitorConfig;
use sqlx::postgres::PgPoolOptions;
use state::MonitorState;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tracing::info;

async fn api_not_found() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "ENDPOINT_NOT_FOUND" })),
    )
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tower_http=warn".into()),
        )
        .init();

    let config = MonitorConfig::from_env().expect("valid monitor configuration");
    let bind_addr = config.bind_addr.clone();
    let static_dir = config.static_dir.clone();
    let max_conns = config.db_max_connections;

    // ONLY Laptop 5 connects locally to PostgreSQL (127.0.0.1:5432 or Docker :5433)
    let pool = PgPoolOptions::new()
        .max_connections(max_conns)
        .acquire_timeout(Duration::from_secs(5))
        .connect_lazy(&config.database_url)
        .expect("valid postgres connection string");

    let state = MonitorState::new(config, pool);

    let mut router = Router::new()
        // Health & Monitor Collector
        .route("/health", get(collector::health))
        .route("/internal/events", post(collector::ingest_events))
        .route(
            "/internal/monitor/ingest-toggle",
            post(collector::toggle_ingest),
        )
        // Stateless Storage Gateway for Laptops 1..4 (port 5432 stays closed to LAN!)
        .route(
            "/internal/storage/movies",
            get(storage_api::internal_movies),
        )
        .route(
            "/internal/storage/showtimes",
            get(storage_api::internal_showtimes),
        )
        .route(
            "/internal/storage/showtimes/:id/seats",
            get(storage_api::internal_seats),
        )
        .route(
            "/internal/storage/bookings",
            post(storage_api::internal_book).get(storage_api::internal_lookup_booking),
        )
        .route(
            "/internal/storage/sandbox-book",
            post(storage_api::internal_sandbox_book),
        )
        // Monitor Dashboard APIs
        .route("/api/movies", get(storage_api::public_movies))
        .route("/api/showtimes", get(storage_api::public_showtimes))
        .route(
            "/api/showtimes/:id/live-seats",
            get(storage_api::public_live_seats),
        )
        .route("/api/snapshot", get(collector::get_snapshot))
        .route("/api/events", get(collector::get_events))
        .route("/api/metrics", get(collector::get_metrics))
        .route("/api/export/csv", get(collector::export_csv))
        .route("/api/export/jsonl", get(collector::export_jsonl))
        .route(
            "/internal/cluster/register",
            post(connectivity::register_node),
        )
        .route("/api/cluster/info", get(connectivity::cluster_info))
        .route(
            "/api/cluster/connectivity",
            get(connectivity::get_connectivity_cached),
        )
        .route(
            "/api/cluster/connectivity/check",
            post(connectivity::check_connectivity),
        )
        .route("/api/demo/reset", post(demo_control::demo_reset))
        .route("/api/demo/cs-config", post(demo_control::demo_cs_config))
        .route(
            "/api/demo/sandbox-run",
            post(demo_control::demo_sandbox_run),
        )
        .route(
            "/api/demo/ingest-toggle",
            post(collector::demo_toggle_ingest),
        )
        .route("/ws/events", get(ws::ws_events))
        // Browser extension 0.01ms simultaneous click test hub (pure test relay, zero RA logic)
        .route("/api/sync/time", get(sync_hub::sync_time))
        .route("/ws/sync", get(sync_hub::ws_sync))
        // Clean JSON 404 for unknown /api/* or /internal/* routes
        .route("/api/*path", any(api_not_found))
        .route("/internal/*path", any(api_not_found))
        .layer(CorsLayer::permissive())
        .with_state(Arc::clone(&state));

    if let Some(dir) = static_dir {
        let p = PathBuf::from(&dir);
        if p.exists() {
            let index = p.join("index.html");
            router = router.fallback_service(ServeDir::new(p).fallback(ServeFile::new(index)));
            info!("Serving Monitor Dashboard static UI from {}", dir);
        }
    }

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind monitor listener");
    let lan_urls = connectivity::detect_lan_urls(&bind_addr);
    info!(
        "Distributed Cinema Monitor + Storage Gateway listening on {} (LAN: {:?}, PG pool max={})",
        bind_addr, lan_urls, max_conns
    );

    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
    .expect("monitor server");
}

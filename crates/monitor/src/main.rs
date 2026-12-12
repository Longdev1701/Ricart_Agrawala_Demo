mod collector;
mod connectivity;
mod demo_control;
mod metrics;
mod projection;
mod state;
mod storage_api;
mod sync_hub;
mod ws;

use axum::extract::{ConnectInfo, Request};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde_json::json;
use shared::MonitorConfig;
use sqlx::postgres::PgPoolOptions;
use state::MonitorState;
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tower_http::cors::CorsLayer;
use tower_http::services::{ServeDir, ServeFile};
use tracing::info;

static MONITOR_SELF_IPS: OnceLock<HashSet<IpAddr>> = OnceLock::new();

fn is_monitor_host_ip(ip: IpAddr) -> bool {
    let canonical = ip.to_canonical();
    if canonical.is_loopback() {
        return true;
    }
    MONITOR_SELF_IPS
        .get()
        .map(|ips| ips.contains(&canonical))
        .unwrap_or(false)
}

async fn api_not_found() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "ENDPOINT_NOT_FOUND" })),
    )
}

/// Strictly locks Monitor Dashboard UI & control APIs to Laptop 5 itself (localhost OR Laptop 5's own IP).
/// LAN Node laptops (1..4) may ONLY call `/health`, `/internal/*`, `/api/cluster/info`,
/// `/api/sync/time`, and `/ws/sync` — they CANNOT open or control the Monitor Dashboard.
async fn require_localhost_for_dashboard(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    let lan_allowed = path == "/health"
        || path.starts_with("/internal/")
        || path == "/api/cluster/info"
        || path == "/api/sync/time"
        || path == "/ws/sync";

    if lan_allowed || is_monitor_host_ip(addr.ip()) {
        return next.run(req).await;
    }

    if path.starts_with("/api/") || path.starts_with("/ws/") {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "error": "MONITOR_DASHBOARD_LOCALHOST_ONLY",
                "message": "Chỉ máy Monitor (Laptop 5 / localhost) mới được truy cập Dashboard. Máy Node chỉ chạy Booking Client."
            })),
        )
            .into_response();
    }

    (
        StatusCode::FORBIDDEN,
        Html(
            "<!doctype html><html lang=\"vi\"><head><meta charset=\"utf-8\"><title>403 — Chỉ dành cho máy Monitor</title>\
            <style>body{font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;height:100vh;margin:0}\
            .box{max-width:520px;background:#1e293b;border:1px solid #ef4444;border-radius:12px;padding:24px;text-align:center}\
            h1{color:#f87171;margin:0 0 12px;font-size:20px}p{line-height:1.5;color:#cbd5e1;font-size:14px}</style></head>\
            <body><div class=\"box\"><h1>403 Forbidden — Đã khóa truy cập Dashboard</h1>\
            <p>Chỉ máy <b>Monitor (Laptop 5 — localhost)</b> mới có quyền mở và điều khiển Monitor Dashboard.</p>\
            <p>Các máy <b>Node (Laptop 1–4)</b> chỉ được sử dụng giao diện <b>Booking Client (cổng 8080)</b>.</p>\
            </div></body></html>",
        ),
    )
        .into_response()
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
            info!(
                "Serving Monitor Dashboard static UI from {} (LOCALHOST ONLY)",
                dir
            );
        }
    }

    // Apply localhost-only guard across ALL routes including static UI fallback
    router = router.layer(middleware::from_fn(require_localhost_for_dashboard));

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind monitor listener");
    let lan_urls = connectivity::detect_lan_urls(&bind_addr);
    let self_ips: HashSet<IpAddr> = lan_urls
        .iter()
        .filter_map(|u| {
            let host_port = u
                .strip_prefix("http://")
                .or_else(|| u.strip_prefix("https://"))
                .unwrap_or(u);
            let host = host_port
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or(host_port);
            host.trim_matches(['[', ']']).parse::<IpAddr>().ok()
        })
        .map(|ip| ip.to_canonical())
        .collect();
    let _ = MONITOR_SELF_IPS.set(self_ips);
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

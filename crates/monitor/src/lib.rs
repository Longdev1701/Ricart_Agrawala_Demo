pub mod collector;
pub mod connectivity;
pub mod demo_control;
pub mod metrics;
pub mod projection;
pub mod state;
pub mod storage_api;
pub mod sync_hub;
pub mod ws;

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde_json::json;
use shared::INTERNAL_TOKEN_HEADER;
use state::{has_valid_internal_token, MonitorState};
use std::net::{IpAddr, SocketAddr};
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

/// Returns `true` for IPv4 loopback (`127.0.0.0/8`), IPv6 loopback (`::1`),
/// AND IPv4-mapped IPv6 loopback (`::ffff:127.0.0.1`) on dual-stack sockets (#D2).
pub fn is_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6
                    .to_ipv4_mapped()
                    .map(|v4| v4.is_loopback())
                    .unwrap_or(false)
        }
    }
}

/// Pure access-control decision for `require_localhost_for_dashboard` (#D2):
/// - `/health`, `/internal/*`, `/api/cluster/info`, `/ws/sync` are open to LAN nodes.
/// - `/api/cluster/connectivity` and `/api/cluster/connectivity/check` are allowed from
///   loopback OR from LAN when a valid `x-internal-token` header is provided.
/// - All Monitor Dashboard UI & control routes remain strictly locked to localhost.
pub fn is_dashboard_request_allowed(
    ip: IpAddr,
    path: &str,
    headers: &HeaderMap,
    expected_token: &str,
) -> bool {
    if is_loopback_ip(ip) {
        return true;
    }
    let lan_allowed = path == "/health"
        || path.starts_with("/internal/")
        || path == "/api/cluster/info"
        || path == "/ws/sync";
    if lan_allowed {
        return true;
    }
    let token_gated_connectivity =
        path == "/api/cluster/connectivity" || path == "/api/cluster/connectivity/check";
    token_gated_connectivity && has_valid_internal_token(headers, expected_token)
}

/// Strictly accepts ONLY `http(s)://localhost[:port]`, `http(s)://127.0.0.1[:port]`,
/// or `http(s)://[::1][:port]` origins to prevent cross-site CSRF from internet websites (#D2).
pub fn is_localhost_origin(origin: &HeaderValue) -> bool {
    let Ok(s) = origin.to_str() else {
        return false;
    };
    let Some(rest) = s
        .strip_prefix("http://")
        .or_else(|| s.strip_prefix("https://"))
    else {
        return false;
    };
    let host = if let Some(after_open) = rest.strip_prefix('[') {
        let Some((v6, after_close)) = after_open.split_once(']') else {
            return false;
        };
        if !after_close.is_empty() && !after_close.starts_with(':') {
            return false;
        }
        if let Some(port_str) = after_close.strip_prefix(':') {
            if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
        }
        v6
    } else {
        if rest.contains('/') || rest.contains('@') || rest.contains('?') || rest.contains('#') {
            return false;
        }
        match rest.split_once(':') {
            Some((h, port_str)) => {
                if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
                    return false;
                }
                h
            }
            None => rest,
        }
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

/// Strictly locks Monitor Dashboard UI & control APIs to Laptop 5 localhost (127.0.0.1 / ::1 / ::ffff:127.0.0.1).
/// LAN Node laptops (1..4) may call `/health`, `/internal/*`, `/api/cluster/info`, `/ws/sync`,
/// and `/api/cluster/connectivity[/check]` ONLY with a valid `x-internal-token` header.
async fn require_localhost_for_dashboard(
    State(state): State<Arc<MonitorState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    if is_dashboard_request_allowed(addr.ip(), path, req.headers(), &state.config.internal_token) {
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

/// Builds the full Monitor + Stateless Storage Gateway Axum router (usable by both `main`
/// and Wave 3 integration tests).
pub fn build_router(state: Arc<MonitorState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(|origin, _parts| {
            is_localhost_origin(origin)
        }))
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::CONTENT_TYPE,
            header::ACCEPT,
            HeaderName::from_static(INTERNAL_TOKEN_HEADER),
        ]);

    let static_dir = state.config.static_dir.clone();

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
        .route("/ws/sync", get(sync_hub::ws_sync))
        // Clean JSON 404 for unknown /api/* or /internal/* routes
        .route("/api/*path", any(api_not_found))
        .route("/internal/*path", any(api_not_found))
        .layer(cors)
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
    router.layer(middleware::from_fn_with_state(
        state,
        require_localhost_for_dashboard,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::MonitorConfig;
    use sqlx::postgres::PgPoolOptions;
    use std::collections::BTreeMap;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use uuid::Uuid;

    #[tokio::test]
    async fn localhost_guard_allows_ipv4_mapped_loopback_and_connectivity_with_token() {
        let v4_loop = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let v6_loop = IpAddr::V6(Ipv6Addr::LOCALHOST);
        let v4_mapped_loop = IpAddr::V6("::ffff:127.0.0.1".parse().unwrap());
        let lan_v4 = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50));
        let lan_v4_mapped = IpAddr::V6("::ffff:192.168.1.50".parse().unwrap());

        assert!(is_loopback_ip(v4_loop));
        assert!(is_loopback_ip(v6_loop));
        assert!(
            is_loopback_ip(v4_mapped_loop),
            "::ffff:127.0.0.1 must be treated as loopback"
        );
        assert!(!is_loopback_ip(lan_v4));
        assert!(!is_loopback_ip(lan_v4_mapped));

        let empty_hdrs = HeaderMap::new();
        let mut valid_hdrs = HeaderMap::new();
        valid_hdrs.insert(INTERNAL_TOKEN_HEADER, HeaderValue::from_static("sec-123"));
        let mut wrong_hdrs = HeaderMap::new();
        wrong_hdrs.insert(INTERNAL_TOKEN_HEADER, HeaderValue::from_static("wrong"));

        // IPv4-mapped loopback can access Dashboard APIs without token
        assert!(is_dashboard_request_allowed(
            v4_mapped_loop,
            "/api/demo/reset",
            &empty_hdrs,
            "sec-123"
        ));
        assert!(is_dashboard_request_allowed(
            v4_mapped_loop,
            "/api/snapshot",
            &empty_hdrs,
            "sec-123"
        ));

        // LAN IP is blocked from connectivity without valid token, allowed WITH valid token
        assert!(!is_dashboard_request_allowed(
            lan_v4,
            "/api/cluster/connectivity",
            &empty_hdrs,
            "sec-123"
        ));
        assert!(!is_dashboard_request_allowed(
            lan_v4,
            "/api/cluster/connectivity/check",
            &wrong_hdrs,
            "sec-123"
        ));
        assert!(is_dashboard_request_allowed(
            lan_v4,
            "/api/cluster/connectivity",
            &valid_hdrs,
            "sec-123"
        ));
        assert!(is_dashboard_request_allowed(
            lan_v4,
            "/api/cluster/connectivity/check",
            &valid_hdrs,
            "sec-123"
        ));

        // LAN IP even WITH valid token is STILL blocked from Monitor Dashboard / demo reset!
        assert!(!is_dashboard_request_allowed(
            lan_v4,
            "/api/demo/reset",
            &valid_hdrs,
            "sec-123"
        ));
        assert!(!is_dashboard_request_allowed(
            lan_v4,
            "/api/sync/time",
            &valid_hdrs,
            "sec-123"
        ));

        // CORS origin check allows localhost variants and blocks external sites
        assert!(is_localhost_origin(&HeaderValue::from_static(
            "http://localhost:5173"
        )));
        assert!(is_localhost_origin(&HeaderValue::from_static(
            "http://127.0.0.1:8090"
        )));
        assert!(is_localhost_origin(&HeaderValue::from_static(
            "http://[::1]:5173"
        )));
        assert!(!is_localhost_origin(&HeaderValue::from_static(
            "https://evil.example"
        )));
        assert!(!is_localhost_origin(&HeaderValue::from_static(
            "http://127.0.0.1.evil.com"
        )));
        assert!(!is_localhost_origin(&HeaderValue::from_static(
            "http://192.168.1.50:8080"
        )));

        // Real router integration check over ephemeral localhost TCP socket
        let tmp_dir = std::env::temp_dir().join(format!("monitor-router-{}", Uuid::new_v4()));
        let cfg = MonitorConfig {
            bind_addr: "127.0.0.1:0".into(),
            run_id: "router-test".into(),
            peers: BTreeMap::new(),
            internal_token: "sec-123".into(),
            database_url: "postgres://cinema_app:cinema@127.0.0.1:5432/cinema".into(),
            db_max_connections: 1,
            demo_reset_enabled: true,
            test_mode: true,
            static_dir: None,
            telemetry_dir: tmp_dir.to_string_lossy().to_string(),
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy(&cfg.database_url)
            .expect("lazy pool");
        let state = MonitorState::new(cfg, pool);
        let router = build_router(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });

        let client = reqwest::Client::new();
        // Removed dead route /api/sync/time MUST return 404
        let dead_resp = client
            .get(format!("http://{local_addr}/api/sync/time"))
            .send()
            .await
            .unwrap();
        assert_eq!(dead_resp.status(), reqwest::StatusCode::NOT_FOUND);

        // Localhost origin gets CORS header; evil origin does NOT get Access-Control-Allow-Origin
        let ok_cors = client
            .get(format!("http://{local_addr}/api/cluster/info"))
            .header("origin", "http://localhost:5173")
            .send()
            .await
            .unwrap();
        assert_eq!(ok_cors.status(), reqwest::StatusCode::OK);
        assert_eq!(
            ok_cors
                .headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("http://localhost:5173")
        );

        let evil_cors = client
            .get(format!("http://{local_addr}/api/cluster/info"))
            .header("origin", "https://evil.example")
            .send()
            .await
            .unwrap();
        assert!(evil_cors
            .headers()
            .get("access-control-allow-origin")
            .is_none());

        server.abort();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}

mod app;
mod booking;
mod failure_detector;
mod fault_injector;
mod handlers;
mod storage_client;
mod telemetry;
mod transport;

use app::AppState;
use axum::http::StatusCode;
use axum::routing::{any, get, post};
use axum::{Json, Router};
use serde_json::json;
use shared::{EventKind, NodeConfig};
use std::path::PathBuf;
use std::sync::Arc;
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

    let config = NodeConfig::from_env().expect("valid node configuration");
    let bind_addr = config.bind_addr.clone();
    let static_dir = config.static_dir.clone();
    let node_id = config.node_id;
    let run_id = config.run_id.clone();
    let fault_mode = config.fault_mode;
    let auto_connected = config.auto_connected;

    let state = AppState::new(config);
    failure_detector::spawn_background_loops(Arc::clone(&state));

    if auto_connected {
        state.telemetry.emit(
            run_id.clone(),
            1,
            0,
            EventKind::NodeStarted,
            None,
            None,
            None,
            None,
            json!({ "bind_addr": bind_addr, "fault_mode": fault_mode }),
        );
        state.push_local_log(
            0,
            "STARTED",
            format!(
                "Node {} khởi động tại {} (run_id={}, mode={:?})",
                node_id, bind_addr, run_id, fault_mode
            ),
        );
    } else {
        state.push_local_log(
            0,
            "WAIT_LAN",
            format!(
                "Đang chạy tại {} — mở trình duyệt để chọn Node 1..4 và kết nối tới Laptop 5 (Monitor)",
                bind_addr
            ),
        );
    }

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
        .route("/api/cluster/probe", get(handlers::cluster_probe))
        .route("/api/cluster/connect", post(handlers::cluster_connect))
        .route("/api/node/fault", post(handlers::set_local_fault))
        .route("/api/node/cs/config", post(handlers::set_local_cs_config))
        .route("/api/node/cs/release", post(handlers::release_local_cs))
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
        // Return clean JSON 404 instead of SPA index.html for unknown /api/* or /internal/* routes (#63)
        .route("/api/*path", any(api_not_found))
        .route("/internal/*path", any(api_not_found))
        .layer(CorsLayer::permissive())
        .with_state(Arc::clone(&state));

    if let Some(dir) = static_dir {
        let p = PathBuf::from(&dir);
        if p.exists() {
            let index = p.join("index.html");
            router = router.fallback_service(ServeDir::new(p).fallback(ServeFile::new(index)));
            info!("Serving Booking Client static UI from {}", dir);
        }
    }

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind node listener");
    info!(
        "Distributed Cinema Booking Node {} listening on {} (mode={:?}, run_id={})",
        node_id, bind_addr, fault_mode, run_id
    );
    println!("================================================================================");
    println!(" 🎬 DISTRIBUTED CINEMA — NODE TERMINAL LOG (RICART-AGRAWALA REALTIME)");
    println!(" Định dạng: [ +giây | Node | Epoch | Lamport Clock ] SỰ KIỆN    │ CHI TIẾT");
    println!(
        " Chú thích: 📤 SEND_REQ  ✅ RECV_REPLY  📨 SEND_REPLY  ⏸️ DEFER  🔓 ENTER_CS  🚪 EXIT_CS"
    );
    println!("================================================================================");

    let shutdown = Arc::clone(&state.shutdown_notify);
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = shutdown.notified() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
        })
        .await
        .expect("node server");
}

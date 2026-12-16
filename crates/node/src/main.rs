use node::app::AppState;
use node::{build_router, failure_detector};
use serde_json::json;
use shared::{EventKind, NodeConfig};
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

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

    let router = build_router(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind node listener");
    info!(
        "Distributed Cinema Booking Node {} listening on {} (mode={:?}, run_id={})",
        node_id, bind_addr, fault_mode, run_id
    );
    println!("================================================================================");
    println!(" DISTRIBUTED CINEMA — NODE TERMINAL LOG (RICART-AGRAWALA REALTIME)");
    println!(" Định dạng: [ +giây | Node | Epoch | Lamport Clock ] [SỰ KIỆN   ] | CHI TIẾT");
    println!(" Sự kiện:   SEND_REQ | RECV_REPLY | SEND_REPLY | DEFER | ENTER_CS | EXIT_CS");
    println!("================================================================================");

    let shutdown = Arc::clone(&state.shutdown_notify);
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        tokio::select! {
            _ = shutdown.notified() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
    })
    .await
    .expect("node server");
}

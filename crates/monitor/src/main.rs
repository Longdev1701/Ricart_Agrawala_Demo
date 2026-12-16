use monitor::connectivity::detect_lan_urls;
use monitor::state::MonitorState;
use shared::MonitorConfig;
use sqlx::postgres::PgPoolOptions;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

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
    let max_conns = config.db_max_connections;

    // ONLY Laptop 5 connects locally to PostgreSQL (127.0.0.1:5432 or Docker :5433)
    let pool = PgPoolOptions::new()
        .max_connections(max_conns)
        .acquire_timeout(Duration::from_secs(5))
        .connect_lazy(&config.database_url)
        .expect("valid postgres connection string");

    let state = MonitorState::new(config, pool);
    let router = monitor::build_router(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("bind monitor listener");
    let lan_urls = detect_lan_urls(&bind_addr);
    info!(
        "Distributed Cinema Monitor + Storage Gateway listening on {} (LAN: {:?}, PG pool max={})",
        bind_addr, lan_urls, max_conns
    );

    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
    .expect("monitor server");

    state.flush_jsonl().await;
}

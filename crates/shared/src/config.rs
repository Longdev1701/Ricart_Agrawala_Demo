use crate::models::{CsMode, FaultMode, NodeId};
use std::collections::BTreeMap;
use std::env;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("missing required environment variable: {0}")]
    Missing(&'static str),
    #[error("invalid environment value for {0}: {1}")]
    Invalid(&'static str, String),
}

#[derive(Debug, Clone)]
pub struct PeerEndpoint {
    pub id: NodeId,
    pub base_url: String,
}

/// Parses "2@192.168.1.102:8080,3@http://192.168.1.103:8080"
pub fn parse_peers(raw: &str) -> Result<BTreeMap<NodeId, String>, ConfigError> {
    let mut map = BTreeMap::new();
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some((id_str, addr)) = entry.split_once('@') else {
            return Err(ConfigError::Invalid("PEERS", entry.to_string()));
        };
        let id: NodeId = id_str
            .trim()
            .parse()
            .map_err(|_| ConfigError::Invalid("PEERS", entry.to_string()))?;
        let url = if addr.starts_with("http://") || addr.starts_with("https://") {
            addr.trim_end_matches('/').to_string()
        } else {
            format!("http://{}", addr.trim_end_matches('/'))
        };
        map.insert(id, url);
    }
    Ok(map)
}

/// Booking Node configuration (Laptop 1..4).
/// Intentionally contains NO DATABASE_URL — all DB reads/writes go via Laptop 5 Storage Gateway.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub node_id: NodeId,
    pub bind_addr: String,
    pub run_id: String,
    pub peers: BTreeMap<NodeId, String>,
    pub monitor_url: String,
    pub internal_token: String,
    pub fault_mode: FaultMode,
    pub suspect_timeout_ms: u64,
    pub lease_ttl_ms: u64,
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub demo_fault_controls: bool,
    pub test_mode: bool,
    pub static_dir: Option<String>,
    pub auto_connected: bool,
}

impl NodeConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let _ = dotenvy::dotenv();
        let has_explicit_node_id = env::var("NODE_ID").is_ok();
        let node_id: NodeId = match env::var("NODE_ID") {
            Ok(v) => v
                .parse()
                .map_err(|e| ConfigError::Invalid("NODE_ID", format!("{e}")))?,
            Err(_) => 1,
        };
        if !(1..=4).contains(&node_id) {
            return Err(ConfigError::Invalid("NODE_ID", node_id.to_string()));
        }
        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
        let run_id = env::var("RUN_ID").unwrap_or_else(|_| "demo-001".to_string());
        let mut peers = match env::var("PEERS") {
            Ok(raw) if !raw.trim().is_empty() => parse_peers(&raw)?,
            _ => BTreeMap::new(),
        };
        peers.remove(&node_id);
        let monitor_url = env::var("MONITOR_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8090".to_string())
            .trim_end_matches('/')
            .to_string();
        let internal_token =
            env::var("INTERNAL_TOKEN").unwrap_or_else(|_| "local-dev-secret".to_string());
        let fault_mode = FaultMode::from_env_str(
            &env::var("FAULT_MODE").unwrap_or_else(|_| "STRICT_RA".to_string()),
        );
        let suspect_timeout_ms = env::var("SUSPECT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3000);
        let lease_ttl_ms = env::var("LEASE_TTL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5000);
        let cs_mode =
            CsMode::from_env_str(&env::var("CS_MODE").unwrap_or_else(|_| "AUTO".to_string()));
        let cs_hold_ms = env::var("CS_HOLD_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let demo_fault_controls = env::var("DEMO_FAULT_CONTROLS")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(true);
        let test_mode = env::var("TEST_MODE")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(true);
        let static_dir = env::var("STATIC_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                if std::path::Path::new("frontend/booking/dist").exists() {
                    Some("frontend/booking/dist".to_string())
                } else {
                    None
                }
            });
        let auto_connected = has_explicit_node_id && !peers.is_empty();

        Ok(Self {
            node_id,
            bind_addr,
            run_id,
            peers,
            monitor_url,
            internal_token,
            fault_mode,
            suspect_timeout_ms,
            lease_ttl_ms,
            cs_mode,
            cs_hold_ms,
            demo_fault_controls,
            test_mode,
            static_dir,
            auto_connected,
        })
    }
}

/// Monitor + Stateless Storage Gateway configuration (Laptop 5 ONLY).
#[derive(Debug, Clone)]
pub struct MonitorConfig {
    pub bind_addr: String,
    pub run_id: String,
    pub peers: BTreeMap<NodeId, String>,
    pub internal_token: String,
    pub database_url: String,
    pub db_max_connections: u32,
    pub static_dir: Option<String>,
    pub telemetry_dir: String,
}

impl MonitorConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let _ = dotenvy::dotenv();
        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8090".to_string());
        let run_id = env::var("RUN_ID").unwrap_or_else(|_| "demo-001".to_string());
        let peers = match env::var("PEERS") {
            Ok(raw) if !raw.trim().is_empty() => parse_peers(&raw)?,
            _ => BTreeMap::new(),
        };
        let internal_token =
            env::var("INTERNAL_TOKEN").unwrap_or_else(|_| "local-dev-secret".to_string());
        let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema".to_string()
        });
        let db_max_connections = env::var("DB_MAX_CONNECTIONS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(15);
        let static_dir = env::var("STATIC_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                if std::path::Path::new("frontend/monitor/dist").exists() {
                    Some("frontend/monitor/dist".to_string())
                } else {
                    None
                }
            });
        let telemetry_dir = env::var("TELEMETRY_DIR").unwrap_or_else(|_| "logs".to_string());

        Ok(Self {
            bind_addr,
            run_id,
            peers,
            internal_token,
            database_url,
            db_max_connections,
            static_dir,
            telemetry_dir,
        })
    }
}

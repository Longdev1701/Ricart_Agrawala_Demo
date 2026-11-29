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
        if !(1..=4).contains(&id) {
            return Err(ConfigError::Invalid(
                "PEERS",
                format!("peer id out of 1..=4: {id}"),
            ));
        }
        let addr_trimmed = addr.trim().trim_end_matches('/');
        if addr_trimmed.is_empty() {
            return Err(ConfigError::Invalid("PEERS", entry.to_string()));
        }
        let url = if addr_trimmed.starts_with("http://") || addr_trimmed.starts_with("https://") {
            addr_trimmed.to_string()
        } else {
            format!("http://{addr_trimmed}")
        };
        if map.insert(id, url).is_some() {
            return Err(ConfigError::Invalid(
                "PEERS",
                format!("duplicate peer id: {id}"),
            ));
        }
    }
    Ok(map)
}

fn load_dotenv_strict() -> Result<(), ConfigError> {
    match dotenvy::dotenv() {
        Ok(_) => Ok(()),
        Err(dotenvy::Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(ConfigError::Invalid(".env", format!("{e}"))),
    }
}

fn parse_positive_u64(key: &'static str, default: u64, min: u64) -> Result<u64, ConfigError> {
    match env::var(key) {
        Ok(raw) => {
            let v: u64 = raw
                .trim()
                .parse()
                .map_err(|_| ConfigError::Invalid(key, raw.clone()))?;
            if v < min {
                return Err(ConfigError::Invalid(key, format!("{v} < minimum {min}")));
            }
            Ok(v)
        }
        Err(_) => Ok(default),
    }
}

fn normalize_http_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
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
        load_dotenv_strict()?;
        let has_explicit_node_id = env::var("NODE_ID").is_ok();
        let node_id: NodeId = match env::var("NODE_ID") {
            Ok(v) => v
                .trim()
                .parse()
                .map_err(|e| ConfigError::Invalid("NODE_ID", format!("{e}")))?,
            Err(_) => 1,
        };
        if !(1..=4).contains(&node_id) {
            return Err(ConfigError::Invalid("NODE_ID", node_id.to_string()));
        }
        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
        let run_id = env::var("RUN_ID").unwrap_or_else(|_| "demo-001".to_string());
        if run_id.trim().is_empty() {
            return Err(ConfigError::Invalid("RUN_ID", "must not be empty".into()));
        }
        let mut peers = match env::var("PEERS") {
            Ok(raw) if !raw.trim().is_empty() => parse_peers(&raw)?,
            _ => BTreeMap::new(),
        };
        peers.remove(&node_id);
        let monitor_url = normalize_http_url(
            &env::var("MONITOR_URL").unwrap_or_else(|_| "http://127.0.0.1:8090".to_string()),
        );
        let internal_token =
            env::var("INTERNAL_TOKEN").unwrap_or_else(|_| "local-dev-secret".to_string());
        if internal_token.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "INTERNAL_TOKEN",
                "must not be empty".into(),
            ));
        }
        let fault_mode = match env::var("FAULT_MODE") {
            Ok(v) => FaultMode::try_from_env_str(&v)
                .map_err(|e| ConfigError::Invalid("FAULT_MODE", e))?,
            Err(_) => FaultMode::StrictRa,
        };
        let suspect_timeout_ms = parse_positive_u64("SUSPECT_TIMEOUT_MS", 3000, 500)?;
        let lease_ttl_ms = parse_positive_u64("LEASE_TTL_MS", 5000, 500)?;
        let cs_mode = match env::var("CS_MODE") {
            Ok(v) => {
                CsMode::try_from_env_str(&v).map_err(|e| ConfigError::Invalid("CS_MODE", e))?
            }
            Err(_) => CsMode::Auto,
        };
        let cs_hold_ms = parse_positive_u64("CS_HOLD_MS", 0, 0)?;
        let demo_fault_controls = env::var("DEMO_FAULT_CONTROLS")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(true);
        let test_mode = env::var("TEST_MODE")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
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
    pub demo_reset_enabled: bool,
    pub test_mode: bool,
    pub static_dir: Option<String>,
    pub telemetry_dir: String,
}

impl MonitorConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        load_dotenv_strict()?;
        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8090".to_string());
        let run_id = env::var("RUN_ID").unwrap_or_else(|_| "demo-001".to_string());
        if run_id.trim().is_empty() {
            return Err(ConfigError::Invalid("RUN_ID", "must not be empty".into()));
        }
        let peers = match env::var("PEERS") {
            Ok(raw) if !raw.trim().is_empty() => parse_peers(&raw)?,
            _ => BTreeMap::new(),
        };
        let internal_token =
            env::var("INTERNAL_TOKEN").unwrap_or_else(|_| "local-dev-secret".to_string());
        if internal_token.trim().is_empty() {
            return Err(ConfigError::Invalid(
                "INTERNAL_TOKEN",
                "must not be empty".into(),
            ));
        }
        let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| {
            "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema".to_string()
        });
        let db_max_connections = parse_positive_u64("DB_MAX_CONNECTIONS", 15, 1)? as u32;
        let demo_reset_enabled = env::var("DEMO_RESET_ENABLED")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(true);
        let test_mode = env::var("TEST_MODE")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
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
            demo_reset_enabled,
            test_mode,
            static_dir,
            telemetry_dir,
        })
    }
}

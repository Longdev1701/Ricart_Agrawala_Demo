use crate::models::{is_valid_node_id, CsMode, FaultMode, NodeId, MAX_NODE_ID};
use std::collections::BTreeMap;
use std::env;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("invalid environment value for {0}: {1}")]
    Invalid(&'static str, String),
}

/// Normalizes an HTTP/HTTPS URL by trimming whitespace and trailing slashes, prepending
/// `http://` when no scheme is provided, and rejecting empty strings, missing hosts, or
/// non-HTTP(S) schemes.
pub fn normalize_http_url(raw: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ConfigError::Invalid("URL", "must not be empty".into()));
    }
    let (scheme, rest) = if let Some(rest) = trimmed.strip_prefix("http://") {
        ("http://", rest)
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        ("https://", rest)
    } else if trimmed.contains("://") {
        return Err(ConfigError::Invalid(
            "URL",
            format!("unsupported scheme in '{raw}' (expected http:// or https://)"),
        ));
    } else {
        ("http://", trimmed)
    };
    let host_and_path = rest.trim_end_matches('/');
    if host_and_path.is_empty() {
        return Err(ConfigError::Invalid(
            "URL",
            format!("missing host in '{raw}'"),
        ));
    }
    Ok(format!("{scheme}{host_and_path}"))
}

/// Parses `"2@192.168.1.102:8080,3@http://192.168.1.103:8080"`.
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
        if !is_valid_node_id(id) {
            return Err(ConfigError::Invalid(
                "PEERS",
                format!("peer id out of 1..={MAX_NODE_ID}: {id}"),
            ));
        }
        let url = normalize_http_url(addr)
            .map_err(|_| ConfigError::Invalid("PEERS", entry.to_string()))?;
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

/// Reads an optional environment variable, treating missing or empty/whitespace-only values as
/// `Ok(None)` while propagating `VarError::NotUnicode` as `Err(ConfigError::Invalid)`.
fn read_env_opt<F>(lookup: &F, key: &'static str) -> Result<Option<String>, ConfigError>
where
    F: Fn(&str) -> Result<String, env::VarError>,
{
    match lookup(key) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err(ConfigError::Invalid(key, "value is not valid UTF-8".into()))
        }
    }
}

/// Reads a string environment variable that has a default when unset (`NotPresent`),
/// but rejects explicitly set empty/whitespace values and non-Unicode values.
fn read_env_non_empty_or_default<F>(
    lookup: &F,
    key: &'static str,
    default: &str,
) -> Result<String, ConfigError>
where
    F: Fn(&str) -> Result<String, env::VarError>,
{
    match lookup(key) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                Err(ConfigError::Invalid(key, "must not be empty".into()))
            } else {
                Ok(trimmed.to_string())
            }
        }
        Err(env::VarError::NotPresent) => Ok(default.to_string()),
        Err(env::VarError::NotUnicode(_)) => {
            Err(ConfigError::Invalid(key, "value is not valid UTF-8".into()))
        }
    }
}

fn parse_bounded_u64<F>(
    lookup: &F,
    key: &'static str,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, ConfigError>
where
    F: Fn(&str) -> Result<String, env::VarError>,
{
    match read_env_opt(lookup, key)? {
        Some(raw) => {
            let v: u64 = raw
                .parse()
                .map_err(|_| ConfigError::Invalid(key, raw.clone()))?;
            if v < min || v > max {
                return Err(ConfigError::Invalid(
                    key,
                    format!("{v} out of range {min}..={max}"),
                ));
            }
            Ok(v)
        }
        None => Ok(default),
    }
}

fn parse_bool<F>(lookup: &F, key: &'static str, default: bool) -> Result<bool, ConfigError>
where
    F: Fn(&str) -> Result<String, env::VarError>,
{
    match read_env_opt(lookup, key)? {
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(true),
            "false" | "0" | "no" => Ok(false),
            _ => Err(ConfigError::Invalid(
                key,
                format!("invalid boolean '{raw}' (expected true|1|yes|false|0|no)"),
            )),
        },
        None => Ok(default),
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
        Self::from_lookup(|k| env::var(k))
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Result<String, env::VarError>,
    {
        let explicit_node_id = read_env_opt(&lookup, "NODE_ID")?;
        let has_explicit_node_id = explicit_node_id.is_some();
        let node_id: NodeId = match explicit_node_id {
            Some(v) => v
                .parse()
                .map_err(|e| ConfigError::Invalid("NODE_ID", format!("{e}")))?,
            None => 1,
        };
        if !is_valid_node_id(node_id) {
            return Err(ConfigError::Invalid(
                "NODE_ID",
                format!("{node_id} out of 1..={MAX_NODE_ID}"),
            ));
        }

        let bind_addr =
            read_env_opt(&lookup, "BIND_ADDR")?.unwrap_or_else(|| "0.0.0.0:8080".to_string());
        let run_id = read_env_non_empty_or_default(&lookup, "RUN_ID", "demo-001")?;

        let mut peers = match read_env_opt(&lookup, "PEERS")? {
            Some(raw) => parse_peers(&raw)?,
            None => BTreeMap::new(),
        };
        peers.remove(&node_id);

        let monitor_url = match read_env_opt(&lookup, "MONITOR_URL")? {
            Some(raw) => normalize_http_url(&raw).map_err(|e| match e {
                ConfigError::Invalid(_, msg) => ConfigError::Invalid("MONITOR_URL", msg),
            })?,
            None => "http://127.0.0.1:8090".to_string(),
        };

        let internal_token =
            read_env_non_empty_or_default(&lookup, "INTERNAL_TOKEN", "local-dev-secret")?;

        let fault_mode = match read_env_opt(&lookup, "FAULT_MODE")? {
            Some(v) => FaultMode::try_from_env_str(&v)
                .map_err(|e| ConfigError::Invalid("FAULT_MODE", e))?,
            None => FaultMode::StrictRa,
        };
        let suspect_timeout_ms =
            parse_bounded_u64(&lookup, "SUSPECT_TIMEOUT_MS", 3000, 500, 60_000)?;
        let lease_ttl_ms = parse_bounded_u64(&lookup, "LEASE_TTL_MS", 5000, 500, 120_000)?;
        let cs_mode = match read_env_opt(&lookup, "CS_MODE")? {
            Some(v) => {
                CsMode::try_from_env_str(&v).map_err(|e| ConfigError::Invalid("CS_MODE", e))?
            }
            None => CsMode::Auto,
        };
        let cs_hold_ms = parse_bounded_u64(&lookup, "CS_HOLD_MS", 0, 0, 60_000)?;
        let demo_fault_controls = parse_bool(&lookup, "DEMO_FAULT_CONTROLS", true)?;
        let test_mode = parse_bool(&lookup, "TEST_MODE", false)?;
        let static_dir = read_env_opt(&lookup, "STATIC_DIR")?.or_else(|| {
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
        Self::from_lookup(|k| env::var(k))
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Result<String, env::VarError>,
    {
        let bind_addr =
            read_env_opt(&lookup, "BIND_ADDR")?.unwrap_or_else(|| "0.0.0.0:8090".to_string());
        let run_id = read_env_non_empty_or_default(&lookup, "RUN_ID", "demo-001")?;
        let peers = match read_env_opt(&lookup, "PEERS")? {
            Some(raw) => parse_peers(&raw)?,
            None => BTreeMap::new(),
        };
        let internal_token =
            read_env_non_empty_or_default(&lookup, "INTERNAL_TOKEN", "local-dev-secret")?;
        let database_url = read_env_opt(&lookup, "DATABASE_URL")?.unwrap_or_else(|| {
            "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema".to_string()
        });
        let db_max_connections_u64 = parse_bounded_u64(&lookup, "DB_MAX_CONNECTIONS", 15, 1, 1000)?;
        let db_max_connections = u32::try_from(db_max_connections_u64)
            .map_err(|_| ConfigError::Invalid("DB_MAX_CONNECTIONS", "u32 overflow".into()))?;
        let demo_reset_enabled = parse_bool(&lookup, "DEMO_RESET_ENABLED", true)?;
        let test_mode = parse_bool(&lookup, "TEST_MODE", false)?;
        let static_dir = read_env_opt(&lookup, "STATIC_DIR")?.or_else(|| {
            if std::path::Path::new("frontend/monitor/dist").exists() {
                Some("frontend/monitor/dist".to_string())
            } else {
                None
            }
        });
        let telemetry_dir =
            read_env_opt(&lookup, "TELEMETRY_DIR")?.unwrap_or_else(|| "logs".to_string());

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::ffi::OsString;

    fn map_lookup(
        pairs: &[(&str, &str)],
    ) -> impl Fn(&str) -> Result<String, env::VarError> + 'static {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| match map.get(key) {
            Some(v) => Ok(v.clone()),
            None => Err(env::VarError::NotPresent),
        }
    }

    #[test]
    fn normalize_http_url_validates_and_normalizes() {
        assert_eq!(
            normalize_http_url("192.168.1.105:8090/").unwrap(),
            "http://192.168.1.105:8090"
        );
        assert_eq!(
            normalize_http_url("  https://monitor.lan:8090/// ").unwrap(),
            "https://monitor.lan:8090"
        );
        assert!(matches!(
            normalize_http_url(""),
            Err(ConfigError::Invalid(_, _))
        ));
        assert!(matches!(
            normalize_http_url("   "),
            Err(ConfigError::Invalid(_, _))
        ));
        assert!(matches!(
            normalize_http_url("http://"),
            Err(ConfigError::Invalid(_, _))
        ));
        assert!(matches!(
            normalize_http_url("https:///"),
            Err(ConfigError::Invalid(_, _))
        ));
        assert!(matches!(
            normalize_http_url("///"),
            Err(ConfigError::Invalid(_, _))
        ));
        assert!(matches!(
            normalize_http_url("ftp://192.168.1.105:8090"),
            Err(ConfigError::Invalid(_, _))
        ));
    }

    #[test]
    fn parse_peers_handles_valid_and_rejects_malformed_inputs() {
        let parsed = parse_peers("2@192.168.1.102:8080/, 3@https://192.168.1.103:8080").unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[&2], "http://192.168.1.102:8080");
        assert_eq!(parsed[&3], "https://192.168.1.103:8080");

        assert!(parse_peers("2-192.168.1.102:8080").is_err());
        assert!(parse_peers("0@192.168.1.100:8080").is_err());
        assert!(parse_peers("5@192.168.1.105:8080").is_err());
        assert!(parse_peers("2@").is_err());
        assert!(parse_peers("2@192.168.1.102:8080,2@192.168.1.103:8080").is_err());
    }

    #[test]
    fn empty_env_vars_fall_back_to_defaults_cleanly() {
        let node = NodeConfig::from_lookup(map_lookup(&[
            ("NODE_ID", ""),
            ("BIND_ADDR", "   "),
            ("MONITOR_URL", ""),
            ("PEERS", ""),
            ("FAULT_MODE", ""),
            ("CS_MODE", ""),
            ("DEMO_FAULT_CONTROLS", ""),
            ("TEST_MODE", ""),
        ]))
        .expect("empty optional vars should use defaults");
        assert_eq!(node.node_id, 1);
        assert_eq!(node.bind_addr, "0.0.0.0:8080");
        assert_eq!(node.monitor_url, "http://127.0.0.1:8090");
        assert_eq!(node.fault_mode, FaultMode::StrictRa);
        assert_eq!(node.cs_mode, CsMode::Auto);
        assert!(node.demo_fault_controls);
        assert!(!node.test_mode);
        assert!(!node.auto_connected);

        let monitor = MonitorConfig::from_lookup(map_lookup(&[
            ("BIND_ADDR", ""),
            ("DATABASE_URL", "   "),
            ("TELEMETRY_DIR", ""),
            ("DB_MAX_CONNECTIONS", ""),
            ("DEMO_RESET_ENABLED", ""),
        ]))
        .expect("empty optional monitor vars should use defaults");
        assert_eq!(monitor.bind_addr, "0.0.0.0:8090");
        assert_eq!(
            monitor.database_url,
            "postgres://cinema_app:cinema_local_dev@127.0.0.1:5432/cinema"
        );
        assert_eq!(monitor.telemetry_dir, "logs");
        assert_eq!(monitor.db_max_connections, 15);
        assert!(monitor.demo_reset_enabled);
    }

    #[test]
    fn strict_bool_parser_accepts_valid_and_rejects_typos() {
        let ok = NodeConfig::from_lookup(map_lookup(&[
            ("DEMO_FAULT_CONTROLS", "no"),
            ("TEST_MODE", "Yes"),
        ]))
        .expect("yes/no booleans valid");
        assert!(!ok.demo_fault_controls);
        assert!(ok.test_mode);

        let err = NodeConfig::from_lookup(map_lookup(&[("DEMO_FAULT_CONTROLS", "truu")]))
            .expect_err("typo must fail");
        assert!(matches!(
            err,
            ConfigError::Invalid("DEMO_FAULT_CONTROLS", _)
        ));

        let err2 = MonitorConfig::from_lookup(map_lookup(&[("TEST_MODE", "2")]))
            .expect_err("non-bool must fail");
        assert!(matches!(err2, ConfigError::Invalid("TEST_MODE", _)));
    }

    #[test]
    fn db_max_connections_prevents_u32_truncation_and_bounds_check() {
        let ok = MonitorConfig::from_lookup(map_lookup(&[("DB_MAX_CONNECTIONS", "1000")]))
            .expect("1000 is within bound");
        assert_eq!(ok.db_max_connections, 1000);

        // 1 << 32 would truncate to 0 with `as u32`!
        let trunc = MonitorConfig::from_lookup(map_lookup(&[("DB_MAX_CONNECTIONS", "4294967296")]))
            .expect_err("u32 truncation must be rejected");
        assert!(matches!(
            trunc,
            ConfigError::Invalid("DB_MAX_CONNECTIONS", _)
        ));

        let over = MonitorConfig::from_lookup(map_lookup(&[("DB_MAX_CONNECTIONS", "1001")]))
            .expect_err("> 1000 must be rejected");
        assert!(matches!(
            over,
            ConfigError::Invalid("DB_MAX_CONNECTIONS", _)
        ));

        let zero = MonitorConfig::from_lookup(map_lookup(&[("DB_MAX_CONNECTIONS", "0")]))
            .expect_err("0 must be rejected");
        assert!(matches!(
            zero,
            ConfigError::Invalid("DB_MAX_CONNECTIONS", _)
        ));
    }

    #[test]
    fn non_unicode_env_var_is_not_silently_swallowed() {
        let err = NodeConfig::from_lookup(|key| {
            if key == "SUSPECT_TIMEOUT_MS" {
                Err(env::VarError::NotUnicode(OsString::from("bad")))
            } else {
                Err(env::VarError::NotPresent)
            }
        })
        .expect_err("NotUnicode must return ConfigError::Invalid");
        assert!(matches!(err, ConfigError::Invalid("SUSPECT_TIMEOUT_MS", _)));
    }
}

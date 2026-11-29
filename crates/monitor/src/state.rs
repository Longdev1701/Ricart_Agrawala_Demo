use crate::projection::RunProjection;
use crate::sync_hub::SyncHub;
use reqwest::Client;
use serde_json::Value;
use shared::{ConnectivityReportDto, CsMode, FaultMode, MonitorConfig, NodeId};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Instant;
use tokio::sync::{broadcast, mpsc, Barrier, Mutex as AsyncMutex, RwLock};
use tracing::error;

pub const MAX_RUNS_IN_RAM: usize = 8;

/// Poison-resilient mutex helper (#64).
pub fn lock_or_recover<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub struct RunStore {
    pub map: HashMap<String, RunProjection>,
    order: VecDeque<String>,
}

impl RunStore {
    pub fn new(initial_run_id: String) -> Self {
        let mut map = HashMap::new();
        map.insert(
            initial_run_id.clone(),
            RunProjection::new(initial_run_id.clone()),
        );
        let mut order = VecDeque::new();
        order.push_back(initial_run_id);
        Self { map, order }
    }

    pub fn get(&self, run_id: &str) -> Option<&RunProjection> {
        self.map.get(run_id)
    }

    pub fn get_mut(&mut self, run_id: &str) -> Option<&mut RunProjection> {
        self.map.get_mut(run_id)
    }

    pub fn insert_fresh(&mut self, run_id: String) -> &mut RunProjection {
        self.map
            .insert(run_id.clone(), RunProjection::new(run_id.clone()));
        self.touch_order(&run_id);
        self.evict_if_needed(&run_id);
        self.map.get_mut(&run_id).expect("just inserted")
    }

    pub fn get_or_insert(&mut self, run_id: &str) -> &mut RunProjection {
        if !self.map.contains_key(run_id) {
            self.map
                .insert(run_id.to_string(), RunProjection::new(run_id.to_string()));
            self.touch_order(run_id);
            self.evict_if_needed(run_id);
        }
        self.map.get_mut(run_id).expect("exists")
    }

    fn touch_order(&mut self, run_id: &str) {
        self.order.retain(|r| r != run_id);
        self.order.push_back(run_id.to_string());
    }

    fn evict_if_needed(&mut self, keep_run_id: &str) {
        while self.map.len() > MAX_RUNS_IN_RAM {
            if let Some(oldest) = self.order.pop_front() {
                if oldest == keep_run_id {
                    self.order.push_back(oldest);
                    break;
                }
                self.map.remove(&oldest);
            } else {
                break;
            }
        }
    }
}

pub struct MonitorState {
    pub config: MonitorConfig,
    pub pool: PgPool,
    pub http: Client,
    pub peers: RwLock<BTreeMap<NodeId, String>>,
    pub peer_labels: RwLock<BTreeMap<NodeId, String>>,
    /// Real timestamp of the last Heartbeat received per Node (for accurate `last_heartbeat_ms_ago` #71).
    pub peer_last_hb: RwLock<HashMap<NodeId, Instant>>,
    pub peers_version: AtomicU64,
    pub expected_run_id: RwLock<String>,
    pub current_fault_mode: RwLock<FaultMode>,
    pub current_cs_mode: RwLock<CsMode>,
    pub current_cs_hold_ms: AtomicU64,
    pub current_lease_ttl_ms: AtomicU64,
    pub ingest_enabled: AtomicBool,
    pub runs: StdMutex<RunStore>,
    /// Bounded non-blocking JSONL persistence channel backed by `spawn_blocking` (#46).
    pub jsonl_tx: mpsc::Sender<(String, Vec<String>)>,
    pub ws_tx: broadcast::Sender<String>,
    /// Serializes `/api/demo/reset` requests (#29).
    pub demo_reset_lock: AsyncMutex<()>,
    /// Serializes `/internal/cluster/register` slot checks (#37).
    pub register_lock: AsyncMutex<()>,
    /// Short TTL cache for `GET /api/cluster/connectivity` (#52).
    pub connectivity_cache: RwLock<Option<(Instant, ConnectivityReportDto)>>,
    /// Optional barrier ONLY for RA_OFF sandbox demonstration (TC17).
    pub sandbox_barriers: AsyncMutex<HashMap<String, Arc<Barrier>>>,
    /// Lightweight browser-extension clock & click sync hub (purely test harness, zero RA role).
    pub sync_hub: SyncHub,
}

impl MonitorState {
    pub fn new(config: MonitorConfig, pool: PgPool) -> Arc<Self> {
        let http = Client::builder()
            .pool_max_idle_per_host(16)
            .build()
            .expect("reqwest client");
        let (ws_tx, _) = broadcast::channel(512);
        let run_id = config.run_id.clone();
        let initial_peers = config.peers.clone();
        let telemetry_dir = config.telemetry_dir.clone();

        // Spawn dedicated non-blocking JSONL file writer (#46)
        let (jsonl_tx, mut jsonl_rx) = mpsc::channel::<(String, Vec<String>)>(512);
        tokio::spawn(async move {
            while let Some((rid, lines)) = jsonl_rx.recv().await {
                let dir = telemetry_dir.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    write_jsonl_lines(&dir, &rid, &lines);
                })
                .await;
            }
        });

        Arc::new(Self {
            config,
            pool,
            http,
            peers: RwLock::new(initial_peers),
            peer_labels: RwLock::new(BTreeMap::new()),
            peer_last_hb: RwLock::new(HashMap::new()),
            peers_version: AtomicU64::new(1),
            expected_run_id: RwLock::new(run_id.clone()),
            current_fault_mode: RwLock::new(FaultMode::StrictRa),
            current_cs_mode: RwLock::new(CsMode::Auto),
            current_cs_hold_ms: AtomicU64::new(0),
            current_lease_ttl_ms: AtomicU64::new(5000),
            ingest_enabled: AtomicBool::new(true),
            runs: StdMutex::new(RunStore::new(run_id)),
            jsonl_tx,
            ws_tx,
            demo_reset_lock: AsyncMutex::new(()),
            register_lock: AsyncMutex::new(()),
            connectivity_cache: RwLock::new(None),
            sandbox_barriers: AsyncMutex::new(HashMap::new()),
            sync_hub: SyncHub::new(),
        })
    }

    pub fn broadcast_ws(&self, payload: &Value) {
        if let Ok(txt) = serde_json::to_string(payload) {
            let _ = self.ws_tx.send(txt);
        }
    }
}

fn write_jsonl_lines(telemetry_dir: &str, run_id: &str, lines: &[String]) {
    if run_id.trim().is_empty() || lines.is_empty() {
        return;
    }
    let dir = PathBuf::from(telemetry_dir);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        error!("jsonl_dir_create_failed: {e}");
        return;
    }
    let safe_name: String = run_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe_name.is_empty() {
        return;
    }
    let path = dir.join(format!("{safe_name}.jsonl"));
    match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(mut file) => {
            for line in lines {
                if let Err(e) = writeln!(file, "{line}") {
                    error!("jsonl_write_failed path={:?}: {e}", path);
                    break;
                }
            }
        }
        Err(e) => {
            error!("jsonl_open_failed path={:?}: {e}", path);
        }
    }
}

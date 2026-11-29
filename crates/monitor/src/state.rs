use crate::projection::RunProjection;
use reqwest::Client;
use serde_json::Value;
use shared::{CsMode, FaultMode, MonitorConfig, NodeId};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::{broadcast, Barrier, Mutex as AsyncMutex, RwLock};

pub struct MonitorState {
    pub config: MonitorConfig,
    pub pool: PgPool,
    pub http: Client,
    pub peers: RwLock<BTreeMap<NodeId, String>>,
    pub peer_labels: RwLock<BTreeMap<NodeId, String>>,
    pub expected_run_id: RwLock<String>,
    pub current_fault_mode: RwLock<FaultMode>,
    pub current_cs_mode: RwLock<CsMode>,
    pub current_cs_hold_ms: AtomicU64,
    pub current_lease_ttl_ms: AtomicU64,
    pub ingest_enabled: AtomicBool,
    pub runs: StdMutex<HashMap<String, RunProjection>>,
    pub log_file_lock: StdMutex<()>,
    pub ws_tx: broadcast::Sender<String>,
    /// Optional barrier ONLY for RA_OFF sandbox demonstration (TC17).
    pub sandbox_barriers: AsyncMutex<HashMap<String, Arc<Barrier>>>,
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
        let mut runs = HashMap::new();
        runs.insert(run_id.clone(), RunProjection::new(run_id.clone()));

        Arc::new(Self {
            config,
            pool,
            http,
            peers: RwLock::new(initial_peers),
            peer_labels: RwLock::new(BTreeMap::new()),
            expected_run_id: RwLock::new(run_id),
            current_fault_mode: RwLock::new(FaultMode::StrictRa),
            current_cs_mode: RwLock::new(CsMode::Auto),
            current_cs_hold_ms: AtomicU64::new(0),
            current_lease_ttl_ms: AtomicU64::new(5000),
            ingest_enabled: AtomicBool::new(true),
            runs: StdMutex::new(runs),
            log_file_lock: StdMutex::new(()),
            ws_tx,
            sandbox_barriers: AsyncMutex::new(HashMap::new()),
        })
    }

    pub fn broadcast_ws(&self, payload: &Value) {
        if let Ok(txt) = serde_json::to_string(payload) {
            let _ = self.ws_tx.send(txt);
        }
    }
}

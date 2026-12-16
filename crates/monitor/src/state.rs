use crate::projection::RunProjection;
use crate::sync_hub::SyncHub;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use reqwest::Client;
use serde_json::{json, Value};
use shared::{
    ConnectivityReportDto, CsMode, FaultMode, MonitorConfig, NodeId, INTERNAL_TOKEN_HEADER,
};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc, oneshot, Mutex as AsyncMutex, Notify, RwLock};
use tracing::error;

pub const MAX_RUNS_IN_RAM: usize = 8;

/// Poison-resilient mutex helper (#64).
pub fn lock_or_recover<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Returns true iff `headers` carries an exact match for a non-empty `expected` internal token.
pub fn has_valid_internal_token(headers: &HeaderMap, expected: &str) -> bool {
    !expected.trim().is_empty()
        && headers
            .get(INTERNAL_TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            == Some(expected)
}

/// Shared internal-token validation helper used across collector, storage_api, and connectivity.
pub fn check_internal_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<Value>)> {
    if has_valid_internal_token(headers, expected) {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
}

/// RAII guard that keeps `reset_in_progress` set to `true` for the full duration of a demo reset
/// and always resets it to `false` on drop (even on early returns or panics).
pub struct ResetInProgressGuard<'a> {
    flag: &'a AtomicBool,
}

impl<'a> ResetInProgressGuard<'a> {
    pub fn acquire(flag: &'a AtomicBool) -> Self {
        flag.store(true, Ordering::SeqCst);
        Self { flag }
    }
}

impl Drop for ResetInProgressGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::SeqCst);
    }
}

/// Cancel-safe barrier for RA_OFF sandbox demonstration (TC17).
/// Unlike `tokio::sync::Barrier`, dropping a timed-out or cancelled waiter never poisons the
/// barrier for other arriving participants.
pub struct SandboxBarrier {
    arrived: AtomicUsize,
    target: usize,
    notify: Notify,
}

impl SandboxBarrier {
    pub fn new(target: usize) -> Self {
        Self {
            arrived: AtomicUsize::new(0),
            target: target.max(1),
            notify: Notify::new(),
        }
    }

    pub async fn wait_with_timeout(&self, timeout: Duration) -> bool {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let prev = self.arrived.fetch_add(1, Ordering::AcqRel);
        if prev + 1 >= self.target {
            self.notify.notify_waiters();
            return true;
        }
        if self.arrived.load(Ordering::Acquire) >= self.target {
            return true;
        }
        tokio::time::timeout(timeout, notified).await.is_ok()
    }
}

/// Commands processed FIFO by the dedicated non-blocking JSONL persistence worker.
pub enum JsonlCommand {
    Append {
        run_id: String,
        lines: Vec<String>,
    },
    Truncate {
        run_id: String,
        ack: oneshot::Sender<()>,
    },
    Flush {
        ack: oneshot::Sender<()>,
    },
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

    pub fn insert_fresh(&mut self, run_id: String, expected_run_id: &str) -> &mut RunProjection {
        self.map
            .insert(run_id.clone(), RunProjection::new(run_id.clone()));
        self.touch_order(&run_id);
        self.evict_if_needed(&run_id, expected_run_id);
        self.map.get_mut(&run_id).expect("just inserted")
    }

    pub fn get_or_insert(&mut self, run_id: &str, expected_run_id: &str) -> &mut RunProjection {
        if !self.map.contains_key(run_id) {
            self.map
                .insert(run_id.to_string(), RunProjection::new(run_id.to_string()));
            self.touch_order(run_id);
            self.evict_if_needed(run_id, expected_run_id);
        }
        self.map.get_mut(run_id).expect("exists")
    }

    fn touch_order(&mut self, run_id: &str) {
        self.order.retain(|r| r != run_id);
        self.order.push_back(run_id.to_string());
    }

    fn evict_if_needed(&mut self, keep_run_id: &str, expected_run_id: &str) {
        let max_scan = self.order.len();
        let mut scanned = 0usize;
        while self.map.len() > MAX_RUNS_IN_RAM && scanned < max_scan {
            scanned += 1;
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if oldest == keep_run_id || oldest == expected_run_id {
                self.order.push_back(oldest);
                continue;
            }
            self.map.remove(&oldest);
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
    /// True while `/api/demo/reset` is draining/truncating so booking writes reject cleanly with 503.
    pub reset_in_progress: AtomicBool,
    pub runs: StdMutex<RunStore>,
    /// Bounded non-blocking JSONL persistence channel backed by `spawn_blocking` (#46).
    pub jsonl_tx: mpsc::Sender<JsonlCommand>,
    pub ws_tx: broadcast::Sender<String>,
    /// Serializes `/api/demo/reset` requests (#29).
    pub demo_reset_lock: AsyncMutex<()>,
    /// Serializes `/api/demo/sandbox-run` requests so concurrent clicks do not wipe each other's barriers.
    pub sandbox_run_lock: AsyncMutex<()>,
    /// Serializes `/internal/cluster/register` slot checks (#37).
    pub register_lock: AsyncMutex<()>,
    /// Short TTL cache for `GET /api/cluster/connectivity` (#52).
    pub connectivity_cache: RwLock<Option<(Instant, ConnectivityReportDto)>>,
    /// Cancel-safe barrier ONLY for RA_OFF sandbox demonstration (TC17), keyed by (run_id, showtime_id, seat_id).
    pub sandbox_barriers: AsyncMutex<HashMap<(String, i64, i64), Arc<SandboxBarrier>>>,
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

        // Spawn dedicated non-blocking JSONL file writer (#46) with FIFO flush & truncate support.
        let (jsonl_tx, mut jsonl_rx) = mpsc::channel::<JsonlCommand>(512);
        tokio::spawn(async move {
            while let Some(cmd) = jsonl_rx.recv().await {
                match cmd {
                    JsonlCommand::Append { run_id: rid, lines } => {
                        let dir = telemetry_dir.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            write_jsonl_lines(&dir, &rid, &lines);
                        })
                        .await;
                    }
                    JsonlCommand::Truncate { run_id: rid, ack } => {
                        let dir = telemetry_dir.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            truncate_jsonl_file(&dir, &rid);
                        })
                        .await;
                        let _ = ack.send(());
                    }
                    JsonlCommand::Flush { ack } => {
                        let _ = ack.send(());
                    }
                }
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
            reset_in_progress: AtomicBool::new(false),
            runs: StdMutex::new(RunStore::new(run_id)),
            jsonl_tx,
            ws_tx,
            demo_reset_lock: AsyncMutex::new(()),
            sandbox_run_lock: AsyncMutex::new(()),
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

    /// Waits for all previously queued JSONL writes to hit disk (bounded timeout).
    pub async fn flush_jsonl(&self) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self
            .jsonl_tx
            .send_timeout(JsonlCommand::Flush { ack: ack_tx }, Duration::from_secs(2))
            .await
            .is_ok()
        {
            let _ = tokio::time::timeout(Duration::from_secs(2), ack_rx).await;
        }
    }

    /// Truncates any existing JSONL file for `run_id` in FIFO order (used on same-run_id demo reset).
    pub async fn truncate_jsonl(&self, run_id: &str) {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self
            .jsonl_tx
            .send_timeout(
                JsonlCommand::Truncate {
                    run_id: run_id.to_string(),
                    ack: ack_tx,
                },
                Duration::from_secs(1),
            )
            .await
            .is_ok()
        {
            let _ = tokio::time::timeout(Duration::from_secs(1), ack_rx).await;
        }
    }
}

fn is_windows_reserved_stem(s: &str) -> bool {
    let upper = s.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

/// Unambiguous, injective percent-encoding for `run_id` filenames:
/// leaves `[A-Za-z0-9-_]` readable and percent-encodes every other byte (including `%`, `/`, `.`)
/// so distinct run IDs like `demo/01` and `demo_01` never collide and path traversal is impossible.
pub fn encode_run_id_filename(run_id: &str) -> Option<String> {
    let trimmed = run_id.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(trimmed.len());
    for (idx, &b) in trimmed.as_bytes().iter().enumerate() {
        let safe = b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
        if safe && !(idx == 0 && is_windows_reserved_stem(trimmed)) {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    Some(out)
}

/// Returns the deterministic on-disk JSONL file path for `run_id`.
pub fn jsonl_path_for_run(telemetry_dir: &str, run_id: &str) -> Option<PathBuf> {
    let encoded = encode_run_id_filename(run_id)?;
    Some(PathBuf::from(telemetry_dir).join(format!("{encoded}.jsonl")))
}

fn truncate_jsonl_file(telemetry_dir: &str, run_id: &str) {
    let Some(path) = jsonl_path_for_run(telemetry_dir, run_id) else {
        return;
    };
    if !path.exists() {
        return;
    }
    if let Err(e) = OpenOptions::new().write(true).truncate(true).open(&path) {
        error!("jsonl_truncate_failed path={:?}: {e}", path);
    }
}

fn write_jsonl_lines(telemetry_dir: &str, run_id: &str, lines: &[String]) {
    if lines.is_empty() {
        return;
    }
    let Some(path) = jsonl_path_for_run(telemetry_dir, run_id) else {
        return;
    };
    let dir = PathBuf::from(telemetry_dir);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        error!("jsonl_dir_create_failed: {e}");
        return;
    }
    match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(mut file) => {
            for line in lines {
                if let Err(e) = writeln!(file, "{line}") {
                    error!("jsonl_write_failed path={:?}: {e}", path);
                    break;
                }
            }
            if let Err(e) = file.flush() {
                error!("jsonl_flush_failed path={:?}: {e}", path);
            }
        }
        Err(e) => {
            error!("jsonl_open_failed path={:?}: {e}", path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sandbox_barrier_is_cancel_safe_and_releases_all_waiters() {
        let barrier = Arc::new(SandboxBarrier::new(3));

        // Task 1 joins and times out early (simulating cancelled/aborted waiter)
        let b1 = Arc::clone(&barrier);
        let timed_out = b1.wait_with_timeout(Duration::from_millis(20)).await;
        assert!(!timed_out);

        // Tasks 2 & 3 join afterwards -> reaching target 3 immediately releases both cleanly!
        let b2 = Arc::clone(&barrier);
        let b3 = Arc::clone(&barrier);
        let (r2, r3) = tokio::join!(
            b2.wait_with_timeout(Duration::from_millis(500)),
            b3.wait_with_timeout(Duration::from_millis(500)),
        );
        assert!(r2 && r3);
    }

    #[test]
    fn jsonl_filename_encoding_is_unambiguous_and_blocks_traversal() {
        let a = encode_run_id_filename("demo/001").unwrap();
        let b = encode_run_id_filename("demo_001").unwrap();
        let c = encode_run_id_filename("demo%2F001").unwrap();
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_ne!(b, c);
        assert_eq!(encode_run_id_filename("demo-001").unwrap(), "demo-001");
        assert!(!encode_run_id_filename("../../etc/passwd")
            .unwrap()
            .contains('/'));
        assert!(!encode_run_id_filename("../../etc/passwd")
            .unwrap()
            .contains(".."));
        assert!(encode_run_id_filename("   ").is_none());
    }
}

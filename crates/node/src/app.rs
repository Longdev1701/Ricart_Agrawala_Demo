use crate::fault_injector::FaultConfig;
use crate::storage_client::StorageClient;
use crate::telemetry::TelemetrySender;
use ra_core::{Action, RaEngine};
use reqwest::Client;
use shared::{
    is_valid_node_id, BookingJobRecord, CsMode, EventKind, FaultMode, JobStatus, LocalLogEntry,
    NodeConfig, NodeId, PeerHealthDto, RaReply, RaRequest, RejoinRequired, ResourceId,
    MAJORITY_QUORUM,
};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{
    Arc, Mutex as StdMutex, MutexGuard, RwLock as StdRwLock, RwLockReadGuard, RwLockWriteGuard,
};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex as AsyncMutex, Notify, RwLock};
use uuid::Uuid;

pub const MAX_JOBS_PER_SESSION: usize = 1000;
pub const MAX_ACTIVE_INFLIGHT_JOBS: usize = 64;
pub const MAX_LOCAL_LOGS: usize = 100;

/// Poison-resilient helpers so a panic in one place never cascades into mutex-poison crashes.
pub fn lock_or_recover<T>(m: &StdMutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn read_or_recover<T>(l: &StdRwLock<T>) -> RwLockReadGuard<'_, T> {
    l.read().unwrap_or_else(|e| e.into_inner())
}

pub fn write_or_recover<T>(l: &StdRwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(|e| e.into_inner())
}

/// Single source of truth for runtime CS and Failure Detector timing configuration.
#[derive(Debug, Clone)]
pub struct RuntimeDemoConfig {
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub suspect_timeout_ms: u64,
    pub lease_ttl_ms: u64,
    pub artificial_delay_ms: u64,
}

#[derive(Debug, Clone)]
pub struct PeerRuntimeState {
    pub url: String,
    pub reachable: bool,
    pub rtt_ms: Option<u64>,
    pub run_id_match: bool,
    pub last_heartbeat_at: Instant,
    pub suspected: bool,
    pub held_resources: Vec<ResourceId>,
    /// Last timestamp when we granted a RA REPLY to this peer (used to enforce CS Lease TTL).
    pub last_reply_granted_at: Option<Instant>,
}

/// RAII drop guard that cleans up `ready_notifiers[request_id]` when a booking/sandbox job exits.
pub struct ReadyNotifierGuard {
    state: Arc<AppState>,
    request_id: Uuid,
    pub notify: Arc<Notify>,
}

impl Drop for ReadyNotifierGuard {
    fn drop(&mut self) {
        lock_or_recover(&self.state.ready_notifiers).remove(&self.request_id);
    }
}

/// Core shared state for a Booking Node (Laptop 1..4).
/// Enforces 2-layer concurrency:
///  1. `engine` uses `std::sync::Mutex` so it is structurally impossible to `.await` while locked.
///  2. `local_gates` serialize same-resource local jobs only; network handlers never touch them.
pub struct AppState {
    pub config: NodeConfig,
    pub node_id: AtomicU32,
    pub node_label: StdRwLock<String>,
    pub registered_url: StdRwLock<Option<String>>,
    pub monitor_url: StdRwLock<String>,
    pub cluster_connected: AtomicBool,
    pub shutting_down: AtomicBool,
    pub fault_gen: AtomicU64,
    pub peers_version: AtomicU64,
    pub cached_epoch: AtomicU64,
    pub has_ever_reached_quorum: AtomicBool,
    pub epoch_propose_inflight: AtomicBool,
    pub rejoin_inflight: AtomicBool,
    pub fd_started_at: StdMutex<Instant>,
    pub peers_sync_lock: AsyncMutex<()>,
    pub http: Client,
    /// HTTP client with redirects disabled for cluster probe & registration (prevents SSRF token leakage).
    pub no_redirect_http: Client,
    pub storage: StorageClient,
    pub telemetry: TelemetrySender,
    pub engine: StdMutex<RaEngine>,
    pub local_gates: StdMutex<HashMap<ResourceId, Arc<tokio::sync::Mutex<()>>>>,
    pub jobs: StdMutex<HashMap<Uuid, BookingJobRecord>>,
    pub local_logs: StdMutex<VecDeque<LocalLogEntry>>,
    pub log_seq: AtomicU64,
    pub ready_notifiers: StdMutex<HashMap<Uuid, Arc<Notify>>>,
    /// Uses `watch::Sender<bool>` keyed by resource + owning `request_id` to eliminate lost wakeups.
    pub manual_cs_releases: StdMutex<HashMap<ResourceId, (Uuid, watch::Sender<bool>)>>,
    pub cs_deadlines: StdMutex<HashMap<ResourceId, (Uuid, Instant)>>,
    pub fault: RwLock<FaultConfig>,
    pub demo_cfg: RwLock<RuntimeDemoConfig>,
    pub peers: RwLock<HashMap<NodeId, PeerRuntimeState>>,
    pub storage_reachable: AtomicBool,
    /// Uses `watch::Sender<bool>` (`true` = hold outbound REQUESTs) to eliminate lost wakeups.
    pub outbound_barrier: watch::Sender<bool>,
    pub shutdown_notify: Arc<Notify>,
}

impl AppState {
    pub fn new(config: NodeConfig) -> Arc<Self> {
        let http = Client::builder()
            .pool_max_idle_per_host(32)
            .build()
            .expect("reqwest client");
        let no_redirect_http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .pool_max_idle_per_host(8)
            .build()
            .expect("no-redirect reqwest client");
        let storage = StorageClient::new(
            http.clone(),
            config.monitor_url.clone(),
            config.internal_token.clone(),
        );
        let telemetry = TelemetrySender::spawn(
            config.node_id,
            config.monitor_url.clone(),
            config.internal_token.clone(),
            http.clone(),
        );

        let mut members: BTreeSet<NodeId> = config.peers.keys().copied().collect();
        members.insert(config.node_id);
        let initial_quorum = members.len() >= MAJORITY_QUORUM;

        let engine = RaEngine::new(
            config.node_id,
            config.run_id.clone(),
            config.fault_mode,
            members,
        );

        let now = Instant::now();
        let mut peer_map = HashMap::new();
        for (&id, url) in &config.peers {
            peer_map.insert(
                id,
                PeerRuntimeState {
                    url: url.clone(),
                    reachable: false,
                    rtt_ms: None,
                    run_id_match: false,
                    last_heartbeat_at: now,
                    suspected: false,
                    held_resources: Vec::new(),
                    last_reply_granted_at: None,
                },
            );
        }

        let demo_cfg = RuntimeDemoConfig {
            cs_mode: config.cs_mode,
            cs_hold_ms: config.cs_hold_ms,
            suspect_timeout_ms: config.suspect_timeout_ms,
            lease_ttl_ms: config.lease_ttl_ms,
            artificial_delay_ms: 0,
        };

        let initial_node_id = config.node_id;
        let initial_node_label = std::env::var("COMPUTERNAME")
            .or_else(|_| std::env::var("HOSTNAME"))
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("Máy N{initial_node_id}"));
        let initial_monitor_url = config.monitor_url.clone();
        let initial_connected = config.auto_connected;
        let (barrier_tx, _barrier_rx) = watch::channel(false);

        Arc::new(Self {
            config,
            node_id: AtomicU32::new(initial_node_id),
            node_label: StdRwLock::new(initial_node_label),
            registered_url: StdRwLock::new(None),
            monitor_url: StdRwLock::new(initial_monitor_url),
            cluster_connected: AtomicBool::new(initial_connected),
            shutting_down: AtomicBool::new(false),
            fault_gen: AtomicU64::new(0),
            peers_version: AtomicU64::new(0),
            cached_epoch: AtomicU64::new(1),
            has_ever_reached_quorum: AtomicBool::new(initial_quorum),
            epoch_propose_inflight: AtomicBool::new(false),
            rejoin_inflight: AtomicBool::new(false),
            fd_started_at: StdMutex::new(now),
            peers_sync_lock: AsyncMutex::new(()),
            http,
            no_redirect_http,
            storage,
            telemetry,
            engine: StdMutex::new(engine),
            local_gates: StdMutex::new(HashMap::new()),
            jobs: StdMutex::new(HashMap::new()),
            local_logs: StdMutex::new(VecDeque::with_capacity(MAX_LOCAL_LOGS)),
            log_seq: AtomicU64::new(0),
            ready_notifiers: StdMutex::new(HashMap::new()),
            manual_cs_releases: StdMutex::new(HashMap::new()),
            cs_deadlines: StdMutex::new(HashMap::new()),
            fault: RwLock::new(FaultConfig::default()),
            demo_cfg: RwLock::new(demo_cfg),
            peers: RwLock::new(peer_map),
            storage_reachable: AtomicBool::new(false),
            outbound_barrier: barrier_tx,
            shutdown_notify: Arc::new(Notify::new()),
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id.load(Ordering::SeqCst)
    }

    pub fn node_label(&self) -> String {
        read_or_recover(&self.node_label).clone()
    }

    pub fn registered_url(&self) -> Option<String> {
        read_or_recover(&self.registered_url).clone()
    }

    pub fn monitor_url(&self) -> String {
        read_or_recover(&self.monitor_url).clone()
    }

    pub fn is_cluster_connected(&self) -> bool {
        self.cluster_connected.load(Ordering::SeqCst)
    }

    pub fn local_gate(&self, resource: ResourceId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = lock_or_recover(&self.local_gates);
        map.entry(resource)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub fn acquire_ready_notifier(self: &Arc<Self>, request_id: Uuid) -> ReadyNotifierGuard {
        let notify = {
            let mut map = lock_or_recover(&self.ready_notifiers);
            map.entry(request_id)
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        ReadyNotifierGuard {
            state: Arc::clone(self),
            request_id,
            notify,
        }
    }

    pub fn notify_ready(&self, request_id: Uuid) {
        let notify = lock_or_recover(&self.ready_notifiers)
            .get(&request_id)
            .cloned();
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    pub fn notify_all_ready(&self) {
        let list: Vec<Arc<Notify>> = lock_or_recover(&self.ready_notifiers)
            .values()
            .cloned()
            .collect();
        for n in list {
            n.notify_waiters();
        }
    }

    pub fn push_local_log(&self, clock: u64, kind: &str, message: String) {
        let seq = self.log_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let mono_ms = self.telemetry.mono_ms();
        let node_id = self.node_id();
        let epoch = self.cached_epoch.load(Ordering::Relaxed);
        print_terminal_log(mono_ms, node_id, epoch, clock, kind, &message);

        let entry = LocalLogEntry {
            seq,
            mono_ms,
            clock,
            kind: kind.to_string(),
            message,
        };
        let mut logs = lock_or_recover(&self.local_logs);
        logs.push_front(entry);
        while logs.len() > MAX_LOCAL_LOGS {
            logs.pop_back();
        }
    }

    pub fn current_run_id(&self) -> String {
        lock_or_recover(&self.engine).run_id().to_string()
    }

    /// Registers a single shared `watch::Receiver<bool>` across every seat in a multi-seat batch.
    pub fn register_manual_cs_release_batch(
        &self,
        request_id: Uuid,
        resources: &[ResourceId],
    ) -> watch::Receiver<bool> {
        let (tx, rx) = watch::channel(false);
        let mut map = lock_or_recover(&self.manual_cs_releases);
        for &res in resources {
            map.insert(res, (request_id, tx.clone()));
        }
        rx
    }

    pub fn remove_manual_cs_release_batch(&self, request_id: Uuid, resources: &[ResourceId]) {
        let mut map = lock_or_recover(&self.manual_cs_releases);
        for res in resources {
            if map.get(res).is_some_and(|(owner, _)| *owner == request_id) {
                map.remove(res);
            }
        }
    }

    pub fn release_all_manual_cs(&self) -> usize {
        let senders: Vec<watch::Sender<bool>> = lock_or_recover(&self.manual_cs_releases)
            .values()
            .map(|(_, tx)| tx.clone())
            .collect();
        let cnt = senders.len();
        for tx in senders {
            let _ = tx.send(true);
        }
        cnt
    }

    pub fn set_cs_deadlines_batch(
        &self,
        request_id: Uuid,
        resources: &[ResourceId],
        deadline: Instant,
    ) {
        let mut dls = lock_or_recover(&self.cs_deadlines);
        for &res in resources {
            dls.insert(res, (request_id, deadline));
        }
    }

    pub fn clear_cs_deadlines_batch(&self, request_id: Uuid, resources: &[ResourceId]) {
        let mut dls = lock_or_recover(&self.cs_deadlines);
        for res in resources {
            if dls.get(res).is_some_and(|(owner, _)| *owner == request_id) {
                dls.remove(res);
            }
        }
    }

    pub fn set_outbound_barrier(&self, hold: bool) {
        self.outbound_barrier.send_replace(hold);
    }

    pub async fn has_live_quorum(&self) -> bool {
        self.has_live_quorum_with(None).await
    }

    /// Real live-quorum check for FD_LEASE:
    /// Optionally counts a reviving `joining_node` (whose `JOIN` just proved it is alive)
    /// so a 2-alive cluster + 1 reviving peer (total 3/4) breaks the catch-22 deadlock on Re-join,
    /// while an isolated 1-node minority (1 + 1 = 2 < 3) remains safely blocked.
    pub async fn has_live_quorum_with(&self, joining_node: Option<NodeId>) -> bool {
        let self_id = self.node_id();
        let (mode, is_synced, active_members) = {
            let eng = lock_or_recover(&self.engine);
            let m = eng.membership();
            (m.mode, m.is_synced, m.active_members.clone())
        };
        if mode != FaultMode::FdLease {
            return true;
        }
        if !is_synced
            || !active_members.contains(&self_id)
            || active_members.len() < MAJORITY_QUORUM
        {
            return false;
        }
        let suspect_ms = self.demo_cfg.read().await.suspect_timeout_ms;
        let elapsed_since_start = lock_or_recover(&self.fd_started_at).elapsed();
        if elapsed_since_start < Duration::from_millis(suspect_ms) {
            return true;
        }
        let peers = self.peers.read().await;
        let mut alive_set: BTreeSet<NodeId> = active_members
            .iter()
            .copied()
            .filter(|&id| id != self_id)
            .filter(|id| peers.get(id).map(|p| !p.suspected).unwrap_or(false))
            .collect();
        alive_set.insert(self_id);
        if let Some(jn) = joining_node {
            if is_valid_node_id(jn) {
                alive_set.insert(jn);
            }
        }
        alive_set.len() >= MAJORITY_QUORUM
    }

    /// Coordinated full RAM reset in safe order:
    /// MUST switch `eng.run_id` & `fault_gen` BEFORE releasing ManualHold / outbound_barrier.
    #[allow(clippy::too_many_arguments)]
    pub async fn reset_runtime_state(
        &self,
        self_id: NodeId,
        new_run_id: String,
        fault_mode: FaultMode,
        all_members: BTreeSet<NodeId>,
        cs_mode: CsMode,
        cs_hold_ms: u64,
        lease_ttl_ms: u64,
        suspect_timeout_ms: u64,
        artificial_delay_ms: u64,
    ) {
        // 1. Bump fault_gen & switch engine run_id FIRST so waking jobs see the new run_id immediately.
        self.fault_gen.fetch_add(1, Ordering::SeqCst);
        self.cached_epoch.store(1, Ordering::Relaxed);
        let reached_quorum = all_members.len() >= MAJORITY_QUORUM;
        self.has_ever_reached_quorum
            .store(reached_quorum, Ordering::SeqCst);
        {
            let mut eng = lock_or_recover(&self.engine);
            eng.reset_session(self_id, new_run_id, fault_mode, all_members);
        }

        // 2. Clear faults, runtime config, peer FD timers & RAM caches.
        *self.fault.write().await = FaultConfig::default();
        {
            let mut cfg = self.demo_cfg.write().await;
            cfg.cs_mode = cs_mode;
            cfg.cs_hold_ms = cs_hold_ms;
            cfg.suspect_timeout_ms = suspect_timeout_ms;
            cfg.lease_ttl_ms = lease_ttl_ms;
            cfg.artificial_delay_ms = artificial_delay_ms;
        }
        let now = Instant::now();
        *lock_or_recover(&self.fd_started_at) = now;
        for p in self.peers.write().await.values_mut() {
            p.last_heartbeat_at = now;
            p.suspected = false;
            p.held_resources.clear();
            p.last_reply_granted_at = None;
        }

        lock_or_recover(&self.cs_deadlines).clear();
        lock_or_recover(&self.jobs).clear();
        lock_or_recover(&self.local_logs).clear();
        // Retain in-use local_gates (strong_count > 1) so finishing tasks remain mutually excluded
        // from brand-new tasks targeting the same resource.
        lock_or_recover(&self.local_gates).retain(|_, g| Arc::strong_count(g) > 1);
        self.telemetry.reset_sequence();

        // 3. ONLY AFTER engine & run_id are reset: wake all waiting tasks cleanly.
        self.release_all_manual_cs();
        lock_or_recover(&self.manual_cs_releases).clear();
        self.set_outbound_barrier(false);
        self.notify_all_ready();
        lock_or_recover(&self.ready_notifiers).clear();
    }

    pub async fn peer_health_list(&self) -> Vec<PeerHealthDto> {
        let active_set: BTreeSet<NodeId> = lock_or_recover(&self.engine)
            .membership()
            .active_members
            .clone();
        let peers = self.peers.read().await;
        let mut out: Vec<PeerHealthDto> = peers
            .iter()
            .map(|(&id, st)| PeerHealthDto {
                peer_id: id,
                url: st.url.clone(),
                reachable: st.reachable,
                rtt_ms: st.rtt_ms,
                run_id_match: st.run_id_match,
                suspected: st.suspected,
                in_active_members: active_set.contains(&id),
            })
            .collect();
        out.sort_by_key(|p| p.peer_id);
        out
    }

    /// Executes pure `ra-core` actions OUTSIDE the `EngineState` lock using the `run_id`
    /// captured atomically inside the `EngineState` lock.
    pub fn dispatch_actions(self: &Arc<Self>, run_id: String, actions: Vec<Action>) {
        let self_id = self.node_id();
        let my_fault_gen = self.fault_gen.load(Ordering::SeqCst);
        for action in actions {
            match action {
                Action::SendRequest(req) => {
                    let st = Arc::clone(self);
                    tokio::spawn(async move {
                        crate::transport::send_request_with_retry(st, req, my_fault_gen).await;
                    });
                }
                Action::SendReply { reply, is_replay } => {
                    let st = Arc::clone(self);
                    let to = reply.receiver_id;
                    tokio::spawn(async move {
                        if st.fault_gen.load(Ordering::SeqCst) != my_fault_gen {
                            return;
                        }
                        if !is_replay {
                            if let Some(p) = st.peers.write().await.get_mut(&to) {
                                p.last_reply_granted_at = Some(Instant::now());
                            }
                        }
                        crate::transport::send_reply_with_retry(st, reply, is_replay, my_fault_gen)
                            .await;
                    });
                }
                Action::SendRejoinRequired {
                    to,
                    current_epoch,
                    clock,
                    active_members,
                } => {
                    let st = Arc::clone(self);
                    let msg = RejoinRequired {
                        run_id: run_id.clone(),
                        sender_id: self_id,
                        receiver_id: to,
                        current_epoch,
                        clock,
                        active_members,
                    };
                    tokio::spawn(async move {
                        crate::transport::send_rejoin_required(st, to, msg).await;
                    });
                }
                Action::NotifyReady { request_id, .. } => {
                    self.notify_ready(request_id);
                }
                Action::EmitEvent {
                    kind,
                    resource,
                    request_id,
                    peer_id,
                    message_id,
                    clock,
                    epoch,
                    data,
                } => {
                    self.cached_epoch.store(epoch, Ordering::Relaxed);
                    self.telemetry.emit(
                        run_id.clone(),
                        epoch,
                        clock,
                        kind,
                        resource,
                        request_id,
                        peer_id,
                        message_id,
                        data,
                    );
                }
            }
        }
    }

    /// Synchronizes a single- or multi-seat batch job's RA reply progress from `EngineState`.
    /// A peer is reported in `received_peers` ONLY once it has granted REPLY for EVERY seat in the batch;
    /// `pending_peers` is the union of still-pending active peers across all seats in the batch.
    pub fn sync_job_from_engine_batch(&self, request_id: Uuid, resources: &[ResourceId]) {
        if resources.is_empty() {
            return;
        }
        let self_id = self.node_id();
        let snap = {
            let eng = lock_or_recover(&self.engine);
            let membership = eng.membership();
            let other_active: BTreeSet<NodeId> = membership
                .active_members
                .iter()
                .copied()
                .filter(|&id| id != self_id)
                .collect();
            let current_epoch = membership.epoch;
            let mut ts_opt = None;
            let mut union_pending: BTreeSet<NodeId> = BTreeSet::new();
            let mut matched_any = false;
            for res in resources {
                if let Some(a) = eng
                    .resource(res)
                    .and_then(|r| r.active.as_ref())
                    .filter(|a| a.id == request_id)
                {
                    matched_any = true;
                    if ts_opt.is_none() {
                        ts_opt = Some(a.ts);
                    }
                    for &p in &a.pending {
                        if other_active.contains(&p) {
                            union_pending.insert(p);
                        }
                    }
                }
            }
            if matched_any {
                let pending: Vec<NodeId> = union_pending.iter().copied().collect();
                let received: Vec<NodeId> = other_active
                    .iter()
                    .copied()
                    .filter(|p| !union_pending.contains(p))
                    .collect();
                Some((
                    current_epoch,
                    ts_opt.unwrap_or(0),
                    received,
                    pending,
                    membership.expected_replies(self_id),
                ))
            } else {
                None
            }
        };
        if let Some((epoch, ts, received, pending, expected)) = snap {
            self.cached_epoch.store(epoch, Ordering::Relaxed);
            let mut jobs = lock_or_recover(&self.jobs);
            if let Some(job) = jobs.get_mut(&request_id) {
                job.epoch = epoch;
                job.request_ts = Some(ts);
                job.replies_received = received.len();
                job.replies_expected = expected;
                job.received_peers = received;
                job.pending_peers = pending;
                job.updated_at = chrono::Utc::now();
            }
        }
    }

    /// Fails all non-terminal jobs immediately (used when DEAD fault is injected).
    pub fn fail_inflight_jobs(&self, reason: &str) {
        let mut jobs = lock_or_recover(&self.jobs);
        let now = chrono::Utc::now();
        for job in jobs.values_mut() {
            if matches!(
                job.status,
                JobStatus::Queued | JobStatus::Waiting | JobStatus::Blocked | JobStatus::Processing
            ) {
                job.status = JobStatus::Failed;
                job.error_code = Some(reason.to_string());
                job.lease_remaining_ms = None;
                job.updated_at = now;
            }
        }
    }
}

pub fn emit_sent_event(
    state: &AppState,
    kind: EventKind,
    req: Option<&RaRequest>,
    rep: Option<&RaReply>,
) {
    if let Some(r) = req {
        state.telemetry.emit(
            r.run_id.clone(),
            r.epoch,
            r.clock,
            kind,
            Some(r.resource),
            Some(r.request_id),
            Some(r.receiver_id),
            Some(r.message_id),
            serde_json::json!({ "request_ts": r.request_ts }),
        );
    } else if let Some(r) = rep {
        state.telemetry.emit(
            r.run_id.clone(),
            r.epoch,
            r.clock,
            kind,
            Some(r.resource),
            Some(r.request_id),
            Some(r.receiver_id),
            Some(r.message_id),
            serde_json::json!({
                "in_reply_to": r.in_reply_to,
                "request_ts": r.request_ts,
                "reply_clock": r.clock,
            }),
        );
    }
}

fn print_terminal_log(
    mono_ms: u64,
    node_id: NodeId,
    epoch: u64,
    clock: u64,
    kind: &str,
    message: &str,
) {
    let color = match kind {
        "SEND_REQ" | "RETRY_REQ" => "\x1b[36m",
        "RECV_REPLY" => "\x1b[35m",
        "SEND_REPLY" | "FAST_REPLY" | "RETRY_REP" => "\x1b[95m",
        "DEFER" => "\x1b[33m",
        "ENTER_CS" => "\x1b[92m",
        "EXIT_CS" => "\x1b[32m",
        "SUCCESS" | "RA_ON_OK" => "\x1b[92m",
        "SEAT_TAKEN" | "DOUBLE_BOOKED" | "FENCING_REJ" | "LEASE_EXP" => "\x1b[91m",
        "FAULT_DEAD" | "FAULT_INJ" => "\x1b[91m",
        "BLOCKED" => "\x1b[91m",
        "FD_SUSPECT" | "EPOCH_CHG" | "JOIN_ACK" | "REJOIN_REQ" | "JOIN_SENT" | "JOIN_ERR" => {
            "\x1b[93m"
        }
        "SYNCED" | "RECOVERED" | "CONNECTED" | "RESET_OK" => "\x1b[92m",
        "MANUAL_CS" => "\x1b[93m",
        "RA_OFF" | "RA_OFF_OK" => "\x1b[93m",
        _ => "\x1b[94m",
    };
    let reset = "\x1b[0m";
    let dim = "\x1b[90m";
    println!(
        "{dim}[+{:>6.1}s | N{} | Ep{} | C{:03}]{reset} {color}[{:<10}]{reset} | {}",
        mono_ms as f64 / 1000.0,
        node_id,
        epoch,
        clock,
        kind,
        message
    );
}

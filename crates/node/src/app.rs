use crate::fault_injector::FaultConfig;
use crate::storage_client::StorageClient;
use crate::telemetry::TelemetrySender;
use ra_core::{Action, RaEngine};
use reqwest::Client;
use shared::{
    BookingJobRecord, CsMode, EventKind, LocalLogEntry, NodeConfig, NodeId, PeerHealthDto, RaReply,
    RaRequest, RejoinRequired, ResourceId,
};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::Instant;
use tokio::sync::{Notify, RwLock};
use uuid::Uuid;

pub const MAX_JOBS_PER_SESSION: usize = 1000;
pub const MAX_LOCAL_LOGS: usize = 100;

#[derive(Debug, Clone)]
pub struct RuntimeDemoConfig {
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub lease_ttl_ms: u64,
    pub artificial_delay_ms: u64,
    pub barrier_hold_outbound: bool,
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
    pub http: Client,
    pub storage: StorageClient,
    pub telemetry: TelemetrySender,
    pub engine: StdMutex<RaEngine>,
    pub local_gates: StdMutex<HashMap<ResourceId, Arc<tokio::sync::Mutex<()>>>>,
    pub jobs: StdMutex<HashMap<Uuid, BookingJobRecord>>,
    pub local_logs: StdMutex<VecDeque<LocalLogEntry>>,
    pub log_seq: AtomicU64,
    pub ready_notifiers: StdMutex<HashMap<Uuid, Arc<Notify>>>,
    pub manual_cs_releases: StdMutex<HashMap<ResourceId, Arc<Notify>>>,
    pub cs_deadlines: StdMutex<HashMap<ResourceId, Instant>>,
    pub fault: RwLock<FaultConfig>,
    pub demo_cfg: RwLock<RuntimeDemoConfig>,
    pub peers: RwLock<HashMap<NodeId, PeerRuntimeState>>,
    pub storage_reachable: std::sync::atomic::AtomicBool,
    pub outbound_barrier: Arc<Notify>,
    pub shutdown_notify: Arc<Notify>,
}

impl AppState {
    pub fn new(config: NodeConfig) -> Arc<Self> {
        let http = Client::builder()
            .pool_max_idle_per_host(16)
            .build()
            .expect("reqwest client");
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

        let mut engine = RaEngine::new(
            config.node_id,
            config.run_id.clone(),
            config.fault_mode,
            members,
        );
        engine.membership.suspect_timeout_ms = config.suspect_timeout_ms;
        engine.membership.lease_ttl_ms = config.lease_ttl_ms;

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
                },
            );
        }

        let demo_cfg = RuntimeDemoConfig {
            cs_mode: config.cs_mode,
            cs_hold_ms: config.cs_hold_ms,
            lease_ttl_ms: config.lease_ttl_ms,
            artificial_delay_ms: 0,
            barrier_hold_outbound: false,
        };

        let initial_node_id = config.node_id;
        let initial_node_label = std::env::var("COMPUTERNAME")
            .or_else(|_| std::env::var("HOSTNAME"))
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("Máy N{initial_node_id}"));
        let initial_monitor_url = config.monitor_url.clone();
        let initial_connected = config.auto_connected;

        Arc::new(Self {
            config,
            node_id: AtomicU32::new(initial_node_id),
            node_label: StdRwLock::new(initial_node_label),
            registered_url: StdRwLock::new(None),
            monitor_url: StdRwLock::new(initial_monitor_url),
            cluster_connected: AtomicBool::new(initial_connected),
            http,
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
            storage_reachable: std::sync::atomic::AtomicBool::new(false),
            outbound_barrier: Arc::new(Notify::new()),
            shutdown_notify: Arc::new(Notify::new()),
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id.load(Ordering::SeqCst)
    }

    pub fn node_label(&self) -> String {
        self.node_label.read().expect("node_label lock").clone()
    }

    pub fn registered_url(&self) -> Option<String> {
        self.registered_url
            .read()
            .expect("registered_url lock")
            .clone()
    }

    pub fn monitor_url(&self) -> String {
        self.monitor_url.read().expect("monitor_url lock").clone()
    }

    pub fn is_cluster_connected(&self) -> bool {
        self.cluster_connected.load(Ordering::SeqCst)
    }

    pub fn local_gate(&self, resource: ResourceId) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.local_gates.lock().expect("local_gates lock");
        map.entry(resource)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub fn get_or_create_notifier(&self, request_id: Uuid) -> Arc<Notify> {
        let mut map = self.ready_notifiers.lock().expect("notifiers lock");
        map.entry(request_id)
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    pub fn notify_ready(&self, request_id: Uuid) {
        let notify = self
            .ready_notifiers
            .lock()
            .expect("notifiers lock")
            .get(&request_id)
            .cloned();
        if let Some(n) = notify {
            n.notify_waiters();
        }
    }

    pub fn push_local_log(&self, clock: u64, kind: &str, message: String) {
        let seq = self.log_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let entry = LocalLogEntry {
            seq,
            mono_ms: self.telemetry.mono_ms(),
            clock,
            kind: kind.to_string(),
            message,
        };
        let mut logs = self.local_logs.lock().expect("local_logs lock");
        logs.push_front(entry);
        while logs.len() > MAX_LOCAL_LOGS {
            logs.pop_back();
        }
    }

    pub fn current_run_id(&self) -> String {
        self.engine.lock().expect("engine lock").run_id.clone()
    }

    pub fn release_all_manual_cs(&self) -> usize {
        let notifiers: Vec<Arc<Notify>> = self
            .manual_cs_releases
            .lock()
            .expect("manual_cs lock")
            .values()
            .cloned()
            .collect();
        let cnt = notifiers.len();
        for n in notifiers {
            n.notify_waiters();
        }
        cnt
    }

    pub async fn peer_health_list(&self) -> Vec<PeerHealthDto> {
        let active_set: BTreeSet<NodeId> = {
            let eng = self.engine.lock().expect("engine lock");
            eng.membership.active_members.clone()
        };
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

    /// Executes pure `ra-core` actions OUTSIDE the `EngineState` lock.
    pub fn dispatch_actions(self: &Arc<Self>, actions: Vec<Action>) {
        let run_id = self.current_run_id();
        for action in actions {
            match action {
                Action::SendRequest(req) => {
                    let st = Arc::clone(self);
                    tokio::spawn(async move {
                        crate::transport::send_request_with_retry(st, req).await;
                    });
                }
                Action::SendReply(rep) => {
                    let st = Arc::clone(self);
                    tokio::spawn(async move {
                        crate::transport::send_reply_with_retry(st, rep).await;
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
                        sender_id: self.node_id(),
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

    pub fn sync_job_from_engine(&self, request_id: Uuid, resource: ResourceId) {
        let snap = {
            let eng = self.engine.lock().expect("engine lock");
            eng.resources
                .get(&resource)
                .and_then(|r| r.active.as_ref())
                .filter(|a| a.id == request_id)
                .map(|a| {
                    let mut pending: Vec<NodeId> = a.pending.iter().copied().collect();
                    pending.sort();
                    let mut received: Vec<NodeId> = a.received.iter().copied().collect();
                    received.sort();
                    (
                        a.epoch,
                        a.ts,
                        received,
                        pending,
                        eng.membership.expected_replies(self.node_id()),
                    )
                })
        };
        if let Some((epoch, ts, received, pending, expected)) = snap {
            let mut jobs = self.jobs.lock().expect("jobs lock");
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
}

#[allow(dead_code)]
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
            serde_json::json!({ "in_reply_to": r.in_reply_to }),
        );
    }
}

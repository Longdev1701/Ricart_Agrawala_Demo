use chrono::Utc;
use reqwest::Client;
use serde_json::Value;
use shared::{EventKind, NodeId, ResourceId, TelemetryEvent, INTERNAL_TOKEN_HEADER};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::debug;
use uuid::Uuid;

/// Asynchronous non-blocking telemetry sender.
/// NEVER blocks Ricart–Agrawala or awaits under EngineState lock.
#[derive(Clone)]
pub struct TelemetrySender {
    node_id: Arc<AtomicU32>,
    endpoint: Arc<StdRwLock<String>>,
    started_at: Instant,
    seq: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
    tx: mpsc::Sender<TelemetryEvent>,
}

impl TelemetrySender {
    pub fn spawn(
        node_id: NodeId,
        monitor_url: String,
        internal_token: String,
        http: Client,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<TelemetryEvent>(1024);
        let endpoint = Arc::new(StdRwLock::new(format!(
            "{}/internal/events",
            monitor_url.trim_end_matches('/')
        )));
        let ep_bg = Arc::clone(&endpoint);
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                while batch.len() < 32 {
                    match rx.try_recv() {
                        Ok(ev) => batch.push(ev),
                        Err(_) => break,
                    }
                }
                let url = ep_bg.read().expect("telemetry endpoint lock").clone();
                let res = http
                    .post(&url)
                    .header(INTERNAL_TOKEN_HEADER, &internal_token)
                    .json(&batch)
                    .timeout(Duration::from_millis(1500))
                    .send()
                    .await;
                if let Err(e) = res {
                    debug!("telemetry_send_failed (non-fatal): {}", e);
                }
            }
        });

        Self {
            node_id: Arc::new(AtomicU32::new(node_id)),
            endpoint,
            started_at: Instant::now(),
            seq: Arc::new(AtomicU64::new(0)),
            dropped: Arc::new(AtomicU64::new(0)),
            tx,
        }
    }

    pub fn set_identity(&self, node_id: NodeId, monitor_url: &str) {
        self.node_id.store(node_id, Ordering::SeqCst);
        let mut g = self.endpoint.write().expect("telemetry endpoint lock");
        *g = format!("{}/internal/events", monitor_url.trim_end_matches('/'));
    }

    pub fn mono_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis() as u64
    }

    pub fn reset_sequence(&self) {
        self.seq.store(0, Ordering::SeqCst);
        self.dropped.store(0, Ordering::SeqCst);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit(
        &self,
        run_id: String,
        epoch: u64,
        clock: u64,
        kind: EventKind,
        resource: Option<ResourceId>,
        request_id: Option<Uuid>,
        peer_id: Option<NodeId>,
        message_id: Option<Uuid>,
        data: Value,
    ) {
        let node_seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let ev = TelemetryEvent {
            event_id: Uuid::new_v4(),
            run_id,
            node_id: self.node_id.load(Ordering::SeqCst),
            node_seq,
            epoch,
            clock,
            mono_ms: self.mono_ms(),
            kind,
            peer_id,
            request_id,
            message_id,
            resource,
            local_time: Utc::now(),
            data,
        };
        if self.tx.try_send(ev).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

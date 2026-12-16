use crate::app::{read_or_recover, write_or_recover};
use chrono::Utc;
use reqwest::Client;
use serde_json::{json, Value};
use shared::{EventKind, NodeId, ResourceId, TelemetryEvent, INTERNAL_TOKEN_HEADER};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, warn};
use uuid::Uuid;

/// Asynchronous non-blocking telemetry sender.
/// NEVER blocks Ricart-Agrawala or awaits under EngineState lock.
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
        let node_id_arc = Arc::new(AtomicU32::new(node_id));
        let seq = Arc::new(AtomicU64::new(0));
        let dropped = Arc::new(AtomicU64::new(0));
        let started_at = Instant::now();

        let ep_bg = Arc::clone(&endpoint);
        let node_id_bg = Arc::clone(&node_id_arc);
        let seq_bg = Arc::clone(&seq);
        let dropped_bg = Arc::clone(&dropped);

        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                while batch.len() < 32 {
                    match rx.try_recv() {
                        Ok(ev) => batch.push(ev),
                        Err(_) => break,
                    }
                }
                let orig_events_len = batch.len() as u64;

                // If previous sends dropped events due to backpressure or HTTP failure,
                // append a TelemetryDropped marker so Monitor never returns a false PASS.
                let dropped_now = dropped_bg.swap(0, Ordering::Relaxed);
                if dropped_now > 0 {
                    let ref_ev = &batch[0];
                    let drop_seq = seq_bg.fetch_add(1, Ordering::SeqCst) + 1;
                    batch.push(TelemetryEvent {
                        event_id: Uuid::new_v4(),
                        run_id: ref_ev.run_id.clone(),
                        node_id: node_id_bg.load(Ordering::SeqCst),
                        node_seq: drop_seq,
                        epoch: ref_ev.epoch,
                        clock: ref_ev.clock,
                        mono_ms: started_at.elapsed().as_millis() as u64,
                        kind: EventKind::TelemetryDropped,
                        peer_id: None,
                        request_id: None,
                        message_id: None,
                        resource: None,
                        local_time: Utc::now(),
                        data: json!({ "dropped_count": dropped_now }),
                    });
                }

                let url = read_or_recover(&ep_bg).clone();
                let mut delivered = false;
                for attempt in 0u8..2 {
                    let res = http
                        .post(&url)
                        .header(INTERNAL_TOKEN_HEADER, &internal_token)
                        .json(&batch)
                        .timeout(Duration::from_millis(1500))
                        .send()
                        .await;
                    match res {
                        Ok(resp) if resp.status().is_success() => {
                            delivered = true;
                            break;
                        }
                        Ok(resp) => {
                            if attempt == 0 {
                                tokio::time::sleep(Duration::from_millis(150)).await;
                            } else {
                                warn!(
                                    "telemetry_http_error (non-fatal, after retry): status={}",
                                    resp.status().as_u16()
                                );
                            }
                        }
                        Err(e) => {
                            if attempt == 0 {
                                tokio::time::sleep(Duration::from_millis(150)).await;
                            } else {
                                debug!("telemetry_send_failed (non-fatal, after retry): {}", e);
                            }
                        }
                    }
                }
                if !delivered {
                    dropped_bg.fetch_add(
                        orig_events_len.saturating_add(dropped_now),
                        Ordering::Relaxed,
                    );
                }
            }
        });

        Self {
            node_id: node_id_arc,
            endpoint,
            started_at,
            seq,
            dropped,
            tx,
        }
    }

    pub fn set_identity(&self, node_id: NodeId, monitor_url: &str) {
        self.node_id.store(node_id, Ordering::SeqCst);
        let mut g = write_or_recover(&self.endpoint);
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

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use shared::{
    is_valid_node_id, EventKind, HolderOverlay, NodeId, RaSeatOverlay, ResourceId, TelemetryEvent,
    WaiterOverlay, MAX_NODE_ID,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use tracing::warn;
use uuid::Uuid;

pub const MAX_EVENTS_IN_RAM: usize = 20_000;
pub const MAX_SEEN_IDS: usize = 50_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestedEvent {
    pub ingest_seq: u64,
    pub event: TelemetryEvent,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservedNode {
    pub node_id: NodeId,
    pub epoch: u64,
    pub clock: u64,
    pub last_node_seq: u64,
    pub seq_gap_detected: bool,
    pub last_seen: DateTime<Utc>,
    pub active_members: Vec<NodeId>,
    pub state: String,
    pub active_resource: Option<ResourceId>,
    #[serde(default)]
    pub active_resources: Vec<ResourceId>,
    pub request_ts: Option<u64>,
    #[serde(default)]
    pub replies_received: usize,
    #[serde(default)]
    pub replies_expected: usize,
    #[serde(default)]
    pub received_peers: Vec<NodeId>,
    #[serde(default)]
    pub pending_peers: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSnapshot {
    pub run_id: String,
    pub watermark_seq: u64,
    pub ingest_enabled: bool,
    pub mutex_status: String, // "OBSERVING" | "PASS" | "INCONCLUSIVE" | "FAIL"
    pub mutex_detail: String,
    pub unique_requests: usize,
    pub unique_replies: usize,
    pub booking_success: usize,
    pub booking_rejected: usize,
    pub booking_error: usize,
    pub nodes: Vec<ObservedNode>,
    pub overlays: HashMap<String, RaSeatOverlay>,
    pub recent_events: Vec<IngestedEvent>,
}

#[derive(Debug, Clone)]
struct CsInterval {
    request_id: Uuid,
    resource: ResourceId,
    node_id: NodeId,
    epoch: u64,
    enter_vertex: Option<(NodeId, u64)>,
    exit_vertex: Option<(NodeId, u64)>,
    evicted_while_open: bool,
}

/// Monotonic per-(resource, request_id) lifecycle stage so out-of-order events never stick (#49).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OverlayStage {
    Wanted = 1,
    Held = 2,
    Exited = 3,
}

/// O(1) continuity & min/max sequence tracker per node using a contiguous watermark
/// plus a small out-of-order set above the watermark.
#[derive(Debug, Clone, Default)]
struct NodeSeqTracker {
    contiguous_max: u64,
    pending_above: HashSet<u64>,
    min_seq: u64,
    max_seq: u64,
    total_unique: u64,
}

impl NodeSeqTracker {
    fn contains(&self, seq: u64) -> bool {
        if seq == 0 {
            return false;
        }
        seq <= self.contiguous_max || self.pending_above.contains(&seq)
    }

    fn record(&mut self, seq: u64) -> bool {
        if seq == 0 || self.contains(seq) {
            return false;
        }
        if self.total_unique == 0 {
            self.min_seq = seq;
            self.max_seq = seq;
        } else {
            if seq < self.min_seq {
                self.min_seq = seq;
            }
            if seq > self.max_seq {
                self.max_seq = seq;
            }
        }
        self.total_unique += 1;

        if seq == self.contiguous_max + 1 {
            self.contiguous_max += 1;
            while self.pending_above.remove(&(self.contiguous_max + 1)) {
                self.contiguous_max += 1;
            }
        } else {
            self.pending_above.insert(seq);
        }
        true
    }

    fn has_gap(&self) -> bool {
        self.total_unique > 0 && (self.min_seq != 1 || self.contiguous_max < self.max_seq)
    }
}

/// Bounded FIFO deduplication set preventing unbounded RAM growth on long runs.
#[derive(Debug, Clone)]
struct BoundedUuidSet {
    set: HashSet<Uuid>,
    order: VecDeque<Uuid>,
    cap: usize,
}

impl BoundedUuidSet {
    fn new(cap: usize) -> Self {
        Self {
            set: HashSet::new(),
            order: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    /// Inserts `id`, returning `true` if it was newly added (false if duplicate).
    fn insert(&mut self, id: Uuid) -> bool {
        if !self.set.insert(id) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > self.cap {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        true
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.set.len()
    }
}

pub struct RunProjection {
    pub run_id: String,
    pub next_ingest_seq: u64,
    /// Bounded dedup set for RA/CS/lifecycle events (never polluted by Heartbeat/TransportRetry).
    seen_ra_ids: BoundedUuidSet,
    /// Bounded sliding-window dedup set exclusively for Heartbeat and TransportRetry events.
    seen_noisy_ids: BoundedUuidSet,
    pub events: VecDeque<IngestedEvent>,
    pub nodes: HashMap<NodeId, ObservedNode>,
    /// Deterministic BTreeMap so `active_resource` never flickers between polls (#C6).
    pub overlays: BTreeMap<ResourceId, RaSeatOverlay>,
    overlay_stages: HashMap<(ResourceId, Uuid), OverlayStage>,
    pub unique_req_msgs: HashSet<Uuid>,
    pub unique_rep_msgs: HashSet<Uuid>,
    pub total_req_sends: usize,
    pub total_rep_sends: usize,
    pub transport_retries: u64,
    pub booking_success: usize,
    pub booking_rejected: usize,
    pub booking_error: usize,
    pub telemetry_dropped_seen: bool,
    pub ingest_gap_seen: bool,
    pub seq_collision_seen: bool,
    pub epoch_changed_seen: bool,
    pub lease_expired_seen: bool,
    excluded_nodes: HashSet<NodeId>,
    // O(1) continuity tracking across all event kinds + compact DAG vertex set excluding Heartbeat/TransportRetry
    node_seq_trackers: HashMap<NodeId, NodeSeqTracker>,
    dag_seqs: HashMap<NodeId, BTreeSet<u64>>,
    node_seq_event_ids: HashMap<(NodeId, u64), Uuid>,
    node_seq_event_order: VecDeque<(NodeId, u64)>,
    req_sent: HashMap<Uuid, (NodeId, u64)>,
    req_recv: HashMap<Uuid, ((NodeId, u64), Option<ResourceId>)>,
    rep_sent: HashMap<Uuid, (NodeId, u64)>,
    rep_recv: HashMap<Uuid, ((NodeId, u64), Option<ResourceId>)>,
    cs_intervals: HashMap<(ResourceId, Uuid), CsInterval>,
    // Cached DAG verification result (#47, #C5)
    dag_dirty: bool,
    cached_dag: (String, String),
}

impl RunProjection {
    pub fn new(run_id: String) -> Self {
        Self {
            run_id,
            next_ingest_seq: 0,
            seen_ra_ids: BoundedUuidSet::new(MAX_SEEN_IDS),
            seen_noisy_ids: BoundedUuidSet::new(MAX_SEEN_IDS),
            events: VecDeque::new(),
            nodes: HashMap::new(),
            overlays: BTreeMap::new(),
            overlay_stages: HashMap::new(),
            unique_req_msgs: HashSet::new(),
            unique_rep_msgs: HashSet::new(),
            total_req_sends: 0,
            total_rep_sends: 0,
            transport_retries: 0,
            booking_success: 0,
            booking_rejected: 0,
            booking_error: 0,
            telemetry_dropped_seen: false,
            ingest_gap_seen: false,
            seq_collision_seen: false,
            epoch_changed_seen: false,
            lease_expired_seen: false,
            excluded_nodes: HashSet::new(),
            node_seq_trackers: HashMap::new(),
            dag_seqs: HashMap::new(),
            node_seq_event_ids: HashMap::new(),
            node_seq_event_order: VecDeque::new(),
            req_sent: HashMap::new(),
            req_recv: HashMap::new(),
            rep_sent: HashMap::new(),
            rep_recv: HashMap::new(),
            cs_intervals: HashMap::new(),
            dag_dirty: true,
            cached_dag: (
                "OBSERVING".into(),
                "Chưa có phiên CS nào được ghi nhận".into(),
            ),
        }
    }

    pub fn mark_ingest_gap(&mut self) {
        self.ingest_gap_seen = true;
        self.dag_dirty = true;
    }

    pub fn ingest(&mut self, ev: TelemetryEvent) -> Option<IngestedEvent> {
        if !is_valid_node_id(ev.node_id) || ev.node_seq == 0 {
            return None;
        }

        let is_noisy = matches!(ev.kind, EventKind::Heartbeat | EventKind::TransportRetry);
        let is_new_id = if is_noisy {
            self.seen_noisy_ids.insert(ev.event_id)
        } else {
            self.seen_ra_ids.insert(ev.event_id)
        };
        if !is_new_id {
            return None;
        }

        self.next_ingest_seq += 1;
        let seq = self.next_ingest_seq;

        let vertex = (ev.node_id, ev.node_seq);
        let tracker = self.node_seq_trackers.entry(ev.node_id).or_default();

        // Detect (node_id, node_seq) collision from a different event_id (e.g., node restart in same run)
        // in O(1) time without retaining Heartbeat/TransportRetry entries in unbounded maps (#C6).
        if tracker.contains(ev.node_seq) {
            self.seq_collision_seen = true;
            self.dag_dirty = true;
        } else {
            tracker.record(ev.node_seq);
            if !is_noisy {
                self.node_seq_event_ids.insert(vertex, ev.event_id);
                self.node_seq_event_order.push_back(vertex);
                while self.node_seq_event_order.len() > MAX_SEEN_IDS {
                    if let Some(old_v) = self.node_seq_event_order.pop_front() {
                        self.node_seq_event_ids.remove(&old_v);
                    }
                }
                self.dag_seqs
                    .entry(ev.node_id)
                    .or_default()
                    .insert(ev.node_seq);
            }
        }

        let gap_now = tracker.has_gap();
        if gap_now {
            self.dag_dirty = true;
        }

        let node = self
            .nodes
            .entry(ev.node_id)
            .or_insert_with(|| ObservedNode {
                node_id: ev.node_id,
                epoch: ev.epoch,
                clock: ev.clock,
                last_node_seq: 0,
                seq_gap_detected: false,
                last_seen: ev.local_time,
                active_members: vec![1, 2, 3, 4],
                state: "RELEASED".into(),
                active_resource: None,
                active_resources: Vec::new(),
                request_ts: None,
                replies_received: 0,
                replies_expected: 3,
                received_peers: Vec::new(),
                pending_peers: Vec::new(),
            });
        node.epoch = node.epoch.max(ev.epoch);
        node.clock = node.clock.max(ev.clock);
        node.last_node_seq = node.last_node_seq.max(ev.node_seq);
        node.seq_gap_detected = gap_now;
        node.last_seen = Utc::now();

        if let Some(arr) = ev.data.get("active_members").and_then(|v| v.as_array()) {
            let parsed: Vec<NodeId> = arr
                .iter()
                .filter_map(|x| x.as_u64().map(|n| n as NodeId))
                .collect();
            if !parsed.is_empty() {
                node.active_members = parsed;
            }
        }

        let mut recompute_node_id: Option<NodeId> = None;

        match ev.kind {
            EventKind::TransportRetry => {
                // #C5: Count physical retries separately without inflating logical RA messages.
                self.transport_retries += 1;
            }
            EventKind::TelemetryDropped => {
                self.telemetry_dropped_seen = true;
                self.dag_dirty = true;
            }
            EventKind::RequestCreated => {
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    let stage = self.overlay_stages.get(&(res, req_id)).copied();
                    // Bug #49: Only add to wanted_by if this request has NOT already entered/exited CS!
                    if stage.is_none() {
                        self.overlay_stages
                            .insert((res, req_id), OverlayStage::Wanted);
                        let ts = ev
                            .data
                            .get("request_ts")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(ev.clock);
                        let expected = ev
                            .data
                            .get("expected_replies")
                            .and_then(|v| v.as_u64())
                            .map(|v| v as usize)
                            .unwrap_or(3);
                        let ov = self.overlays.entry(res).or_default();
                        if !ov.wanted_by.iter().any(|w| w.request_id == req_id) {
                            ov.wanted_by.push(WaiterOverlay {
                                node_id: ev.node_id,
                                request_ts: ts,
                                request_id: req_id,
                            });
                        }
                        if let Some(obs) = self.nodes.get_mut(&ev.node_id) {
                            let pending: Vec<NodeId> = obs
                                .active_members
                                .iter()
                                .copied()
                                .filter(|&id| id != ev.node_id)
                                .collect();
                            obs.replies_received = 0;
                            obs.replies_expected = expected;
                            obs.received_peers.clear();
                            obs.pending_peers = pending;
                        }
                        recompute_node_id = Some(ev.node_id);
                    }
                }
            }
            EventKind::RequestSent => {
                self.total_req_sends += 1;
                if let Some(mid) = ev.message_id {
                    self.unique_req_msgs.insert(mid);
                    if !insert_min_vertex(&mut self.req_sent, mid, vertex) {
                        self.seq_collision_seen = true;
                    }
                    self.dag_dirty = true;
                }
            }
            EventKind::RequestReceived => {
                if let Some(mid) = ev.message_id {
                    if !insert_min_recv_vertex(&mut self.req_recv, mid, vertex, ev.resource) {
                        self.seq_collision_seen = true;
                    }
                    self.dag_dirty = true;
                }
            }
            EventKind::ReplySent => {
                self.total_rep_sends += 1;
                if let Some(mid) = ev.message_id {
                    self.unique_rep_msgs.insert(mid);
                    if !insert_min_vertex(&mut self.rep_sent, mid, vertex) {
                        self.seq_collision_seen = true;
                    }
                    self.dag_dirty = true;
                }
            }
            EventKind::ReplyReceived => {
                if let Some(mid) = ev.message_id {
                    if !insert_min_recv_vertex(&mut self.rep_recv, mid, vertex, ev.resource) {
                        self.seq_collision_seen = true;
                    }
                    self.dag_dirty = true;
                }
                if let Some(obs) = self.nodes.get_mut(&ev.node_id) {
                    if let Some(rec_arr) = ev.data.get("received_peers").and_then(|v| v.as_array())
                    {
                        obs.received_peers = rec_arr
                            .iter()
                            .filter_map(|x| x.as_u64().map(|n| n as NodeId))
                            .collect();
                        obs.replies_received = obs.received_peers.len();
                    } else if let Some(pid) = ev.peer_id {
                        if !obs.received_peers.contains(&pid) {
                            obs.received_peers.push(pid);
                            obs.received_peers.sort_unstable();
                        }
                        obs.replies_received = obs.received_peers.len();
                    }
                    if let Some(pend_arr) = ev.data.get("pending_peers").and_then(|v| v.as_array())
                    {
                        obs.pending_peers = pend_arr
                            .iter()
                            .filter_map(|x| x.as_u64().map(|n| n as NodeId))
                            .collect();
                    } else if let Some(pid) = ev.peer_id {
                        obs.pending_peers.retain(|&x| x != pid);
                    }
                    if let Some(exp) = ev
                        .data
                        .get("replies_expected")
                        .and_then(|v| v.as_u64())
                        .map(|v| v as usize)
                    {
                        obs.replies_expected = exp;
                    }
                }
            }
            EventKind::EnterCs => {
                self.dag_dirty = true;
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    let stage = self.overlay_stages.get(&(res, req_id)).copied();
                    let ts = ev
                        .data
                        .get("request_ts")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(ev.clock);
                    if stage != Some(OverlayStage::Exited) {
                        self.overlay_stages
                            .insert((res, req_id), OverlayStage::Held);
                        let ov = self.overlays.entry(res).or_default();
                        ov.wanted_by.retain(|w| w.request_id != req_id);
                        ov.held_by = Some(HolderOverlay {
                            node_id: ev.node_id,
                            request_ts: ts,
                            request_id: req_id,
                        });
                        recompute_node_id = Some(ev.node_id);
                    }
                    let iv = self
                        .cs_intervals
                        .entry((res, req_id))
                        .or_insert_with(|| CsInterval {
                            request_id: req_id,
                            resource: res,
                            node_id: ev.node_id,
                            epoch: ev.epoch,
                            enter_vertex: None,
                            exit_vertex: None,
                            evicted_while_open: false,
                        });
                    // #C6: Always record CsInterval.epoch from EnterCs (never overwritten by an earlier-arriving ExitCs).
                    iv.epoch = ev.epoch;
                    match min_vertex_opt(iv.enter_vertex, vertex) {
                        Ok(min_v) => iv.enter_vertex = Some(min_v),
                        Err(()) => self.seq_collision_seen = true,
                    }
                }
            }
            EventKind::ExitCs | EventKind::LeaseExpired => {
                self.dag_dirty = true;
                if ev.kind == EventKind::LeaseExpired {
                    self.lease_expired_seen = true;
                }
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    self.overlay_stages
                        .insert((res, req_id), OverlayStage::Exited);
                    if let Some(ov) = self.overlays.get_mut(&res) {
                        if ov.held_by.as_ref().map(|h| h.request_id) == Some(req_id) {
                            ov.held_by = None;
                        }
                        ov.wanted_by.retain(|w| w.request_id != req_id);
                    }
                    let iv = self
                        .cs_intervals
                        .entry((res, req_id))
                        .or_insert_with(|| CsInterval {
                            request_id: req_id,
                            resource: res,
                            node_id: ev.node_id,
                            epoch: ev.epoch,
                            enter_vertex: None,
                            exit_vertex: None,
                            evicted_while_open: false,
                        });
                    match min_vertex_opt(iv.exit_vertex, vertex) {
                        Ok(min_v) => iv.exit_vertex = Some(min_v),
                        Err(()) => self.seq_collision_seen = true,
                    }
                    recompute_node_id = Some(ev.node_id);
                }
            }
            EventKind::BookingSuccess => self.booking_success += 1,
            EventKind::BookingRejected => self.booking_rejected += 1,
            EventKind::BookingError => {
                self.booking_error += 1;
                // #C6: Clean up overlays & mark Exited for EVERY resource listed in ev.data["resources"] plus ev.resource.
                if let Some(req_id) = ev.request_id {
                    let mut affected: Vec<ResourceId> = ev
                        .data
                        .get("resources")
                        .and_then(|v| serde_json::from_value::<Vec<ResourceId>>(v.clone()).ok())
                        .unwrap_or_default();
                    if let Some(res) = ev.resource {
                        if !affected.contains(&res) {
                            affected.push(res);
                        }
                    }
                    for res in affected {
                        self.overlay_stages
                            .insert((res, req_id), OverlayStage::Exited);
                        if let Some(ov) = self.overlays.get_mut(&res) {
                            if ov.held_by.as_ref().map(|h| h.request_id) == Some(req_id) {
                                ov.held_by = None;
                            }
                            ov.wanted_by.retain(|w| w.request_id != req_id);
                        }
                        recompute_node_id = Some(ev.node_id);
                    }
                }
            }
            EventKind::NodeJoining | EventKind::RejoinRequired => {
                let target = if ev.kind == EventKind::NodeJoining {
                    ev.node_id
                } else {
                    ev.peer_id.unwrap_or(ev.node_id)
                };
                for ov in self.overlays.values_mut() {
                    if ov.held_by.as_ref().map(|h| h.node_id) == Some(target) {
                        ov.held_by = None;
                    }
                    ov.wanted_by.retain(|w| w.node_id != target);
                }
                recompute_node_id = Some(target);
            }
            EventKind::NodeRejoined => {
                // #C6: Clear node from excluded_nodes once it completes Dynamic Re-join!
                self.excluded_nodes.remove(&ev.node_id);
                self.dag_dirty = true;
            }
            EventKind::EpochChanged => {
                self.epoch_changed_seen = true;
                self.dag_dirty = true;
                if let Some(arr) = ev.data.get("active_members").and_then(|v| v.as_array()) {
                    let active_set: HashSet<NodeId> = arr
                        .iter()
                        .filter_map(|x| x.as_u64().map(|n| n as NodeId))
                        .collect();
                    if !active_set.is_empty() {
                        for nid in 1..=MAX_NODE_ID {
                            if active_set.contains(&nid) {
                                // #C6: Remove rejoined node from excluded_nodes!
                                self.excluded_nodes.remove(&nid);
                            } else {
                                self.excluded_nodes.insert(nid);
                                // Mark any currently-open CS interval of this evicted node so future
                                // rejoins never confuse an old crashed CS with a new live CS.
                                for iv in self.cs_intervals.values_mut() {
                                    if iv.node_id == nid
                                        && (iv.enter_vertex.is_none() || iv.exit_vertex.is_none())
                                    {
                                        iv.evicted_while_open = true;
                                    }
                                }
                            }
                        }
                        for ov in self.overlays.values_mut() {
                            if let Some(h) = &ov.held_by {
                                if !active_set.contains(&h.node_id) {
                                    ov.held_by = None;
                                }
                            }
                            ov.wanted_by.retain(|w| active_set.contains(&w.node_id));
                        }
                        for (nid, obs) in &mut self.nodes {
                            if !active_set.contains(nid) {
                                obs.state = "RELEASED".into();
                                obs.active_resource = None;
                                obs.active_resources.clear();
                                obs.request_ts = None;
                                obs.replies_received = 0;
                                obs.received_peers.clear();
                                obs.pending_peers.clear();
                            }
                        }
                    }
                }
            }
            _ => {}
        }

        if let Some(nid) = recompute_node_id {
            self.recompute_observed_node_state(nid);
        }

        let ingested = IngestedEvent {
            ingest_seq: seq,
            event: ev,
        };
        // Bug #47: Cap in-memory event ring buffer (full history is persisted to JSONL on disk).
        self.events.push_back(ingested.clone());
        while self.events.len() > MAX_EVENTS_IN_RAM {
            self.events.pop_front();
        }
        Some(ingested)
    }

    fn recompute_observed_node_state(&mut self, nid: NodeId) {
        let mut next_state = "RELEASED".to_string();
        let mut next_res = None;
        let mut next_ts = None;
        let mut all_active: Vec<ResourceId> = Vec::new();
        for (&r, ov) in &self.overlays {
            if let Some(h) = &ov.held_by {
                if h.node_id == nid {
                    all_active.push(r);
                    if next_state != "HELD" {
                        next_state = "HELD".into();
                        next_res = Some(r);
                        next_ts = Some(h.request_ts);
                    }
                    continue;
                }
            }
            if let Some(w) = ov.wanted_by.iter().find(|w| w.node_id == nid) {
                all_active.push(r);
                if next_state == "RELEASED" {
                    next_state = "WANTED".into();
                    next_res = Some(r);
                    next_ts = Some(w.request_ts);
                }
            }
        }
        all_active.sort_unstable();
        all_active.dedup();
        if let Some(obs) = self.nodes.get_mut(&nid) {
            obs.state = next_state.clone();
            obs.active_resource = next_res;
            obs.active_resources = all_active;
            obs.request_ts = next_ts;
            if next_state == "RELEASED" {
                obs.replies_received = 0;
                obs.received_peers.clear();
                obs.pending_peers.clear();
            }
        }
    }

    /// Cached wrapper around `verify_causal_mutex` so frequent polls don't rerun BFS (#47, #C5).
    pub fn verify_causal_mutex_cached(&mut self) -> (String, String) {
        if self.dag_dirty {
            self.cached_dag = self.verify_causal_mutex();
            self.dag_dirty = false;
        }
        self.cached_dag.clone()
    }

    /// Causal Happens-Before DAG Mutual Exclusion Verifier (Spec 08 Section 5).
    /// NEVER uses cross-node wall-clock timestamps (`local_time`) or ingest order.
    pub fn verify_causal_mutex(&self) -> (String, String) {
        if self.telemetry_dropped_seen || self.ingest_gap_seen {
            return (
                "INCONCLUSIVE".into(),
                "Có khoảng trống telemetry (TELEMETRY_DROPPED hoặc Collector từng tắt) — không đủ bằng chứng nối cạnh DAG".into(),
            );
        }
        if self.seq_collision_seen {
            return (
                "INCONCLUSIVE".into(),
                "Phát hiện trùng (node_id, node_seq) do Node reset/restart trong cùng phiên — không kết luận sai".into(),
            );
        }

        // 1. Check strict node_seq continuity (1..=max_s) in O(1) per node (#35, #C6)
        for (&nid, tracker) in &self.node_seq_trackers {
            if tracker.has_gap() {
                return (
                    "INCONCLUSIVE".into(),
                    format!(
                        "Thiếu node_seq trên Node {} (nhận {}/{} trong khoảng 1..={}, min={}) — không kết luận sai",
                        nid,
                        tracker.total_unique,
                        tracker.max_seq,
                        tracker.max_seq,
                        tracker.min_seq
                    ),
                );
            }
        }

        if self.cs_intervals.is_empty() {
            return (
                "OBSERVING".into(),
                "Chưa có phiên CS nào được ghi nhận".into(),
            );
        }

        // Distinguish live open CS vs a node evicted while HELD by FD_LEASE (#48, #C6)
        let mut crashed_open_cs = false;
        let mut active_open_cs = false;
        for iv in self.cs_intervals.values() {
            if iv.enter_vertex.is_none() || iv.exit_vertex.is_none() {
                if iv.evicted_while_open
                    || (self.epoch_changed_seen && self.excluded_nodes.contains(&iv.node_id))
                {
                    crashed_open_cs = true;
                } else {
                    active_open_cs = true;
                }
            }
        }

        // #C6: Track unmatched SEND/RECEIVE per resource so missing telemetry on seat B
        // NEVER downgrades a proven Mutual Exclusion FAIL on seat A to INCONCLUSIVE!
        let mut unmatched_recv_resources: HashSet<ResourceId> = HashSet::new();
        let mut global_unmatched_recv = false;
        for (mid, &(_v, opt_res)) in &self.rep_recv {
            if !self.rep_sent.contains_key(mid) {
                if let Some(res) = opt_res {
                    unmatched_recv_resources.insert(res);
                } else {
                    global_unmatched_recv = true;
                }
            }
        }
        for (mid, &(_v, opt_res)) in &self.req_recv {
            if !self.req_sent.contains_key(mid) {
                if let Some(res) = opt_res {
                    unmatched_recv_resources.insert(res);
                } else {
                    global_unmatched_recv = true;
                }
            }
        }

        // 2. Build directed adjacency list over RA/CS vertices only (Heartbeat/TransportRetry excluded #C6)
        let mut adj: HashMap<(NodeId, u64), Vec<(NodeId, u64)>> = HashMap::new();
        for (&nid, seqs) in &self.dag_seqs {
            let mut prev: Option<u64> = None;
            for &s in seqs {
                if let Some(p) = prev {
                    adj.entry((nid, p)).or_default().push((nid, s));
                }
                prev = Some(s);
            }
        }
        for (mid, &src) in &self.req_sent {
            if let Some(&(dst, _)) = self.req_recv.get(mid) {
                adj.entry(src).or_default().push(dst);
            }
        }
        for (mid, &src) in &self.rep_sent {
            if let Some(&(dst, _)) = self.rep_recv.get(mid) {
                adj.entry(src).or_default().push(dst);
            }
        }

        // 3. Group completed CS intervals by resource (deterministic BTreeMap) and check strict pairwise order
        let mut by_resource: BTreeMap<ResourceId, Vec<&CsInterval>> = BTreeMap::new();
        for iv in self.cs_intervals.values() {
            if let (Some(en), Some(ex)) = (iv.enter_vertex, iv.exit_vertex) {
                if en.0 != ex.0 || en.1 >= ex.1 {
                    return (
                        "FAIL".into(),
                        format!(
                            "Thứ tự cục bộ bất hợp lệ ENTER_CS {:?} >= EXIT_CS {:?} trên {}:{}",
                            en, ex, iv.resource.showtime_id, iv.resource.seat_id
                        ),
                    );
                }
                by_resource.entry(iv.resource).or_default().push(iv);
            }
        }

        let mut pairs_checked = 0usize;
        let mut cross_epoch_unlinked = false;
        let mut unmatched_inconclusive_detail: Option<String> = None;

        for (res, list) in by_resource {
            let res_unmatched = global_unmatched_recv || unmatched_recv_resources.contains(&res);
            for i in 0..list.len() {
                for j in (i + 1)..list.len() {
                    pairs_checked += 1;
                    let a = list[i];
                    let b = list[j];
                    let a_before_b = match (a.exit_vertex, b.enter_vertex) {
                        (Some(ex), Some(en)) => can_reach_strict(&adj, ex, en),
                        _ => false,
                    };
                    let b_before_a = match (b.exit_vertex, a.enter_vertex) {
                        (Some(ex), Some(en)) => can_reach_strict(&adj, ex, en),
                        _ => false,
                    };
                    if a_before_b && b_before_a {
                        return (
                            "FAIL".into(),
                            format!(
                                "Phát hiện chu trình nhân quả giữa CS {} và {} trên {}:{}",
                                a.request_id, b.request_id, res.showtime_id, res.seat_id
                            ),
                        );
                    }
                    if !a_before_b && !b_before_a {
                        if res_unmatched {
                            if unmatched_inconclusive_detail.is_none() {
                                unmatched_inconclusive_detail = Some(format!(
                                    "Đang thiếu cặp SEND/RECEIVE tương ứng trên {}:{} — chưa đủ cạnh để kết luận",
                                    res.showtime_id, res.seat_id
                                ));
                            }
                            continue;
                        }
                        if (self.epoch_changed_seen || self.lease_expired_seen)
                            && a.epoch != b.epoch
                        {
                            cross_epoch_unlinked = true;
                            continue;
                        }
                        return (
                            "FAIL".into(),
                            format!(
                                "Không tồn tại đường đi happens-before giữa CS {} và {} trên {}:{}",
                                a.request_id, b.request_id, res.showtime_id, res.seat_id
                            ),
                        );
                    }
                }
            }
        }

        if active_open_cs {
            return (
                "OBSERVING".into(),
                "Đang có phiên CS hoạt động (chưa đủ cặp ENTER_CS / EXIT_CS)".into(),
            );
        }

        if let Some(detail) = unmatched_inconclusive_detail {
            return ("INCONCLUSIVE".into(), detail);
        }

        if crashed_open_cs || cross_epoch_unlinked {
            return (
                "INCONCLUSIVE".into(),
                format!(
                    "Phiên FD_LEASE có chuyển Epoch / Lease-Expiry (bảo vệ bởi T_lease + PG Fencing Token; {} cặp CS trong cùng epoch hợp lệ)",
                    pairs_checked
                ),
            );
        }

        (
            "PASS".into(),
            format!(
                "Trace đầy đủ — đã kiểm chứng tuần tự hóa nhân quả cho {} cặp CS",
                pairs_checked
            ),
        )
    }

    pub fn snapshot(&self, ingest_enabled: bool) -> RunSnapshot {
        let (mutex_status, mutex_detail) = if !ingest_enabled {
            (
                "INCONCLUSIVE".into(),
                "Collector đang tắt (TC11) — khoảng log không đầy đủ".into(),
            )
        } else if !self.dag_dirty {
            self.cached_dag.clone()
        } else {
            self.verify_causal_mutex()
        };

        let mut nodes: Vec<ObservedNode> = self.nodes.values().cloned().collect();
        nodes.sort_by_key(|n| n.node_id);

        let overlays = self
            .overlays
            .iter()
            .map(|(res, ov)| (res.key_string(), ov.clone()))
            .collect();

        let recent_events = self
            .events
            .iter()
            .rev()
            .filter(|ie| ie.event.kind != EventKind::Heartbeat)
            .take(150)
            .cloned()
            .collect();

        RunSnapshot {
            run_id: self.run_id.clone(),
            watermark_seq: self.next_ingest_seq,
            ingest_enabled,
            mutex_status,
            mutex_detail,
            unique_requests: self.unique_req_msgs.len(),
            unique_replies: self.unique_rep_msgs.len(),
            booking_success: self.booking_success,
            booking_rejected: self.booking_rejected,
            booking_error: self.booking_error,
            nodes,
            overlays,
            recent_events,
        }
    }
}

fn insert_min_vertex(map: &mut HashMap<Uuid, (NodeId, u64)>, mid: Uuid, v: (NodeId, u64)) -> bool {
    match map.get_mut(&mid) {
        Some(cur) => {
            if cur.0 != v.0 {
                warn!(
                    "dag_vertex_node_mismatch: msg_id={} existing_node={} incoming_node={}",
                    mid, cur.0, v.0
                );
                return false;
            }
            if v.1 < cur.1 {
                *cur = v;
            }
            true
        }
        None => {
            map.insert(mid, v);
            true
        }
    }
}

fn insert_min_recv_vertex(
    map: &mut HashMap<Uuid, ((NodeId, u64), Option<ResourceId>)>,
    mid: Uuid,
    v: (NodeId, u64),
    res: Option<ResourceId>,
) -> bool {
    match map.get_mut(&mid) {
        Some((cur, cur_res)) => {
            if cur.0 != v.0 {
                warn!(
                    "dag_recv_vertex_node_mismatch: msg_id={} existing_node={} incoming_node={}",
                    mid, cur.0, v.0
                );
                return false;
            }
            if v.1 < cur.1 {
                *cur = v;
            }
            if cur_res.is_none() && res.is_some() {
                *cur_res = res;
            }
            true
        }
        None => {
            map.insert(mid, (v, res));
            true
        }
    }
}

fn min_vertex_opt(cur: Option<(NodeId, u64)>, v: (NodeId, u64)) -> Result<(NodeId, u64), ()> {
    match cur {
        Some(prev) if prev.0 != v.0 => Err(()),
        Some(prev) if prev.1 <= v.1 => Ok(prev),
        _ => Ok(v),
    }
}

/// Strict reachability (`start` reaches `target` in >= 1 directed edge, never treating start == target as valid #48).
fn can_reach_strict(
    adj: &HashMap<(NodeId, u64), Vec<(NodeId, u64)>>,
    start: (NodeId, u64),
    target: (NodeId, u64),
) -> bool {
    if start == target {
        return false;
    }
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    visited.insert(start);
    queue.push_back(start);
    while let Some(cur) = queue.pop_front() {
        if let Some(neighbors) = adj.get(&cur) {
            for &nxt in neighbors {
                if nxt == target {
                    return true;
                }
                if visited.insert(nxt) {
                    queue.push_back(nxt);
                }
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn mk_ev(
        node_id: NodeId,
        node_seq: u64,
        kind: EventKind,
        res: ResourceId,
        req_id: Uuid,
        msg_id: Option<Uuid>,
    ) -> TelemetryEvent {
        TelemetryEvent {
            event_id: Uuid::new_v4(),
            run_id: "t1".into(),
            node_id,
            node_seq,
            epoch: 1,
            clock: node_seq,
            mono_ms: node_seq * 10,
            kind,
            peer_id: None,
            request_id: Some(req_id),
            message_id: msg_id,
            resource: Some(res),
            local_time: Utc::now(),
            data: json!({}),
        }
    }

    #[test]
    fn dag_passes_even_when_events_arrive_out_of_order_and_ignores_replay_overwrite() {
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let rep_msg = Uuid::new_v4();

        let evs = vec![
            mk_ev(2, 3, EventKind::ExitCs, res, r2, None),
            mk_ev(2, 2, EventKind::EnterCs, res, r2, None),
            mk_ev(2, 1, EventKind::ReplyReceived, res, r2, Some(rep_msg)),
            mk_ev(2, 4, EventKind::ReplyReceived, res, r2, Some(rep_msg)),
            mk_ev(1, 3, EventKind::ReplySent, res, r2, Some(rep_msg)),
            mk_ev(1, 4, EventKind::ReplySent, res, r2, Some(rep_msg)),
            mk_ev(1, 2, EventKind::ExitCs, res, r1, None),
            mk_ev(1, 1, EventKind::EnterCs, res, r1, None),
        ];
        for e in evs {
            proj.ingest(e);
        }

        let (status, detail) = proj.verify_causal_mutex();
        assert_eq!(status, "PASS", "detail={detail}");
    }

    #[test]
    fn dag_verifier_detects_real_mutual_exclusion_fail() {
        let mut proj = RunProjection::new("t-fail".into());
        let seat_a = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();

        // Both Node 1 and Node 2 enter & exit CS on the exact same seat in epoch 1
        // with complete contiguous sequences and ZERO causal happens-before edge between them.
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, seat_a, r1, None));
        proj.ingest(mk_ev(1, 2, EventKind::ExitCs, seat_a, r1, None));
        proj.ingest(mk_ev(2, 1, EventKind::EnterCs, seat_a, r2, None));
        proj.ingest(mk_ev(2, 2, EventKind::ExitCs, seat_a, r2, None));

        let (status, detail) = proj.verify_causal_mutex();
        assert_eq!(
            status, "FAIL",
            "overlapping CS with no causal path MUST return FAIL, got detail={detail}"
        );
    }

    #[test]
    fn dag_verifier_per_seat_unmatched_recv_does_not_mask_fail_on_other_seat() {
        let mut proj = RunProjection::new("t-per-seat".into());
        let seat_a = ResourceId::new(101, 5);
        let seat_b = ResourceId::new(101, 6);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let rb = Uuid::new_v4();
        let orphan_msg = Uuid::new_v4();

        // Seat A: proven Mutual Exclusion FAIL (N1 & N2 both enter/exit seat A concurrently, no causal link)
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, seat_a, r1, None));
        proj.ingest(mk_ev(1, 2, EventKind::ExitCs, seat_a, r1, None));
        proj.ingest(mk_ev(2, 1, EventKind::EnterCs, seat_a, r2, None));
        proj.ingest(mk_ev(2, 2, EventKind::ExitCs, seat_a, r2, None));

        // Seat B: unmatched ReplyReceived on Node 3 (ReplySent missing for seat B!)
        proj.ingest(mk_ev(
            3,
            1,
            EventKind::ReplyReceived,
            seat_b,
            rb,
            Some(orphan_msg),
        ));
        proj.ingest(mk_ev(3, 2, EventKind::EnterCs, seat_b, rb, None));
        proj.ingest(mk_ev(3, 3, EventKind::ExitCs, seat_b, rb, None));

        // Unmatched recv on seat B MUST NOT downgrade the proven FAIL on seat A to INCONCLUSIVE!
        let (status, detail) = proj.verify_causal_mutex();
        assert_eq!(
            status, "FAIL",
            "seat B unmatched recv masked seat A FAIL: detail={detail}"
        );
    }

    #[test]
    fn dag_verifier_clears_excluded_node_after_rejoin() {
        let mut proj = RunProjection::new("t-rejoin".into());
        let seat = ResourceId::new(101, 5);
        let r_rejoin = Uuid::new_v4();

        // Node 1 observes Epoch 2 excluding Node 4
        let mut ep2 = mk_ev(1, 1, EventKind::EpochChanged, seat, Uuid::new_v4(), None);
        ep2.epoch = 2;
        ep2.data = json!({ "active_members": [1, 2, 3] });
        proj.ingest(ep2);
        assert!(proj.excluded_nodes.contains(&4));

        // Node 4 rejoins via NodeRejoined AND Epoch 3 includes [1, 2, 3, 4]
        let mut rejoined = mk_ev(4, 1, EventKind::NodeRejoined, seat, Uuid::new_v4(), None);
        rejoined.epoch = 3;
        proj.ingest(rejoined);
        assert!(
            !proj.excluded_nodes.contains(&4),
            "NodeRejoined must clear node 4 from excluded_nodes"
        );

        let mut ep3 = mk_ev(1, 2, EventKind::EpochChanged, seat, Uuid::new_v4(), None);
        ep3.epoch = 3;
        ep3.data = json!({ "active_members": [1, 2, 3, 4] });
        proj.ingest(ep3);
        assert!(!proj.excluded_nodes.contains(&4));

        // Now Node 4 enters a live CS in epoch 3 (ExitCs not yet arrived):
        // must be OBSERVING (active live CS), NOT INCONCLUSIVE (falsely treated as crashed_open_cs)!
        let mut enter4 = mk_ev(4, 2, EventKind::EnterCs, seat, r_rejoin, None);
        enter4.epoch = 3;
        proj.ingest(enter4);

        let (status, detail) = proj.verify_causal_mutex();
        assert_eq!(
            status, "OBSERVING",
            "rejoined node live CS must be OBSERVING, got {status}: {detail}"
        );
    }

    #[test]
    fn dag_verifier_marks_inconclusive_on_telemetry_dropped_or_seq_gap() {
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();

        // 1. TELEMETRY_DROPPED -> INCONCLUSIVE
        let mut proj_drop = RunProjection::new("t-drop".into());
        proj_drop.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        proj_drop.ingest(mk_ev(1, 2, EventKind::TelemetryDropped, res, r1, None));
        proj_drop.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        assert_eq!(proj_drop.verify_causal_mutex().0, "INCONCLUSIVE");

        // 2. Missing middle node_seq -> INCONCLUSIVE & O(1) seq_gap_detected
        let mut proj_gap = RunProjection::new("t-gap".into());
        proj_gap.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        proj_gap.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        assert_eq!(proj_gap.verify_causal_mutex().0, "INCONCLUSIVE");
        assert!(proj_gap.nodes[&1].seq_gap_detected);

        // 3. Missing head seq 1 (starts at seq 2) -> INCONCLUSIVE
        let mut proj_head = RunProjection::new("t-head".into());
        proj_head.ingest(mk_ev(1, 2, EventKind::EnterCs, res, r1, None));
        proj_head.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        assert_eq!(proj_head.verify_causal_mutex().0, "INCONCLUSIVE");

        // 4. Unmatched ReplyReceived on the SAME seat -> INCONCLUSIVE
        let mut proj_unmatched = RunProjection::new("t-unmatched".into());
        let r2 = Uuid::new_v4();
        let mid = Uuid::new_v4();
        proj_unmatched.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        proj_unmatched.ingest(mk_ev(1, 2, EventKind::ExitCs, res, r1, None));
        proj_unmatched.ingest(mk_ev(2, 1, EventKind::ReplyReceived, res, r2, Some(mid)));
        proj_unmatched.ingest(mk_ev(2, 2, EventKind::EnterCs, res, r2, None));
        proj_unmatched.ingest(mk_ev(2, 3, EventKind::ExitCs, res, r2, None));
        assert_eq!(proj_unmatched.verify_causal_mutex().0, "INCONCLUSIVE");
    }

    #[test]
    fn overlay_is_monotonic_epoch_preserved_and_multiseat_booking_error_clears_all_seats() {
        let mut proj = RunProjection::new("t-ov".into());
        let seat5 = ResourceId::new(101, 5);
        let seat6 = ResourceId::new(101, 6);
        let r1 = Uuid::new_v4();

        // ExitCs (epoch 2) arrives BEFORE EnterCs (epoch 1): overlay stays exited AND CsInterval.epoch == 1!
        let mut ex = mk_ev(1, 2, EventKind::ExitCs, seat5, r1, None);
        ex.epoch = 2;
        let mut en = mk_ev(1, 1, EventKind::EnterCs, seat5, r1, None);
        en.epoch = 1;
        proj.ingest(ex);
        proj.ingest(en);
        assert!(proj
            .overlays
            .get(&seat5)
            .and_then(|o| o.held_by.as_ref())
            .is_none());
        assert_eq!(proj.cs_intervals[&(seat5, r1)].epoch, 1);

        // Multi-seat BookingError clears wanted_by on ALL seats in ev.data.resources!
        let r_batch = Uuid::new_v4();
        proj.ingest(mk_ev(2, 1, EventKind::RequestCreated, seat5, r_batch, None));
        proj.ingest(mk_ev(2, 2, EventKind::RequestCreated, seat6, r_batch, None));
        assert_eq!(proj.overlays[&seat5].wanted_by.len(), 1);
        assert_eq!(proj.overlays[&seat6].wanted_by.len(), 1);

        let mut berr = mk_ev(2, 3, EventKind::BookingError, seat5, r_batch, None);
        berr.data = json!({
            "error_code": "DB_ROLLED_BACK_READ_ERR",
            "resources": [seat5, seat6]
        });
        proj.ingest(berr);
        assert!(proj.overlays[&seat5].wanted_by.is_empty());
        assert!(proj.overlays[&seat6].wanted_by.is_empty());
        assert_eq!(
            proj.overlay_stages.get(&(seat6, r_batch)),
            Some(&OverlayStage::Exited)
        );
    }

    #[test]
    fn heartbeat_and_transport_retry_are_excluded_from_dag_and_ra_seen_sets() {
        let mut proj = RunProjection::new("t-hb".into());
        let seat = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, seat, r1, None));
        for seq in 2..=25 {
            let kind = if seq % 2 == 0 {
                EventKind::Heartbeat
            } else {
                EventKind::TransportRetry
            };
            proj.ingest(mk_ev(1, seq, kind, seat, r1, None));
        }
        proj.ingest(mk_ev(1, 26, EventKind::ExitCs, seat, r1, None));

        // DAG only holds the 2 non-noisy vertices (seq 1 & seq 26), NOT the 24 Heartbeat/TransportRetry events!
        assert_eq!(proj.dag_seqs[&1].len(), 2);
        assert_eq!(proj.seen_ra_ids.len(), 2);
        assert_eq!(proj.node_seq_event_ids.len(), 2);
        assert_eq!(proj.transport_retries, 12);
        assert!(!proj.nodes[&1].seq_gap_detected);
        assert_eq!(proj.verify_causal_mutex().0, "PASS");
    }
}

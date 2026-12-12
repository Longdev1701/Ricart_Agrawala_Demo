use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use shared::{
    EventKind, HolderOverlay, NodeId, RaSeatOverlay, ResourceId, TelemetryEvent, WaiterOverlay,
};
use std::collections::{HashMap, HashSet, VecDeque};
use uuid::Uuid;

pub const MAX_EVENTS_IN_RAM: usize = 20_000;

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
}

/// Monotonic per-(resource, request_id) lifecycle stage so out-of-order events never stick (#49).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum OverlayStage {
    Wanted = 1,
    Held = 2,
    Exited = 3,
}

pub struct RunProjection {
    pub run_id: String,
    pub next_ingest_seq: u64,
    pub seen_event_ids: HashSet<Uuid>,
    pub events: VecDeque<IngestedEvent>,
    pub nodes: HashMap<NodeId, ObservedNode>,
    pub overlays: HashMap<ResourceId, RaSeatOverlay>,
    overlay_stages: HashMap<(ResourceId, Uuid), OverlayStage>,
    pub unique_req_msgs: HashSet<Uuid>,
    pub unique_rep_msgs: HashSet<Uuid>,
    pub total_req_sends: usize,
    pub total_rep_sends: usize,
    pub booking_success: usize,
    pub booking_rejected: usize,
    pub booking_error: usize,
    pub telemetry_dropped_seen: bool,
    pub ingest_gap_seen: bool,
    pub seq_collision_seen: bool,
    pub epoch_changed_seen: bool,
    pub lease_expired_seen: bool,
    excluded_nodes: HashSet<NodeId>,
    // DAG tracking structures (always keeping minimum node_seq per message_id #31)
    node_seqs: HashMap<NodeId, HashSet<u64>>,
    node_seq_event_ids: HashMap<(NodeId, u64), Uuid>,
    req_sent: HashMap<Uuid, (NodeId, u64)>,
    req_recv: HashMap<Uuid, (NodeId, u64)>,
    rep_sent: HashMap<Uuid, (NodeId, u64)>,
    rep_recv: HashMap<Uuid, (NodeId, u64)>,
    cs_intervals: HashMap<(ResourceId, Uuid), CsInterval>,
    // Cached DAG verification result (#47)
    dag_dirty: bool,
    cached_dag: (String, String),
}

impl RunProjection {
    pub fn new(run_id: String) -> Self {
        Self {
            run_id,
            next_ingest_seq: 0,
            seen_event_ids: HashSet::new(),
            events: VecDeque::new(),
            nodes: HashMap::new(),
            overlays: HashMap::new(),
            overlay_stages: HashMap::new(),
            unique_req_msgs: HashSet::new(),
            unique_rep_msgs: HashSet::new(),
            total_req_sends: 0,
            total_rep_sends: 0,
            booking_success: 0,
            booking_rejected: 0,
            booking_error: 0,
            telemetry_dropped_seen: false,
            ingest_gap_seen: false,
            seq_collision_seen: false,
            epoch_changed_seen: false,
            lease_expired_seen: false,
            excluded_nodes: HashSet::new(),
            node_seqs: HashMap::new(),
            node_seq_event_ids: HashMap::new(),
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
        if !self.seen_event_ids.insert(ev.event_id) {
            return None;
        }
        self.next_ingest_seq += 1;
        let seq = self.next_ingest_seq;

        let vertex = (ev.node_id, ev.node_seq);
        // Bug #35: Detect (node_id, node_seq) collision from different event_id (e.g. node restart in same run)
        if let Some(&prev_ev_id) = self.node_seq_event_ids.get(&vertex) {
            if prev_ev_id != ev.event_id {
                self.seq_collision_seen = true;
                self.dag_dirty = true;
            }
        } else {
            self.node_seq_event_ids.insert(vertex, ev.event_id);
        }
        self.node_seqs
            .entry(ev.node_id)
            .or_default()
            .insert(ev.node_seq);

        let gap_now = {
            let seqs = &self.node_seqs[&ev.node_id];
            if let (Some(&min_s), Some(&max_s)) = (seqs.iter().min(), seqs.iter().max()) {
                min_s != 1 || (seqs.len() as u64) < max_s
            } else {
                false
            }
        };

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
                    // Bug #31: Always keep the earliest (minimum node_seq) logical send!
                    insert_min_vertex(&mut self.req_sent, mid, vertex);
                    self.dag_dirty = true;
                }
            }
            EventKind::RequestReceived => {
                if let Some(mid) = ev.message_id {
                    insert_min_vertex(&mut self.req_recv, mid, vertex);
                    self.dag_dirty = true;
                }
            }
            EventKind::ReplySent => {
                self.total_rep_sends += 1;
                if let Some(mid) = ev.message_id {
                    self.unique_rep_msgs.insert(mid);
                    insert_min_vertex(&mut self.rep_sent, mid, vertex);
                    self.dag_dirty = true;
                }
            }
            EventKind::ReplyReceived => {
                if let Some(mid) = ev.message_id {
                    insert_min_vertex(&mut self.rep_recv, mid, vertex);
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
                    // Bug #49: Only mark held_by if this request hasn't already exited (out-of-order ExitCs)!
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
                        });
                    iv.enter_vertex = Some(min_vertex_opt(iv.enter_vertex, vertex));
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
                        });
                    iv.exit_vertex = Some(min_vertex_opt(iv.exit_vertex, vertex));
                    recompute_node_id = Some(ev.node_id);
                }
            }
            EventKind::BookingSuccess => self.booking_success += 1,
            EventKind::BookingRejected => self.booking_rejected += 1,
            EventKind::BookingError => {
                self.booking_error += 1;
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    if let Some(ov) = self.overlays.get_mut(&res) {
                        ov.wanted_by.retain(|w| w.request_id != req_id);
                    }
                    recompute_node_id = Some(ev.node_id);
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
            EventKind::EpochChanged => {
                self.epoch_changed_seen = true;
                self.dag_dirty = true;
                if let Some(arr) = ev.data.get("active_members").and_then(|v| v.as_array()) {
                    let active_set: HashSet<NodeId> = arr
                        .iter()
                        .filter_map(|x| x.as_u64().map(|n| n as NodeId))
                        .collect();
                    if !active_set.is_empty() {
                        for nid in 1..=4u32 {
                            if !active_set.contains(&nid) {
                                self.excluded_nodes.insert(nid);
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

    /// Cached wrapper around `verify_causal_mutex` so frequent polls don't rerun BFS (#47).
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

        // 1. Check strict node_seq continuity (1..=max_s) for every node (#35)
        for (&nid, seqs) in &self.node_seqs {
            if let (Some(&min_s), Some(&max_s)) = (seqs.iter().min(), seqs.iter().max()) {
                if min_s != 1 || (seqs.len() as u64) < max_s {
                    return (
                        "INCONCLUSIVE".into(),
                        format!(
                            "Thiếu node_seq trên Node {} (nhận {}/{} trong khoảng 1..={}, min={}) — không kết luận sai",
                            nid,
                            seqs.len(),
                            max_s,
                            max_s,
                            min_s
                        ),
                    );
                }
            }
        }

        if self.cs_intervals.is_empty() {
            return (
                "OBSERVING".into(),
                "Chưa có phiên CS nào được ghi nhận".into(),
            );
        }

        // Bug #48: Distinguish an active open CS vs a node that crashed while HELD and was excluded by FD_LEASE!
        let mut crashed_open_cs = false;
        for iv in self.cs_intervals.values() {
            if iv.enter_vertex.is_none() || iv.exit_vertex.is_none() {
                if self.epoch_changed_seen && self.excluded_nodes.contains(&iv.node_id) {
                    crashed_open_cs = true;
                } else {
                    return (
                        "OBSERVING".into(),
                        "Đang có phiên CS hoạt động (chưa đủ cặp ENTER_CS / EXIT_CS)".into(),
                    );
                }
            }
        }

        // Bug #36: Check SEND/RECEIVE completeness before ever declaring FAIL!
        let unmatched_recv = self
            .rep_recv
            .keys()
            .any(|mid| !self.rep_sent.contains_key(mid))
            || self
                .req_recv
                .keys()
                .any(|mid| !self.req_sent.contains_key(mid));

        // 2. Build directed adjacency list over vertices (node_id, node_seq)
        let mut adj: HashMap<(NodeId, u64), Vec<(NodeId, u64)>> = HashMap::new();
        for (&nid, seqs) in &self.node_seqs {
            let mut sorted: Vec<u64> = seqs.iter().copied().collect();
            sorted.sort_unstable();
            for pair in sorted.windows(2) {
                adj.entry((nid, pair[0])).or_default().push((nid, pair[1]));
            }
        }
        for (mid, &src) in &self.req_sent {
            if let Some(&dst) = self.req_recv.get(mid) {
                adj.entry(src).or_default().push(dst);
            }
        }
        for (mid, &src) in &self.rep_sent {
            if let Some(&dst) = self.rep_recv.get(mid) {
                adj.entry(src).or_default().push(dst);
            }
        }

        // 3. Group completed CS intervals by resource and check strict pairwise happens-before order
        let mut by_resource: HashMap<ResourceId, Vec<&CsInterval>> = HashMap::new();
        for iv in self.cs_intervals.values() {
            if let (Some(en), Some(ex)) = (iv.enter_vertex, iv.exit_vertex) {
                // Bug #48: Verify local program order enter.seq < exit.seq!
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
        for (res, list) in by_resource {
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
                    // Bug #48: Cycle detection (a -> b AND b -> a is impossible in a valid DAG!)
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
                        if unmatched_recv {
                            return (
                                "INCONCLUSIVE".into(),
                                "Đang thiếu cặp SEND/RECEIVE tương ứng trên LAN — chưa đủ cạnh để kết luận".into(),
                            );
                        }
                        if (self.epoch_changed_seen || self.lease_expired_seen)
                            && a.epoch != b.epoch
                        {
                            // Bug #48: Cross-epoch CS after FD_LEASE exclusion / lease expiry has
                            // safety guaranteed by T_lease + PG Fencing Token rather than direct REPLY edge.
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

fn insert_min_vertex(map: &mut HashMap<Uuid, (NodeId, u64)>, mid: Uuid, v: (NodeId, u64)) {
    map.entry(mid)
        .and_modify(|cur| {
            if v.1 < cur.1 {
                *cur = v;
            }
        })
        .or_insert(v);
}

fn min_vertex_opt(cur: Option<(NodeId, u64)>, v: (NodeId, u64)) -> (NodeId, u64) {
    match cur {
        Some(prev) if prev.1 <= v.1 => prev,
        _ => v,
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
        // Tests both out-of-order arrival AND #31 DecisionCache replay not overwriting earliest rep_sent/rep_recv!
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let rep_msg = Uuid::new_v4();

        let evs = vec![
            mk_ev(2, 3, EventKind::ExitCs, res, r2, None),
            mk_ev(2, 2, EventKind::EnterCs, res, r2, None),
            mk_ev(2, 1, EventKind::ReplyReceived, res, r2, Some(rep_msg)),
            // Late duplicate replay arrives AFTER N2 exited CS (seq 4) — must NOT overwrite seq 1!
            mk_ev(2, 4, EventKind::ReplyReceived, res, r2, Some(rep_msg)),
            mk_ev(1, 3, EventKind::ReplySent, res, r2, Some(rep_msg)),
            // Late DecisionCache replay on N1 at seq 4 — must NOT overwrite seq 3!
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
    fn dag_returns_inconclusive_on_node_seq_gap_or_missing_head_or_unmatched_recv() {
        // #35: missing middle seq
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        proj.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        assert_eq!(proj.verify_causal_mutex().0, "INCONCLUSIVE");
        assert!(proj.nodes[&1].seq_gap_detected);

        // #35: missing head seq 1 (starts at seq 2)
        let mut proj2 = RunProjection::new("t1".into());
        proj2.ingest(mk_ev(1, 2, EventKind::EnterCs, res, r1, None));
        proj2.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        assert_eq!(proj2.verify_causal_mutex().0, "INCONCLUSIVE");

        // #36: unmatched ReplyReceived (ReplySent not arrived yet) -> INCONCLUSIVE instead of false FAIL
        let mut proj3 = RunProjection::new("t1".into());
        let r2 = Uuid::new_v4();
        let mid = Uuid::new_v4();
        proj3.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        proj3.ingest(mk_ev(1, 2, EventKind::ExitCs, res, r1, None));
        proj3.ingest(mk_ev(2, 1, EventKind::ReplyReceived, res, r2, Some(mid)));
        proj3.ingest(mk_ev(2, 2, EventKind::EnterCs, res, r2, None));
        proj3.ingest(mk_ev(2, 3, EventKind::ExitCs, res, r2, None));
        assert_eq!(proj3.verify_causal_mutex().0, "INCONCLUSIVE");
    }

    #[test]
    fn overlay_is_monotonic_when_exit_arrives_before_enter() {
        // #49: ExitCs arriving before EnterCs must never leave stuck held_by
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        proj.ingest(mk_ev(1, 2, EventKind::ExitCs, res, r1, None));
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        assert!(proj
            .overlays
            .get(&res)
            .and_then(|o| o.held_by.as_ref())
            .is_none());
    }
}

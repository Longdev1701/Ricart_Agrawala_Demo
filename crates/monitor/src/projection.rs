use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use shared::{
    EventKind, HolderOverlay, NodeId, RaSeatOverlay, ResourceId, TelemetryEvent, WaiterOverlay,
};
use std::collections::{HashMap, HashSet, VecDeque};
use uuid::Uuid;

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
    pub request_ts: Option<u64>,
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
    enter_vertex: Option<(NodeId, u64)>,
    exit_vertex: Option<(NodeId, u64)>,
}

pub struct RunProjection {
    pub run_id: String,
    pub next_ingest_seq: u64,
    pub seen_event_ids: HashSet<Uuid>,
    pub events: Vec<IngestedEvent>,
    pub nodes: HashMap<NodeId, ObservedNode>,
    pub overlays: HashMap<ResourceId, RaSeatOverlay>,
    pub unique_req_msgs: HashSet<Uuid>,
    pub unique_rep_msgs: HashSet<Uuid>,
    pub booking_success: usize,
    pub booking_rejected: usize,
    pub booking_error: usize,
    pub telemetry_dropped_seen: bool,
    // DAG tracking structures
    node_seqs: HashMap<NodeId, HashSet<u64>>,
    req_sent: HashMap<Uuid, (NodeId, u64)>,
    req_recv: HashMap<Uuid, (NodeId, u64)>,
    rep_sent: HashMap<Uuid, (NodeId, u64)>,
    rep_recv: HashMap<Uuid, (NodeId, u64)>,
    cs_intervals: HashMap<(ResourceId, Uuid), CsInterval>,
}

impl RunProjection {
    pub fn new(run_id: String) -> Self {
        Self {
            run_id,
            next_ingest_seq: 0,
            seen_event_ids: HashSet::new(),
            events: Vec::new(),
            nodes: HashMap::new(),
            overlays: HashMap::new(),
            unique_req_msgs: HashSet::new(),
            unique_rep_msgs: HashSet::new(),
            booking_success: 0,
            booking_rejected: 0,
            booking_error: 0,
            telemetry_dropped_seen: false,
            node_seqs: HashMap::new(),
            req_sent: HashMap::new(),
            req_recv: HashMap::new(),
            rep_sent: HashMap::new(),
            rep_recv: HashMap::new(),
            cs_intervals: HashMap::new(),
        }
    }

    pub fn ingest(&mut self, ev: TelemetryEvent) -> Option<IngestedEvent> {
        if !self.seen_event_ids.insert(ev.event_id) {
            return None;
        }
        self.next_ingest_seq += 1;
        let seq = self.next_ingest_seq;

        let vertex = (ev.node_id, ev.node_seq);
        self.node_seqs
            .entry(ev.node_id)
            .or_default()
            .insert(ev.node_seq);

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
                request_ts: None,
            });
        node.epoch = node.epoch.max(ev.epoch);
        node.clock = node.clock.max(ev.clock);
        node.last_node_seq = node.last_node_seq.max(ev.node_seq);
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

        match ev.kind {
            EventKind::TelemetryDropped => {
                self.telemetry_dropped_seen = true;
            }
            EventKind::RequestCreated => {
                node.state = "WANTED".into();
                node.active_resource = ev.resource;
                node.request_ts = ev
                    .data
                    .get("request_ts")
                    .and_then(|v| v.as_u64())
                    .or(Some(ev.clock));
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    let ov = self.overlays.entry(res).or_default();
                    if !ov.wanted_by.iter().any(|w| w.request_id == req_id) {
                        ov.wanted_by.push(WaiterOverlay {
                            node_id: ev.node_id,
                            request_ts: node.request_ts.unwrap_or(ev.clock),
                            request_id: req_id,
                        });
                    }
                }
            }
            EventKind::RequestSent => {
                if let Some(mid) = ev.message_id {
                    self.unique_req_msgs.insert(mid);
                    self.req_sent.insert(mid, vertex);
                }
            }
            EventKind::RequestReceived => {
                if let Some(mid) = ev.message_id {
                    self.req_recv.insert(mid, vertex);
                }
            }
            EventKind::ReplySent => {
                if let Some(mid) = ev.message_id {
                    self.unique_rep_msgs.insert(mid);
                    self.rep_sent.insert(mid, vertex);
                }
            }
            EventKind::ReplyReceived => {
                if let Some(mid) = ev.message_id {
                    self.rep_recv.insert(mid, vertex);
                }
            }
            EventKind::EnterCs => {
                node.state = "HELD".into();
                node.active_resource = ev.resource;
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    let ts = ev
                        .data
                        .get("request_ts")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(ev.clock);
                    let ov = self.overlays.entry(res).or_default();
                    ov.wanted_by.retain(|w| w.request_id != req_id);
                    ov.held_by = Some(HolderOverlay {
                        node_id: ev.node_id,
                        request_ts: ts,
                        request_id: req_id,
                    });
                    let iv = self
                        .cs_intervals
                        .entry((res, req_id))
                        .or_insert_with(|| CsInterval {
                            request_id: req_id,
                            resource: res,
                            enter_vertex: None,
                            exit_vertex: None,
                        });
                    iv.enter_vertex = Some(vertex);
                }
            }
            EventKind::ExitCs | EventKind::LeaseExpired => {
                node.state = "RELEASED".into();
                node.active_resource = None;
                node.request_ts = None;
                if let (Some(res), Some(req_id)) = (ev.resource, ev.request_id) {
                    if let Some(ov) = self.overlays.get_mut(&res) {
                        if ov.held_by.as_ref().map(|h| h.request_id) == Some(req_id) {
                            ov.held_by = None;
                        }
                    }
                    let iv = self
                        .cs_intervals
                        .entry((res, req_id))
                        .or_insert_with(|| CsInterval {
                            request_id: req_id,
                            resource: res,
                            enter_vertex: None,
                            exit_vertex: None,
                        });
                    iv.exit_vertex = Some(vertex);
                }
            }
            EventKind::BookingSuccess => self.booking_success += 1,
            EventKind::BookingRejected => self.booking_rejected += 1,
            EventKind::BookingError => self.booking_error += 1,
            _ => {}
        }

        let ingested = IngestedEvent {
            ingest_seq: seq,
            event: ev,
        };
        self.events.push(ingested.clone());
        Some(ingested)
    }

    /// Causal Happens-Before DAG Mutual Exclusion Verifier (Spec 08 Section 5).
    /// NEVER uses cross-node wall-clock timestamps (`local_time`) or ingest order.
    pub fn verify_causal_mutex(&self) -> (String, String) {
        if self.telemetry_dropped_seen {
            return (
                "INCONCLUSIVE".into(),
                "Có sự kiện TELEMETRY_DROPPED — không đủ bằng chứng nối cạnh DAG".into(),
            );
        }

        // 1. Check node_seq continuity (min_s..=max_s) for every node (avoids false gaps on reset boundary)
        for (&nid, seqs) in &self.node_seqs {
            if let (Some(&min_s), Some(&max_s)) = (seqs.iter().min(), seqs.iter().max()) {
                let expected_len = (max_s - min_s + 1) as usize;
                if seqs.len() < expected_len {
                    return (
                        "INCONCLUSIVE".into(),
                        format!(
                            "Thiếu node_seq trên Node {} (nhận {}/{} trong khoảng {}..={}) — không kết luận sai",
                            nid,
                            seqs.len(),
                            expected_len,
                            min_s,
                            max_s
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

        if self
            .cs_intervals
            .values()
            .any(|iv| iv.enter_vertex.is_none() || iv.exit_vertex.is_none())
        {
            return (
                "OBSERVING".into(),
                "Đang có phiên CS hoạt động (chưa đủ cặp ENTER_CS / EXIT_CS)".into(),
            );
        }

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

        // 3. Group completed CS intervals by resource and check pairwise reachability
        let mut by_resource: HashMap<ResourceId, Vec<&CsInterval>> = HashMap::new();
        for iv in self.cs_intervals.values() {
            by_resource.entry(iv.resource).or_default().push(iv);
        }

        let mut pairs_checked = 0usize;
        for (res, list) in by_resource {
            for i in 0..list.len() {
                for j in (i + 1)..list.len() {
                    pairs_checked += 1;
                    let a = list[i];
                    let b = list[j];
                    let a_before_b = match (a.exit_vertex, b.enter_vertex) {
                        (Some(ex), Some(en)) => can_reach(&adj, ex, en),
                        _ => false,
                    };
                    let b_before_a = match (b.exit_vertex, a.enter_vertex) {
                        (Some(ex), Some(en)) => can_reach(&adj, ex, en),
                        _ => false,
                    };
                    if !a_before_b && !b_before_a {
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

fn can_reach(
    adj: &HashMap<(NodeId, u64), Vec<(NodeId, u64)>>,
    start: (NodeId, u64),
    target: (NodeId, u64),
) -> bool {
    if start == target {
        return true;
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
    fn dag_passes_even_when_events_arrive_out_of_order() {
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let rep_msg = Uuid::new_v4();

        // Feed events completely out of arrival order!
        let evs = vec![
            mk_ev(2, 3, EventKind::ExitCs, res, r2, None),
            mk_ev(2, 2, EventKind::EnterCs, res, r2, None),
            mk_ev(2, 1, EventKind::ReplyReceived, res, r2, Some(rep_msg)),
            mk_ev(1, 3, EventKind::ReplySent, res, r2, Some(rep_msg)),
            mk_ev(1, 2, EventKind::ExitCs, res, r1, None),
            mk_ev(1, 1, EventKind::EnterCs, res, r1, None),
        ];
        for e in evs {
            proj.ingest(e);
        }

        let (status, _) = proj.verify_causal_mutex();
        assert_eq!(status, "PASS");
    }

    #[test]
    fn dag_returns_inconclusive_on_node_seq_gap() {
        let mut proj = RunProjection::new("t1".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        proj.ingest(mk_ev(1, 1, EventKind::EnterCs, res, r1, None));
        // Missing seq 2!
        proj.ingest(mk_ev(1, 3, EventKind::ExitCs, res, r1, None));
        let (status, _) = proj.verify_causal_mutex();
        assert_eq!(status, "INCONCLUSIVE");
    }
}

use crate::projection::RunProjection;
use serde::Serialize;
use shared::{EventKind, NodeId};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
pub struct RunMetrics {
    pub run_id: String,
    pub request_count: usize,
    pub success: usize,
    pub seat_taken: usize,
    pub error: usize,
    pub blocked: usize,
    pub request_msgs: usize,
    pub reply_msgs: usize,
    pub retries: usize,
    pub p50_wait_ms: u64,
    pub p95_wait_ms: u64,
    pub p50_cs_ms: u64,
    pub p95_cs_ms: u64,
    pub cs_check: String,
}

/// 2-pass metrics aggregator so out-of-order telemetry arrival never drops latency samples (#40),
/// calculates physical retry counts via `TransportRetry` without inflating logical RA messages (#C5),
/// uses cached causal DAG verification (#C5), and computes nearest-rank percentiles (#52).
pub fn compute_metrics(proj: &mut RunProjection, ingest_enabled: bool) -> RunMetrics {
    let mut req_created: HashMap<(NodeId, Uuid), u64> = HashMap::new();
    let mut cs_entered: HashMap<(NodeId, Uuid), u64> = HashMap::new();
    let mut cs_exited: HashMap<(NodeId, Uuid), u64> = HashMap::new();
    let mut blocked = 0usize;

    // Pass 1: collect timestamps regardless of ingest arrival order (#40)
    for ie in &proj.events {
        let e = &ie.event;
        match e.kind {
            EventKind::RequestCreated => {
                if let Some(rid) = e.request_id {
                    req_created
                        .entry((e.node_id, rid))
                        .and_modify(|cur| *cur = (*cur).min(e.mono_ms))
                        .or_insert(e.mono_ms);
                }
            }
            EventKind::EnterCs => {
                if let Some(rid) = e.request_id {
                    cs_entered
                        .entry((e.node_id, rid))
                        .and_modify(|cur| *cur = (*cur).min(e.mono_ms))
                        .or_insert(e.mono_ms);
                }
            }
            EventKind::ExitCs | EventKind::LeaseExpired => {
                if let Some(rid) = e.request_id {
                    cs_exited
                        .entry((e.node_id, rid))
                        .and_modify(|cur| *cur = (*cur).max(e.mono_ms))
                        .or_insert(e.mono_ms);
                }
            }
            EventKind::WaitTimeout => blocked += 1,
            _ => {}
        }
    }

    // Pass 2: compute wait_ms and cs_ms from matched (node_id, request_id) pairs
    let mut wait_samples: Vec<u64> = Vec::with_capacity(cs_entered.len());
    let mut cs_samples: Vec<u64> = Vec::with_capacity(cs_exited.len());
    for (key, &enter_ms) in &cs_entered {
        if let Some(&start_ms) = req_created.get(key) {
            wait_samples.push(enter_ms.saturating_sub(start_ms));
        }
        if let Some(&exit_ms) = cs_exited.get(key) {
            cs_samples.push(exit_ms.saturating_sub(enter_ms));
        }
    }

    let (cs_check, _) = if !ingest_enabled {
        ("INCONCLUSIVE".into(), String::new())
    } else {
        proj.verify_causal_mutex_cached()
    };

    let req_dup_sends = proj
        .total_req_sends
        .saturating_sub(proj.unique_req_msgs.len());
    let rep_dup_sends = proj
        .total_rep_sends
        .saturating_sub(proj.unique_rep_msgs.len());
    let retries = (proj.transport_retries as usize)
        .saturating_add(req_dup_sends)
        .saturating_add(rep_dup_sends);

    RunMetrics {
        run_id: proj.run_id.clone(),
        request_count: req_created.len(),
        success: proj.booking_success,
        seat_taken: proj.booking_rejected,
        error: proj.booking_error,
        blocked,
        request_msgs: proj.unique_req_msgs.len(),
        reply_msgs: proj.unique_rep_msgs.len(),
        retries,
        p50_wait_ms: percentile(&mut wait_samples, 50),
        p95_wait_ms: percentile(&mut wait_samples, 95),
        p50_cs_ms: percentile(&mut cs_samples, 50),
        p95_cs_ms: percentile(&mut cs_samples, 95),
        cs_check,
    }
}

/// RFC 4180 CSV escaping + Excel formula-injection neutralization (#52).
fn escape_csv_field(raw: &str) -> String {
    let mut safe = raw.to_string();
    if let Some(first) = safe.chars().next() {
        if matches!(first, '=' | '+' | '-' | '@' | '\t' | '\r') {
            safe.insert(0, '\'');
        }
    }
    if safe.contains(',') || safe.contains('"') || safe.contains('\n') || safe.contains('\r') {
        format!("\"{}\"", safe.replace('"', "\"\""))
    } else {
        safe
    }
}

pub fn format_csv(m: &RunMetrics, test_case: &str) -> String {
    format!(
        "run_id,test_case,request_count,success,seat_taken,error,blocked,request_msgs,reply_msgs,retries,p50_wait_ms,p95_wait_ms,p50_cs_ms,p95_cs_ms,cs_check,notes\n{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},\"\"\n",
        escape_csv_field(&m.run_id),
        escape_csv_field(test_case),
        m.request_count,
        m.success,
        m.seat_taken,
        m.error,
        m.blocked,
        m.request_msgs,
        m.reply_msgs,
        m.retries,
        m.p50_wait_ms,
        m.p95_wait_ms,
        m.p50_cs_ms,
        m.p95_cs_ms,
        escape_csv_field(&m.cs_check)
    )
}

/// Nearest-rank percentile (`ceil(n * pct / 100) - 1`) so small sample tail latencies are preserved (#52).
fn percentile(samples: &mut [u64], pct: usize) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let idx = (samples.len() * pct)
        .div_ceil(100)
        .saturating_sub(1)
        .min(samples.len() - 1);
    samples[idx]
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;
    use shared::{ResourceId, TelemetryEvent};

    fn mk_ev(
        node_id: NodeId,
        node_seq: u64,
        mono_ms: u64,
        kind: EventKind,
        res: ResourceId,
        req_id: Uuid,
        msg_id: Option<Uuid>,
    ) -> TelemetryEvent {
        TelemetryEvent {
            event_id: Uuid::new_v4(),
            run_id: "tc23".into(),
            node_id,
            node_seq,
            epoch: 1,
            clock: node_seq,
            mono_ms,
            kind,
            peer_id: Some(2),
            request_id: Some(req_id),
            message_id: msg_id,
            resource: Some(res),
            local_time: Utc::now(),
            data: json!({}),
        }
    }

    #[test]
    fn nearest_rank_percentile_preserves_tail_and_csv_escapes_formulas() {
        let mut s = vec![10, 20, 30, 1000];
        assert_eq!(percentile(&mut s, 95), 1000);
        assert_eq!(percentile(&mut s, 50), 20);
        assert_eq!(escape_csv_field("=SUM(A1)"), "'=SUM(A1)");
        assert_eq!(escape_csv_field("a,b\"c"), "\"a,b\"\"c\"");
    }

    #[test]
    fn metrics_counts_transport_retries_without_inflating_logical_ra_msgs() {
        let mut proj = RunProjection::new("tc23".into());
        let res = ResourceId::new(101, 5);
        let req_id = Uuid::new_v4();
        let req_m1 = Uuid::new_v4();
        let req_m2 = Uuid::new_v4();
        let req_m3 = Uuid::new_v4();
        let rep_m1 = Uuid::new_v4();
        let rep_m2 = Uuid::new_v4();
        let rep_m3 = Uuid::new_v4();

        // 1 logical booking: 3 REQUEST_SENT + 3 REPLY_SENT = 6 logical RA messages
        proj.ingest(mk_ev(
            1,
            1,
            100,
            EventKind::RequestCreated,
            res,
            req_id,
            None,
        ));
        proj.ingest(mk_ev(
            1,
            2,
            101,
            EventKind::RequestSent,
            res,
            req_id,
            Some(req_m1),
        ));
        proj.ingest(mk_ev(
            1,
            3,
            102,
            EventKind::RequestSent,
            res,
            req_id,
            Some(req_m2),
        ));
        proj.ingest(mk_ev(
            1,
            4,
            103,
            EventKind::RequestSent,
            res,
            req_id,
            Some(req_m3),
        ));
        // Simulate 4 packet-loss physical retries (TC23) carrying the same message_ids
        proj.ingest(mk_ev(
            1,
            5,
            250,
            EventKind::TransportRetry,
            res,
            req_id,
            Some(req_m1),
        ));
        proj.ingest(mk_ev(
            1,
            6,
            500,
            EventKind::TransportRetry,
            res,
            req_id,
            Some(req_m1),
        ));
        proj.ingest(mk_ev(
            1,
            7,
            510,
            EventKind::TransportRetry,
            res,
            req_id,
            Some(req_m2),
        ));
        proj.ingest(mk_ev(
            2,
            1,
            120,
            EventKind::ReplySent,
            res,
            req_id,
            Some(rep_m1),
        ));
        proj.ingest(mk_ev(
            2,
            2,
            300,
            EventKind::TransportRetry,
            res,
            req_id,
            Some(rep_m1),
        ));
        proj.ingest(mk_ev(
            3,
            1,
            125,
            EventKind::ReplySent,
            res,
            req_id,
            Some(rep_m2),
        ));
        proj.ingest(mk_ev(
            4,
            1,
            130,
            EventKind::ReplySent,
            res,
            req_id,
            Some(rep_m3),
        ));
        proj.ingest(mk_ev(1, 8, 600, EventKind::EnterCs, res, req_id, None));
        proj.ingest(mk_ev(1, 9, 645, EventKind::ExitCs, res, req_id, None));

        let m = compute_metrics(&mut proj, true);
        assert_eq!(m.request_msgs, 3, "logical REQUEST count must remain 3");
        assert_eq!(m.reply_msgs, 3, "logical REPLY count must remain 3");
        assert_eq!(
            m.retries, 4,
            "TransportRetry must report 4 physical retries"
        );
        assert_eq!(m.p50_wait_ms, 500);
        assert_eq!(m.p50_cs_ms, 45);
        assert_eq!(m.p95_cs_ms, 45);
    }

    #[test]
    fn metrics_csv_includes_p50_and_p95_cs_ms() {
        let mut proj = RunProjection::new("tc-csv".into());
        let res = ResourceId::new(101, 5);
        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();

        // Sample 1: wait=50ms, cs=120ms
        proj.ingest(mk_ev(1, 1, 1000, EventKind::RequestCreated, res, r1, None));
        proj.ingest(mk_ev(1, 2, 1050, EventKind::EnterCs, res, r1, None));
        proj.ingest(mk_ev(1, 3, 1170, EventKind::ExitCs, res, r1, None));
        // Sample 2: wait=80ms, cs=400ms
        proj.ingest(mk_ev(1, 4, 2000, EventKind::RequestCreated, res, r2, None));
        proj.ingest(mk_ev(1, 5, 2080, EventKind::EnterCs, res, r2, None));
        proj.ingest(mk_ev(1, 6, 2480, EventKind::ExitCs, res, r2, None));

        let m = compute_metrics(&mut proj, true);
        assert_eq!(m.p50_cs_ms, 120);
        assert_eq!(m.p95_cs_ms, 400);

        let csv = format_csv(&m, "TC25");
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 2);
        let headers: Vec<&str> = lines[0].split(',').collect();
        let values: Vec<&str> = lines[1].split(',').collect();
        assert_eq!(headers.len(), values.len());

        let idx_p50_cs = headers
            .iter()
            .position(|&h| h == "p50_cs_ms")
            .expect("CSV header must contain p50_cs_ms");
        let idx_p95_cs = headers
            .iter()
            .position(|&h| h == "p95_cs_ms")
            .expect("CSV header must contain p95_cs_ms");
        assert_eq!(values[idx_p50_cs], "120");
        assert_eq!(values[idx_p95_cs], "400");
    }
}

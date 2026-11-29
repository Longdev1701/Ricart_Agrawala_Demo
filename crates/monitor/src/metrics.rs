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

/// 2-pass metrics aggregator so out-of-order telemetry arrival never drops latency samples (#40)
/// and calculates real retry counts (#71) + nearest-rank percentiles (#52).
pub fn compute_metrics(proj: &RunProjection, ingest_enabled: bool) -> RunMetrics {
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
        proj.verify_causal_mutex()
    };

    let req_retries = proj
        .total_req_sends
        .saturating_sub(proj.unique_req_msgs.len());
    let rep_retries = proj
        .total_rep_sends
        .saturating_sub(proj.unique_rep_msgs.len());

    RunMetrics {
        run_id: proj.run_id.clone(),
        request_count: req_created.len(),
        success: proj.booking_success,
        seat_taken: proj.booking_rejected,
        error: proj.booking_error,
        blocked,
        request_msgs: proj.unique_req_msgs.len(),
        reply_msgs: proj.unique_rep_msgs.len(),
        retries: req_retries + rep_retries,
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
        "run_id,test_case,request_count,success,seat_taken,error,blocked,request_msgs,reply_msgs,retries,p50_wait_ms,p95_wait_ms,cs_check,notes\n{},{},{},{},{},{},{},{},{},{},{},{},{},\"\"\n",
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

    #[test]
    fn nearest_rank_percentile_preserves_tail_and_csv_escapes_formulas() {
        let mut s = vec![10, 20, 30, 1000];
        assert_eq!(percentile(&mut s, 95), 1000);
        assert_eq!(percentile(&mut s, 50), 20);
        assert_eq!(escape_csv_field("=SUM(A1)"), "'=SUM(A1)");
        assert_eq!(escape_csv_field("a,b\"c"), "\"a,b\"\"c\"");
    }
}

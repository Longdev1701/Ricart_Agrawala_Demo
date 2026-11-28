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

pub fn compute_metrics(proj: &RunProjection, ingest_enabled: bool) -> RunMetrics {
    let mut req_created: HashMap<(NodeId, Uuid), u64> = HashMap::new();
    let mut cs_entered: HashMap<(NodeId, Uuid), u64> = HashMap::new();
    let mut wait_samples: Vec<u64> = Vec::new();
    let mut cs_samples: Vec<u64> = Vec::new();
    let mut blocked = 0usize;

    for ie in &proj.events {
        let e = &ie.event;
        match e.kind {
            EventKind::RequestCreated => {
                if let Some(rid) = e.request_id {
                    req_created.insert((e.node_id, rid), e.mono_ms);
                }
            }
            EventKind::EnterCs => {
                if let Some(rid) = e.request_id {
                    cs_entered.insert((e.node_id, rid), e.mono_ms);
                    if let Some(&start_ms) = req_created.get(&(e.node_id, rid)) {
                        wait_samples.push(e.mono_ms.saturating_sub(start_ms));
                    }
                }
            }
            EventKind::ExitCs | EventKind::LeaseExpired => {
                if let Some(rid) = e.request_id {
                    if let Some(&enter_ms) = cs_entered.get(&(e.node_id, rid)) {
                        cs_samples.push(e.mono_ms.saturating_sub(enter_ms));
                    }
                }
            }
            EventKind::WaitTimeout => blocked += 1,
            _ => {}
        }
    }

    let (cs_check, _) = if !ingest_enabled {
        ("INCONCLUSIVE".into(), String::new())
    } else {
        proj.verify_causal_mutex()
    };

    RunMetrics {
        run_id: proj.run_id.clone(),
        request_count: req_created.len(),
        success: proj.booking_success,
        seat_taken: proj.booking_rejected,
        error: proj.booking_error,
        blocked,
        request_msgs: proj.unique_req_msgs.len(),
        reply_msgs: proj.unique_rep_msgs.len(),
        retries: 0,
        p50_wait_ms: percentile(&mut wait_samples, 50),
        p95_wait_ms: percentile(&mut wait_samples, 95),
        p50_cs_ms: percentile(&mut cs_samples, 50),
        p95_cs_ms: percentile(&mut cs_samples, 95),
        cs_check,
    }
}

pub fn format_csv(m: &RunMetrics, test_case: &str) -> String {
    format!(
        "run_id,test_case,request_count,success,seat_taken,error,blocked,request_msgs,reply_msgs,retries,p50_wait_ms,p95_wait_ms,cs_check,notes\n{},{},{},{},{},{},{},{},{},{},{},{},{},\"\"\n",
        m.run_id,
        test_case,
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
        m.cs_check
    )
}

fn percentile(samples: &mut [u64], pct: usize) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    samples.sort_unstable();
    let idx = ((samples.len() - 1) * pct) / 100;
    samples[idx]
}

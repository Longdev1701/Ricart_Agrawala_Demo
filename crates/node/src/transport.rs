use crate::app::{emit_sent_event, AppState};
use serde_json::json;
use shared::{EventKind, NodeId, RaReply, RaRequest, RejoinRequired, INTERNAL_TOKEN_HEADER};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::debug;

/// Sends a single RA REQUEST with bounded retry backoff, preserving original `message_id` and `clock`.
/// HTTP 202 ACK is ONLY transport receipt — NEVER counted as an RA REPLY.
pub async fn send_request_with_retry(state: Arc<AppState>, req: RaRequest) {
    // Support controlled TC06 tie-break barrier when TEST_MODE=true
    loop {
        let hold = state.demo_cfg.read().await.barrier_hold_outbound;
        if !hold {
            break;
        }
        state.outbound_barrier.notified().await;
    }

    let Some(peer_url) = state
        .peers
        .read()
        .await
        .get(&req.receiver_id)
        .map(|p| p.url.clone())
    else {
        return;
    };

    let endpoint = format!("{peer_url}/internal/ra/request");
    let mut attempt: u32 = 0;
    let mut emitted_logical_sent = false;

    loop {
        // Stop retrying if run_id changed, request is no longer active, or peer already replied / excluded
        let still_needed = {
            let eng = state.engine.lock().expect("engine lock");
            if eng.run_id != req.run_id {
                false
            } else {
                eng.resources
                    .get(&req.resource)
                    .and_then(|r| r.active.as_ref())
                    .map(|a| a.id == req.request_id && a.pending.contains(&req.receiver_id))
                    .unwrap_or(false)
            }
        };
        if !still_needed {
            return;
        }

        let fault_snap = state.fault.read().await.clone();
        if fault_snap.is_dead() || fault_snap.blocks_peer(req.receiver_id) {
            sleep(Duration::from_millis(500)).await;
            continue;
        }

        let artificial_delay = state.demo_cfg.read().await.artificial_delay_ms;
        let extra_delay = artificial_delay + fault_snap.delay_ms;
        if extra_delay > 0 {
            sleep(Duration::from_millis(extra_delay)).await;
        }

        if !emitted_logical_sent {
            emitted_logical_sent = true;
            emit_sent_event(&state, EventKind::RequestSent, Some(&req), None);
        }

        if fault_snap.should_drop_packet() {
            attempt += 1;
            state.push_local_log(
                req.clock,
                "RETRY_REQ",
                format!(
                    "Drop giả lập tới N{} (msg_id={}) — Outbox retry #{}",
                    req.receiver_id,
                    &req.message_id.to_string()[..8],
                    attempt
                ),
            );
            sleep(backoff_ms(attempt)).await;
            continue;
        }

        let res = state
            .http
            .post(&endpoint)
            .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
            .json(&req)
            .timeout(Duration::from_millis(1800))
            .send()
            .await;

        match res {
            Ok(resp) if resp.status().is_success() => {
                // Transport ACK received. Keep checking periodically in case REPLY was dropped!
                sleep(Duration::from_millis(2200)).await;
                attempt += 1;
                if attempt >= 20 {
                    sleep(Duration::from_secs(2)).await;
                }
            }
            Ok(resp) if resp.status().as_u16() == 409 => {
                // Possibly stale epoch / REJOIN_REQUIRED or run_id mismatch
                debug!(
                    "REQUEST to N{} returned 409 (attempt {})",
                    req.receiver_id, attempt
                );
                sleep(backoff_ms(attempt.saturating_add(1))).await;
                attempt += 1;
            }
            Ok(_) | Err(_) => {
                attempt += 1;
                sleep(backoff_ms(attempt)).await;
            }
        }
    }
}

/// Sends an RA REPLY with bounded retries, preserving exact original `message_id` and `clock`.
pub async fn send_reply_with_retry(state: Arc<AppState>, reply: RaReply) {
    let Some(peer_url) = state
        .peers
        .read()
        .await
        .get(&reply.receiver_id)
        .map(|p| p.url.clone())
    else {
        return;
    };

    let endpoint = format!("{peer_url}/internal/ra/reply");
    let mut emitted_logical_sent = false;

    for attempt in 0u32..12 {
        if state.current_run_id() != reply.run_id {
            return;
        }
        let fault_snap = state.fault.read().await.clone();
        if fault_snap.is_dead() || fault_snap.blocks_peer(reply.receiver_id) {
            sleep(Duration::from_millis(450)).await;
            continue;
        }
        let artificial_delay = state.demo_cfg.read().await.artificial_delay_ms;
        let extra_delay = artificial_delay + fault_snap.delay_ms;
        if extra_delay > 0 {
            sleep(Duration::from_millis(extra_delay)).await;
        }

        if !emitted_logical_sent {
            emitted_logical_sent = true;
            emit_sent_event(&state, EventKind::ReplySent, None, Some(&reply));
        }

        if fault_snap.should_drop_packet() {
            sleep(backoff_ms(attempt + 1)).await;
            continue;
        }

        let res = state
            .http
            .post(&endpoint)
            .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
            .json(&reply)
            .timeout(Duration::from_millis(1800))
            .send()
            .await;

        if matches!(res, Ok(r) if r.status().is_success()) {
            return;
        }
        sleep(backoff_ms(attempt + 1)).await;
    }
}

pub async fn send_rejoin_required(state: Arc<AppState>, to: NodeId, msg: RejoinRequired) {
    let Some(peer_url) = state.peers.read().await.get(&to).map(|p| p.url.clone()) else {
        return;
    };
    let endpoint = format!("{peer_url}/internal/fd/rejoin-required");
    let _ = state
        .http
        .post(&endpoint)
        .header(INTERNAL_TOKEN_HEADER, &state.config.internal_token)
        .json(&msg)
        .timeout(Duration::from_millis(1500))
        .send()
        .await;
    state.push_local_log(
        msg.clock,
        "REJOIN_REQ",
        format!(
            "Chặn gói Epoch cũ từ N{} → gửi REJOIN_REQUIRED (Ep {})",
            to, msg.current_epoch
        ),
    );
    state.telemetry.emit(
        msg.run_id,
        msg.current_epoch,
        msg.clock,
        EventKind::RejoinRequired,
        None,
        None,
        Some(to),
        None,
        json!({ "current_epoch": msg.current_epoch }),
    );
}

fn backoff_ms(attempt: u32) -> Duration {
    let base = 250u64.saturating_mul(1u64 << attempt.min(3));
    Duration::from_millis(base.min(2000))
}

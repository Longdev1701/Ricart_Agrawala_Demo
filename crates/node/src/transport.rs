use crate::app::{emit_sent_event, lock_or_recover, AppState};
use shared::{EventKind, NodeId, RaReply, RaRequest, RejoinRequired, INTERNAL_TOKEN_HEADER};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::debug;

/// Sends a single RA REQUEST with bounded retry backoff, preserving original `message_id` and `clock`.
/// HTTP 202 ACK is ONLY transport receipt — NEVER counted as an RA REPLY.
pub async fn send_request_with_retry(state: Arc<AppState>, req: RaRequest) {
    // Support controlled TC06 tie-break barrier using watch::Receiver (zero lost wakeup #18)
    {
        let mut barrier_rx = state.outbound_barrier.subscribe();
        while *barrier_rx.borrow_and_update() {
            if state.current_run_id() != req.run_id {
                return;
            }
            if barrier_rx.changed().await.is_err() {
                break;
            }
        }
    }

    let mut attempt: u32 = 0;
    let mut emitted_logical_sent = false;

    loop {
        // Stop retrying if run_id changed, request is no longer active, epoch moved ahead
        // (apply_epoch_change spawns a fresh retry task with the new epoch), or peer replied / excluded.
        let still_needed = {
            let eng = lock_or_recover(&state.engine);
            if eng.run_id != req.run_id {
                false
            } else {
                eng.resources
                    .get(&req.resource)
                    .and_then(|r| r.active.as_ref())
                    .map(|a| {
                        a.id == req.request_id
                            && a.epoch == req.epoch
                            && a.pending.contains(&req.receiver_id)
                    })
                    .unwrap_or(false)
            }
        };
        if !still_needed {
            return;
        }

        // Dynamic peer URL lookup inside the retry loop so LAN sync-peers updates take effect (#28)
        let Some(peer_url) = state
            .peers
            .read()
            .await
            .get(&req.receiver_id)
            .map(|p| p.url.clone())
        else {
            sleep(Duration::from_millis(500)).await;
            continue;
        };
        let endpoint = format!("{peer_url}/internal/ra/request");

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
            attempt = attempt.saturating_add(1);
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
                attempt = attempt.saturating_add(1);
                if attempt >= 20 {
                    sleep(Duration::from_secs(2)).await;
                }
            }
            Ok(resp) if resp.status().as_u16() == 503 => {
                // Retryable (e.g., peer is syncing / EpochAhead #06 or peer fault blocked)
                attempt = attempt.saturating_add(1);
                if matches!(attempt, 1 | 4 | 8 | 16) {
                    state.push_local_log(
                        req.clock,
                        "RETRY_REQ",
                        format!(
                            "N{} ──▶ N{} trả 503 (chết/đang đồng bộ) — Outbox retry #{} (#{}:{})",
                            req.sender_id,
                            req.receiver_id,
                            attempt,
                            req.resource.showtime_id,
                            req.resource.seat_id
                        ),
                    );
                }
                sleep(backoff_ms(attempt)).await;
            }
            Ok(resp) if resp.status().as_u16() == 409 => {
                debug!(
                    "REQUEST to N{} returned 409 (attempt {})",
                    req.receiver_id, attempt
                );
                attempt = attempt.saturating_add(1);
                sleep(backoff_ms(attempt)).await;
            }
            Ok(_) | Err(_) => {
                attempt = attempt.saturating_add(1);
                if matches!(attempt, 1 | 4 | 8 | 16) {
                    state.push_local_log(
                        req.clock,
                        "RETRY_REQ",
                        format!(
                            "N{} ──▶ N{} không phản hồi / timeout — Outbox retry #{} (#{}:{})",
                            req.sender_id,
                            req.receiver_id,
                            attempt,
                            req.resource.showtime_id,
                            req.resource.seat_id
                        ),
                    );
                }
                sleep(backoff_ms(attempt)).await;
            }
        }
    }
}

/// Sends an RA REPLY with bounded retries, preserving exact original `message_id` and `clock`.
/// - Suppresses duplicate `EventKind::ReplySent` when `is_replay == true` (#28/#31).
/// - Does NOT burn retry attempts while partitioned/dead (#28).
/// - Reads peer URL dynamically on each retry (#28).
pub async fn send_reply_with_retry(state: Arc<AppState>, reply: RaReply, is_replay: bool) {
    let mut emitted_logical_sent = is_replay;
    let mut attempt: u32 = 0;
    let started = Instant::now();

    while attempt < 16 && started.elapsed() < Duration::from_secs(60) {
        if state.current_run_id() != reply.run_id {
            return;
        }

        let fault_snap = state.fault.read().await.clone();
        if fault_snap.is_dead() || fault_snap.blocks_peer(reply.receiver_id) {
            // Do NOT burn delivery attempts during simulated partition/dead state (#28)
            sleep(Duration::from_millis(450)).await;
            continue;
        }

        let Some(peer_url) = state
            .peers
            .read()
            .await
            .get(&reply.receiver_id)
            .map(|p| p.url.clone())
        else {
            sleep(Duration::from_millis(500)).await;
            continue;
        };
        let endpoint = format!("{peer_url}/internal/ra/reply");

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
            attempt += 1;
            if matches!(attempt, 1 | 4 | 8) {
                state.push_local_log(
                    reply.clock,
                    "RETRY_REP",
                    format!(
                        "Drop giả lập REPLY → N{} — thử lại #{} (giữ nguyên msg_id={})",
                        reply.receiver_id,
                        attempt,
                        &reply.message_id.to_string()[..8]
                    ),
                );
            }
            sleep(backoff_ms(attempt)).await;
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
        attempt += 1;
        sleep(backoff_ms(attempt)).await;
    }
}

/// Sends `REJOIN_REQUIRED` to an excluded peer.
/// Respects local `state.fault` and does NOT double-emit `EventKind::RejoinRequired`
/// (already emitted by `ra-core::RaEngine::on_request`) (#28).
pub async fn send_rejoin_required(state: Arc<AppState>, to: NodeId, msg: RejoinRequired) {
    let fault_snap = state.fault.read().await.clone();
    if fault_snap.is_dead() || fault_snap.blocks_peer(to) {
        return;
    }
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
            "Chặn gói từ peer bị loại N{} → gửi REJOIN_REQUIRED (Ep {})",
            to, msg.current_epoch
        ),
    );
}

fn backoff_ms(attempt: u32) -> Duration {
    let base = 250u64.saturating_mul(1u64 << attempt.min(3));
    Duration::from_millis(base.min(2000))
}

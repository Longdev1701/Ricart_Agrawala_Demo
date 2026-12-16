use crate::app::{emit_sent_event, lock_or_recover, AppState};
use serde_json::json;
use shared::{EventKind, NodeId, RaReply, RaRequest, RejoinRequired, INTERNAL_TOKEN_HEADER};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::debug;

/// Sends a single RA REQUEST with bounded retry backoff, preserving original `message_id` and `clock`.
/// HTTP 202 ACK is ONLY transport receipt — NEVER counted as an RA REPLY.
/// Aborts immediately if `fault_gen` changes (crash/reset), `run_id` changes, or `!is_synced`.
pub async fn send_request_with_retry(state: Arc<AppState>, req: RaRequest, my_fault_gen: u64) {
    // Support controlled TC06 tie-break barrier using watch::Receiver (zero lost wakeup)
    {
        let mut barrier_rx = state.outbound_barrier.subscribe();
        while *barrier_rx.borrow_and_update() {
            if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
                || state.current_run_id() != req.run_id
            {
                return;
            }
            if barrier_rx.changed().await.is_err() {
                break;
            }
        }
    }

    let mut attempt: u32 = 0;
    let mut send_attempt: u32 = 0;
    let mut emitted_logical_sent = false;

    loop {
        if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen {
            return;
        }
        // Stop retrying if run_id changed, node unsynced, epoch moved ahead,
        // message_id rotated, or peer already replied / excluded.
        let still_needed = {
            let eng = lock_or_recover(&state.engine);
            if eng.run_id() != req.run_id
                || !eng.membership().is_synced
                || eng.membership().epoch != req.epoch
            {
                false
            } else {
                eng.resource(&req.resource)
                    .and_then(|r| r.active.as_ref())
                    .map(|a| {
                        a.id == req.request_id
                            && a.message_ids.get(&req.receiver_id) == Some(&req.message_id)
                            && a.pending.contains(&req.receiver_id)
                    })
                    .unwrap_or(false)
            }
        };
        if !still_needed {
            return;
        }

        // Dynamic peer URL lookup inside the retry loop so LAN sync-peers updates take effect.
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
        let extra_delay = artificial_delay.saturating_add(fault_snap.delay_ms);
        if extra_delay > 0 {
            sleep(Duration::from_millis(extra_delay)).await;
            if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
                || state.current_run_id() != req.run_id
                || !lock_or_recover(&state.engine).membership().is_synced
            {
                return;
            }
        }

        send_attempt = send_attempt.saturating_add(1);
        if !emitted_logical_sent {
            emitted_logical_sent = true;
            emit_sent_event(&state, EventKind::RequestSent, Some(&req), None);
        }
        if send_attempt >= 2 {
            state.telemetry.emit(
                req.run_id.clone(),
                req.epoch,
                req.clock,
                EventKind::TransportRetry,
                Some(req.resource),
                Some(req.request_id),
                Some(req.receiver_id),
                Some(req.message_id),
                json!({ "msg_type": "REQUEST", "attempt": send_attempt }),
            );
        }

        if fault_snap.should_drop_packet() {
            attempt = attempt.saturating_add(1);
            state.push_local_log(
                req.clock,
                "RETRY_REQ",
                format!(
                    "Mô phỏng mất gói REQUEST tới N{} (msg_id={}) — Outbox thử lại lần #{}",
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
            .timeout(Duration::from_millis(3000))
            .send()
            .await;

        match res {
            Ok(resp) if resp.status().is_success() => {
                // Transport ACK received. Keep checking periodically in case REPLY was dropped.
                sleep(Duration::from_millis(2200)).await;
                attempt = attempt.saturating_add(1);
                if attempt >= 20 {
                    sleep(Duration::from_secs(2)).await;
                }
            }
            Ok(resp) if matches!(resp.status().as_u16(), 400 | 409) => {
                debug!(
                    "REQUEST to N{} rejected permanently with HTTP {} (stopping retry)",
                    req.receiver_id,
                    resp.status().as_u16()
                );
                return;
            }
            Ok(resp) if resp.status().as_u16() == 503 => {
                // Retryable (e.g., peer is syncing / EpochAhead or peer fault blocked)
                attempt = attempt.saturating_add(1);
                if matches!(attempt, 1 | 4 | 8 | 16) {
                    state.push_local_log(
                        req.clock,
                        "RETRY_REQ",
                        format!(
                            "N{} → N{} phản hồi HTTP 503 (nút ngừng hoạt động hoặc đang đồng bộ) — Outbox thử lại lần #{} (#{}:{})",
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
            Ok(_) | Err(_) => {
                attempt = attempt.saturating_add(1);
                if matches!(attempt, 1 | 4 | 8 | 16) {
                    state.push_local_log(
                        req.clock,
                        "RETRY_REQ",
                        format!(
                            "N{} → N{} không phản hồi / timeout — Outbox retry #{} (#{}:{})",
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
/// - Aborts immediately if `fault_gen` changes (prevents pre-crash zombie REPLY after recovery),
///   `run_id` changes, or `!is_synced`.
/// - Suppresses duplicate `EventKind::ReplySent` when `is_replay == true`.
/// - Emits `EventKind::TransportRetry` whenever `send_attempt >= 2`.
/// - Stops immediately on permanent HTTP 400 / 409 rejections.
pub async fn send_reply_with_retry(
    state: Arc<AppState>,
    reply: RaReply,
    is_replay: bool,
    my_fault_gen: u64,
) {
    let mut emitted_logical_sent = is_replay;
    let mut attempt: u32 = 0;
    let mut send_attempt: u32 = 0;
    let started = Instant::now();

    while attempt < 16 && started.elapsed() < Duration::from_secs(60) {
        if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen {
            return;
        }
        let still_valid = {
            let eng = lock_or_recover(&state.engine);
            eng.run_id() == reply.run_id && eng.membership().is_synced
        };
        if !still_valid {
            return;
        }

        let fault_snap = state.fault.read().await.clone();
        if fault_snap.is_dead() || fault_snap.blocks_peer(reply.receiver_id) {
            // Do NOT burn delivery attempts during simulated partition/dead state.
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
        let extra_delay = artificial_delay.saturating_add(fault_snap.delay_ms);
        if extra_delay > 0 {
            sleep(Duration::from_millis(extra_delay)).await;
            if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
                || state.current_run_id() != reply.run_id
                || !lock_or_recover(&state.engine).membership().is_synced
            {
                return;
            }
        }

        send_attempt = send_attempt.saturating_add(1);
        if !emitted_logical_sent {
            emitted_logical_sent = true;
            emit_sent_event(&state, EventKind::ReplySent, None, Some(&reply));
        }
        if send_attempt >= 2 {
            state.telemetry.emit(
                reply.run_id.clone(),
                reply.epoch,
                reply.clock,
                EventKind::TransportRetry,
                Some(reply.resource),
                Some(reply.request_id),
                Some(reply.receiver_id),
                Some(reply.message_id),
                json!({ "msg_type": "REPLY", "attempt": send_attempt }),
            );
        }

        if fault_snap.should_drop_packet() {
            attempt += 1;
            if matches!(attempt, 1 | 4 | 8) {
                state.push_local_log(
                    reply.clock,
                    "RETRY_REP",
                    format!(
                        "Mô phỏng mất gói REPLY → N{} — Outbox thử lại lần #{} (giữ nguyên msg_id={})",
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
            .timeout(Duration::from_millis(3000))
            .send()
            .await;

        match res {
            Ok(r) if r.status().is_success() => return,
            Ok(r) if matches!(r.status().as_u16(), 400 | 409) => {
                debug!(
                    "REPLY to N{} rejected permanently with HTTP {} (stopping retry)",
                    reply.receiver_id,
                    r.status().as_u16()
                );
                return;
            }
            _ => {}
        }
        attempt += 1;
        sleep(backoff_ms(attempt)).await;
    }
}

/// Sends `REJOIN_REQUIRED` to an excluded peer.
/// Respects local `state.fault` and does NOT double-emit `EventKind::RejoinRequired`
/// (already emitted by `ra-core::RaEngine::on_request`).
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
            "Từ chối gói tin từ nút ngoài Epoch hiện hành N{} → gửi REJOIN_REQUIRED (Ep {})",
            to, msg.current_epoch
        ),
    );
}

fn backoff_ms(attempt: u32) -> Duration {
    let base = 250u64.saturating_mul(1u64 << attempt.min(3));
    Duration::from_millis(base.min(2000))
}

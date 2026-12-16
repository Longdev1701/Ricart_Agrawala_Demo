use crate::app::{lock_or_recover, AppState};
use crate::storage_client::StorageBookError;
use axum::http::StatusCode;
use ra_core::{EnterCsBatchResult, RaError, State};
use serde_json::json;
use shared::{
    derive_seat_request_id, CsMode, EventKind, FaultMode, JobStatus, ResourceId,
    StorageBookRequest, TicketDto,
};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

/// RAII guard that guarantees `manual_cs_releases` and `cs_deadlines` owned by `request_id`
/// are cleaned up on every exit path (normal return, early abort, panic, or task drop).
pub struct CsLifecycleGuard {
    state: Arc<AppState>,
    request_id: Uuid,
    resources: Vec<ResourceId>,
}

impl CsLifecycleGuard {
    pub fn new(state: Arc<AppState>, request_id: Uuid, resources: Vec<ResourceId>) -> Self {
        Self {
            state,
            request_id,
            resources,
        }
    }
}

impl Drop for CsLifecycleGuard {
    fn drop(&mut self) {
        self.state
            .remove_manual_cs_release_batch(self.request_id, &self.resources);
        self.state
            .clear_cs_deadlines_batch(self.request_id, &self.resources);
    }
}

pub enum RaWaitOutcome {
    Entered(EnterCsBatchResult),
    SessionChanged,
    Abort {
        job_status: JobStatus,
        http_status: StatusCode,
        error_code: &'static str,
    },
}

/// Shared RA wait loop used by BOTH `run_booking_job` and `internal_test_sandbox_book` (`RA_ON`).
/// Waits for all active peers' `REPLY`s on every seat in `resources` without lost wakeups,
/// then atomically calls `eng.try_enter_batch` under the short `EngineState` lock.
pub async fn wait_and_enter_cs_batch(
    state: &Arc<AppState>,
    run_id: &str,
    my_fault_gen: u64,
    resources: &[ResourceId],
    request_id: Uuid,
    sync_job_progress: bool,
    max_wait: Option<Duration>,
) -> RaWaitOutcome {
    let notifier_guard = state.acquire_ready_notifier(request_id);
    let wait_started = Instant::now();
    let mut marked_blocked = false;
    let res_label = format_resources_short(resources);
    let primary_resource = resources[0];

    loop {
        // Pin and enable `.notified()` BEFORE acquiring engine lock to prevent lost wakeups.
        let notified = notifier_guard.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let live_quorum = state.has_live_quorum().await;
        let dead_or_gen_changed = state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
            || state.fault.read().await.is_dead();
        let timed_out = max_wait.is_some_and(|lim| wait_started.elapsed() >= lim);

        enum StepOutcome {
            Entered(EnterCsBatchResult),
            StillWaiting,
            SessionChanged,
            Abort(JobStatus, StatusCode, &'static str, Vec<ra_core::Action>),
        }

        let step = {
            let mut eng = lock_or_recover(&state.engine);
            if eng.run_id() != run_id {
                StepOutcome::SessionChanged
            } else if dead_or_gen_changed {
                let acts = eng.cancel_wanted_batch(resources, request_id);
                StepOutcome::Abort(
                    JobStatus::Failed,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "NODE_FAULT_DEAD",
                    acts,
                )
            } else if eng.membership().mode == FaultMode::FdLease
                && (!eng.membership().has_majority(state.node_id()) || !live_quorum)
            {
                let acts = eng.cancel_wanted_batch(resources, request_id);
                StepOutcome::Abort(
                    JobStatus::PartitionBlocked,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "PARTITION_BLOCKED_MINORITY",
                    acts,
                )
            } else if !eng.membership().is_synced {
                let acts = eng.cancel_wanted_batch(resources, request_id);
                StepOutcome::Abort(
                    JobStatus::Syncing,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "NODE_SYNCING_REJOIN",
                    acts,
                )
            } else if timed_out {
                let acts = eng.cancel_wanted_batch(resources, request_id);
                StepOutcome::Abort(
                    JobStatus::Failed,
                    StatusCode::GATEWAY_TIMEOUT,
                    "SANDBOX_RA_WAIT_TIMEOUT",
                    acts,
                )
            } else {
                let all_active_match = resources.iter().all(|res| {
                    eng.resource(res)
                        .and_then(|r| r.active.as_ref())
                        .map(|a| a.id == request_id)
                        .unwrap_or(false)
                });
                if !all_active_match {
                    StepOutcome::Abort(
                        JobStatus::Failed,
                        StatusCode::CONFLICT,
                        "ABORTED_WAIT",
                        Vec::new(),
                    )
                } else {
                    match eng.try_enter_batch(resources, request_id) {
                        Ok(entered) => StepOutcome::Entered(entered),
                        Err(RaError::NotReadyToEnter) => StepOutcome::StillWaiting,
                        Err(_) => {
                            let acts = eng.cancel_wanted_batch(resources, request_id);
                            StepOutcome::Abort(
                                JobStatus::Failed,
                                StatusCode::CONFLICT,
                                "ENTER_CS_ERR",
                                acts,
                            )
                        }
                    }
                }
            }
        };

        match step {
            StepOutcome::Entered(entered) => {
                if sync_job_progress {
                    state.sync_job_from_engine_batch(request_id, resources);
                }
                return RaWaitOutcome::Entered(entered);
            }
            StepOutcome::SessionChanged => return RaWaitOutcome::SessionChanged,
            StepOutcome::Abort(job_status, http_status, error_code, cancel_acts) => {
                if !cancel_acts.is_empty() {
                    state.dispatch_actions(run_id.to_string(), cancel_acts);
                }
                return RaWaitOutcome::Abort {
                    job_status,
                    http_status,
                    error_code,
                };
            }
            StepOutcome::StillWaiting => {
                if sync_job_progress {
                    state.sync_job_from_engine_batch(request_id, resources);
                }
            }
        }

        if sync_job_progress && !marked_blocked && wait_started.elapsed() >= Duration::from_secs(5)
        {
            marked_blocked = true;
            let (clk, ep, mode_now) = {
                let eng = lock_or_recover(&state.engine);
                (eng.clock(), eng.membership().epoch, eng.membership().mode)
            };
            {
                let mut jobs = lock_or_recover(&state.jobs);
                if let Some(j) = jobs.get_mut(&request_id) {
                    j.status = JobStatus::Blocked;
                    j.updated_at = chrono::Utc::now();
                }
            }
            let block_msg = if mode_now == FaultMode::StrictRa {
                format!(
                    "[STRICT_RA] Quá 5s chưa nhận đủ REPLY cho {res_label} — RA nguyên bản (1981) không có Heartbeat FD/Epoch nên duy trì trạng thái WANTED (bế tắc nếu nút giữ CS ngừng hoạt động)."
                )
            } else {
                format!(
                    "[FD_LEASE] Quá 5s chưa nhận đủ REPLY cho {res_label} — duy trì trạng thái WANTED; nếu nút ngang hàng ngừng hoạt động, Heartbeat FD sẽ chờ hết Lease TTL và đồng thuận chuyển Epoch (≥ 3/4) để phục hồi."
                )
            };
            state.push_local_log(clk, "BLOCKED", block_msg);
            state.telemetry.emit(
                run_id.to_string(),
                ep,
                clk,
                EventKind::WaitTimeout,
                Some(primary_resource),
                Some(request_id),
                None,
                None,
                json!({
                    "waited_ms": wait_started.elapsed().as_millis() as u64,
                    "fault_mode": mode_now,
                    "seat_count": resources.len()
                }),
            );
        }

        let _ = tokio::time::timeout(Duration::from_millis(400), notified).await;
    }
}

fn format_resources_short(resources: &[ResourceId]) -> String {
    if resources.is_empty() {
        return "-".into();
    }
    if resources.len() == 1 {
        return format!("{}:{}", resources[0].showtime_id, resources[0].seat_id);
    }
    let showtime_id = resources[0].showtime_id;
    if resources.len() > 6 {
        return format!("{}:[{} ghế]", showtime_id, resources.len());
    }
    let ids: Vec<String> = resources.iter().map(|r| r.seat_id.to_string()).collect();
    format!("{}:[{}]", showtime_id, ids.join(","))
}

/// Executes a single-seat or atomic multi-seat group booking job asynchronously after
/// `POST /api/bookings` returns 202 Accepted.
/// Strictly follows 2-layer concurrency:
///  1. Acquires `local_gate[r]` in strictly ascending `(showtime_id, seat_id)` order ONLY inside this worker.
///  2. Never holds `EngineState` lock across `.await`.
///  3. Uses deadlock-free batch RA (`begin_batch` -> `try_enter_batch` -> atomic PG commit -> `finish_batch`).
pub async fn run_booking_job(
    state: Arc<AppState>,
    request_id: Uuid,
    mut resources: Vec<ResourceId>,
    customer_name: String,
) {
    resources.sort();
    resources.dedup();
    if resources.is_empty() {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("EMPTY_SEAT_GROUP".into()),
        );
        return;
    }

    let primary_resource = resources[0];
    let res_label = format_resources_short(&resources);
    let my_fault_gen = state.fault_gen.load(Ordering::SeqCst);

    // Acquire local_gates in strict ascending order so concurrent local batch jobs never deadlock
    let mut _guards = Vec::with_capacity(resources.len());
    for &res in &resources {
        let gate = state.local_gate(res);
        _guards.push(gate.lock_owned().await);
    }

    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    let (run_id, current_mode, current_epoch, current_clk) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.run_id().to_string(),
            eng.membership().mode,
            eng.membership().epoch,
            eng.clock(),
        )
    };

    // Unified RA_OFF (Sandbox TC17) mode: bypass Ricart-Agrawala completely (0 REQUEST / 0 REPLY)
    // and write directly to Laptop 5 `sandbox_attempts` (keeps real `bookings` UNIQUE untouched).
    if current_mode == FaultMode::RaOff {
        run_ra_off_booking(
            state,
            request_id,
            resources,
            customer_name,
            run_id,
            current_epoch,
            current_clk,
            my_fault_gen,
        )
        .await;
        return;
    }

    // 1. Transition RELEASED -> WANTED across ALL seats in the group atomically with ONE request_ts
    let begin_result = {
        let mut eng = lock_or_recover(&state.engine);
        eng.begin_batch(&resources, request_id)
    };

    let (request_ts, actions) = match begin_result {
        Ok(res) => res,
        Err(err) => {
            let status = match err {
                RaError::MinorityBlocked => JobStatus::PartitionBlocked,
                RaError::NotSynced => JobStatus::Syncing,
                _ => JobStatus::Failed,
            };
            update_job_terminal(
                &state,
                request_id,
                status,
                None,
                Vec::new(),
                Vec::new(),
                Some(format!("{err}")),
            );
            return;
        }
    };

    {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(j) = jobs.get_mut(&request_id) {
            j.status = JobStatus::Waiting;
            j.request_ts = Some(request_ts);
            j.updated_at = chrono::Utc::now();
        }
    }
    state.sync_job_from_engine_batch(request_id, &resources);
    let (target_peers_str, expected_cnt) = {
        let jobs = lock_or_recover(&state.jobs);
        jobs.get(&request_id)
            .map(|j| {
                let peers_s = j
                    .pending_peers
                    .iter()
                    .map(|id| format!("N{id}"))
                    .collect::<Vec<_>>()
                    .join(",");
                (peers_s, j.replies_expected)
            })
            .unwrap_or_else(|| ("...".into(), 0))
    };
    state.push_local_log(
        request_ts,
        "SEND_REQ",
        format!(
            "N{} → [{}] | REQUEST(ts={}) cho #{} ({} ghế, cần {}/{} REPLY)",
            state.node_id(),
            target_peers_str,
            request_ts,
            res_label,
            resources.len(),
            expected_cnt,
            expected_cnt
        ),
    );
    state.dispatch_actions(run_id.clone(), actions);

    // 2. Wait for ALL active peers' REPLYs on EVERY seat in the batch, then enter CS atomically.
    let entered = match wait_and_enter_cs_batch(
        &state,
        &run_id,
        my_fault_gen,
        &resources,
        request_id,
        true,
        None,
    )
    .await
    {
        RaWaitOutcome::Entered(res) => res,
        RaWaitOutcome::SessionChanged => return,
        RaWaitOutcome::Abort {
            job_status,
            error_code,
            ..
        } => {
            update_job_terminal(
                &state,
                request_id,
                job_status,
                None,
                Vec::new(),
                Vec::new(),
                Some(error_code.into()),
            );
            return;
        }
    };

    let entered_epoch = entered.entered_epoch;
    let fencing_token = entered.fencing_token;

    // 3. We are now HELD inside Critical Section for ALL seats in the group!
    let _cs_guard = CsLifecycleGuard::new(Arc::clone(&state), request_id, resources.clone());
    state.dispatch_actions(run_id.clone(), entered.actions);

    // Read engine fields FIRST, drop engine guard, THEN lock jobs (no nested mutexes).
    let (fault_mode, clk_enter, had_contention) = {
        let eng = lock_or_recover(&state.engine);
        let contention = resources.iter().any(|r| {
            eng.resource(r)
                .and_then(|rs| rs.active.as_ref())
                .map(|a| a.contention_detected)
                .unwrap_or(false)
        });
        (eng.membership().mode, eng.clock(), contention)
    };
    let demo_cfg = state.demo_cfg.read().await.clone();
    let lease_deadline = Instant::now() + Duration::from_millis(demo_cfg.lease_ttl_ms);

    if fault_mode == FaultMode::FdLease {
        state.set_cs_deadlines_batch(request_id, &resources, lease_deadline);
    }

    let (expected_now, ok_peers_str) = {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(j) = jobs.get_mut(&request_id) {
            j.status = JobStatus::Processing;
            j.epoch = entered_epoch;
            j.fencing_token = Some(fencing_token);
            j.lease_remaining_ms = if fault_mode == FaultMode::FdLease {
                Some(demo_cfg.lease_ttl_ms)
            } else {
                None
            };
            j.updated_at = chrono::Utc::now();
            let ok_s = j
                .received_peers
                .iter()
                .map(|id| format!("N{id}"))
                .collect::<Vec<_>>()
                .join(",");
            ((j.replies_received, j.replies_expected), ok_s)
        } else {
            ((0, 0), String::new())
        }
    };
    state.push_local_log(
        clk_enter,
        "ENTER_CS",
        format!(
            "Nhận đủ {}/{} REPLY [OK:{}] (ts={}) → Vào CS (HELD) #{} ({} ghế · {} · Fencing #{})",
            expected_now.0,
            expected_now.1,
            ok_peers_str,
            request_ts,
            res_label,
            resources.len(),
            if had_contention {
                "Có tranh chấp (RA Contention)"
            } else {
                "Không tranh chấp (Fast-Path)"
            },
            fencing_token
        ),
    );

    // 4. Optional configurable CS Hold using shared watch::Receiver<bool> (zero lost wakeup)
    let mut manual_rx = state.register_manual_cs_release_batch(request_id, &resources);

    let wait_manual_release = async {
        while !*manual_rx.borrow_and_update() {
            if manual_rx.changed().await.is_err() {
                break;
            }
        }
    };

    let lease_expired_during_hold = match demo_cfg.cs_mode {
        CsMode::Auto => {
            if demo_cfg.cs_hold_ms > 0 {
                let hold_dur = Duration::from_millis(demo_cfg.cs_hold_ms);
                if fault_mode == FaultMode::FdLease {
                    let lease_dur = lease_deadline.saturating_duration_since(Instant::now());
                    tokio::select! {
                        _ = wait_manual_release => false,
                        _ = sleep(hold_dur) => Instant::now() >= lease_deadline,
                        _ = sleep(lease_dur) => true,
                    }
                } else {
                    tokio::select! {
                        _ = wait_manual_release => false,
                        _ = sleep(hold_dur) => false,
                    }
                }
            } else {
                false
            }
        }
        CsMode::ManualHold => {
            state.push_local_log(
                clk_enter,
                "MANUAL_CS",
                format!(
                    "MANUAL_HOLD {res_label} — đang giữ CS ({} ghế), chờ bấm 'Commit & Thoát CS'",
                    resources.len()
                ),
            );
            if fault_mode == FaultMode::FdLease {
                let lease_dur = lease_deadline.saturating_duration_since(Instant::now());
                tokio::select! {
                    _ = wait_manual_release => false,
                    _ = sleep(lease_dur) => true,
                }
            } else {
                wait_manual_release.await;
                false
            }
        }
    };

    state.remove_manual_cs_release_batch(request_id, &resources);

    // Abort if session was reset OR node died / fault_gen bumped while holding CS
    if state.current_run_id() != run_id {
        return;
    }
    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    // Check Lease expiration BEFORE sending storage write (no 500ms floor past lease_deadline)
    let remaining_lease = lease_deadline.saturating_duration_since(Instant::now());
    if fault_mode == FaultMode::FdLease
        && (lease_expired_during_hold || remaining_lease < Duration::from_millis(50))
    {
        let acts = {
            let mut eng = lock_or_recover(&state.engine);
            eng.abort_held_batch_on_lease_expired(&resources, request_id)
        };
        state.dispatch_actions(run_id, acts);
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("CS_LEASE_EXPIRED".into()),
        );
        state.push_local_log(
            clk_enter,
            "LEASE_EXP",
            format!(
                "Hết hạn CS Lease ({}ms) cho {res_label} → hủy ghi DB và giải phóng quyền CS",
                demo_cfg.lease_ttl_ms
            ),
        );
        return;
    }

    // Re-verify `is_holding_all && is_synced` immediately BEFORE calling Storage Gateway
    // (prevents zombie writes if this node was evicted mid-hold).
    let still_holding = {
        let eng = lock_or_recover(&state.engine);
        eng.run_id() == run_id
            && eng.is_holding_all(&resources, request_id)
            && eng.membership().is_synced
    };
    if !still_holding {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("NODE_EVICTED_BEFORE_COMMIT".into()),
        );
        state.push_local_log(
            clk_enter,
            "LEASE_EXP",
            format!(
                "Mất quyền HELD hoặc bị loại khỏi Epoch trước khi ghi DB cho {res_label} → hủy giao dịch"
            ),
        );
        return;
    }

    // 5. Perform ONE atomic all-or-nothing booking transaction through Laptop 5 Storage Gateway
    let storage_timeout = if fault_mode == FaultMode::FdLease {
        remaining_lease
    } else {
        Duration::from_secs(8)
    };

    let seat_ids: Vec<i64> = resources.iter().map(|r| r.seat_id).collect();
    let book_req = StorageBookRequest {
        run_id: run_id.clone(),
        node_id: state.node_id(),
        request_id,
        showtime_id: primary_resource.showtime_id,
        seat_id: primary_resource.seat_id,
        seat_ids,
        customer_name,
        fault_mode,
        epoch: entered_epoch,
        request_ts,
        fencing_token,
    };

    let storage_res = state.storage.book_in_cs(&book_req, storage_timeout).await;
    state.clear_cs_deadlines_batch(request_id, &resources);

    if state.current_run_id() != run_id {
        return;
    }
    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            Vec::new(),
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    let (clk_after, ep_after) = {
        let eng = lock_or_recover(&state.engine);
        (eng.clock(), eng.membership().epoch)
    };

    match storage_res {
        Ok(resp) => {
            match resp.outcome.as_str() {
                "SUCCESS" => {
                    let tickets = if !resp.tickets.is_empty() {
                        resp.tickets
                    } else {
                        resp.ticket.clone().into_iter().collect()
                    };
                    let primary_ticket = resp.ticket.or_else(|| tickets.first().cloned());
                    let seat_names: Vec<String> =
                        tickets.iter().map(|t| t.seat_label.clone()).collect();
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingSuccess,
                        Some(primary_resource),
                        Some(request_id),
                        None,
                        None,
                        json!({
                            "ticket_id": primary_ticket.as_ref().map(|t| t.ticket_id),
                            "seats": seat_names,
                            "seat_count": tickets.len(),
                            "fencing_token": fencing_token
                        }),
                    );
                    state.push_local_log(
                        clk_after,
                        "SUCCESS",
                        format!(
                            "Storage :8090 COMMIT thành công {} ghế [{}] (Fence #{})",
                            tickets.len(),
                            seat_names.join(", "),
                            fencing_token
                        ),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Success,
                        primary_ticket,
                        tickets,
                        Vec::new(),
                        None,
                    );
                }
                "SEAT_TAKEN" => {
                    let taken_display = if resp.taken_seats.is_empty() {
                        res_label.clone()
                    } else {
                        resp.taken_seats.join(", ")
                    };
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingRejected,
                        Some(primary_resource),
                        Some(request_id),
                        None,
                        None,
                        json!({
                            "reason": "SEAT_TAKEN",
                            "taken_seats": resp.taken_seats,
                            "group_size": resources.len()
                        }),
                    );
                    state.push_local_log(
                        clk_after,
                        "SEAT_TAKEN",
                        if resources.len() > 1 {
                            format!(
                                "Hủy toàn bộ cụm {} ghế (All-or-Nothing Rollback · 0 ghế) — ghế đã được đặt trước: {}",
                                resources.len(),
                                taken_display
                            )
                        } else {
                            format!("Ghế {taken_display} đã được xác nhận đặt trước trong PostgreSQL")
                        },
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::SeatTaken,
                        None,
                        Vec::new(),
                        resp.taken_seats,
                        Some("SEAT_TAKEN".into()),
                    );
                }
                "FENCING_REJECTED" => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::FencingRejected,
                        Some(primary_resource),
                        Some(request_id),
                        None,
                        None,
                        json!({ "fencing_token": fencing_token }),
                    );
                    state.push_local_log(
                        clk_after,
                        "FENCING_REJ",
                        format!(
                            "PostgreSQL từ chối ghi trễ (Zombie Write) qua Fencing Token #{}",
                            fencing_token
                        ),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Failed,
                        None,
                        Vec::new(),
                        Vec::new(),
                        Some("FENCING_REJECTED".into()),
                    );
                }
                _ => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingError,
                        Some(primary_resource),
                        Some(request_id),
                        None,
                        None,
                        json!({
                            "error_code": resp.error_code,
                            "resources": resources,
                        }),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Failed,
                        None,
                        Vec::new(),
                        Vec::new(),
                        resp.error_code.or(Some("STORAGE_ERROR".into())),
                    );
                }
            }

            // 6. Outcome is determined -> EXIT CS across ALL seats in the group & flush deferred REPLYs!
            let finish_actions = {
                let mut eng = lock_or_recover(&state.engine);
                if resources
                    .iter()
                    .any(|r| eng.resource(r).map(|rs| rs.current_state()) == Some(State::Held))
                {
                    eng.finish_batch(&resources, request_id)
                } else {
                    Vec::new()
                }
            };
            let mut flushed_peers: Vec<shared::NodeId> = finish_actions
                .iter()
                .filter_map(|a| match a {
                    ra_core::Action::SendReply { reply, .. } => Some(reply.receiver_id),
                    _ => None,
                })
                .collect();
            flushed_peers.sort();
            flushed_peers.dedup();
            let exit_msg = if flushed_peers.is_empty() {
                format!("Giải phóng CS #{res_label} (không có nút nào trong hàng đợi hoãn REPLY)")
            } else {
                let peer_list = flushed_peers
                    .iter()
                    .map(|id| format!("N{id}"))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("Giải phóng CS #{res_label} → Gửi REPLY bị trì hoãn tới: [{peer_list}]")
            };
            state.push_local_log(clk_after, "EXIT_CS", exit_msg);
            state.dispatch_actions(run_id, finish_actions);
        }
        Err(StorageBookError::PreBeginUnavailable(err_code)) => {
            // Definite pre-BEGIN or deterministic rollback failure: transaction was NEVER committed in PG,
            // so it is completely safe to release CS in BOTH STRICT_RA and FD_LEASE (TC15).
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(primary_resource),
                Some(request_id),
                None,
                None,
                json!({
                    "error_code": err_code,
                    "pre_begin": true,
                    "resources": resources,
                }),
            );
            update_job_terminal(
                &state,
                request_id,
                JobStatus::Failed,
                None,
                Vec::new(),
                Vec::new(),
                Some(err_code),
            );
            let finish_actions = {
                let mut eng = lock_or_recover(&state.engine);
                eng.finish_batch(&resources, request_id)
            };
            state.dispatch_actions(run_id, finish_actions);
        }
        Err(StorageBookError::UncertainOutcome(err_code)) => {
            // Indeterminate DB/network error after request sent:
            // - STRICT_RA: do NOT blindly release CS!
            // - FD_LEASE: WAIT until lease_deadline has fully elapsed before releasing CS!
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(primary_resource),
                Some(request_id),
                None,
                None,
                json!({
                    "error_code": err_code,
                    "uncertain_outcome": true,
                    "resources": resources,
                }),
            );
            update_job_terminal(
                &state,
                request_id,
                JobStatus::Failed,
                None,
                Vec::new(),
                Vec::new(),
                Some(err_code),
            );
            if fault_mode == FaultMode::FdLease {
                let wait_rem = lease_deadline.saturating_duration_since(Instant::now());
                if !wait_rem.is_zero() {
                    sleep(wait_rem).await;
                }
                if state.current_run_id() == run_id {
                    let finish_actions = {
                        let mut eng = lock_or_recover(&state.engine);
                        eng.abort_held_batch_on_lease_expired(&resources, request_id)
                    };
                    state.dispatch_actions(run_id, finish_actions);
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ra_off_booking(
    state: Arc<AppState>,
    request_id: Uuid,
    resources: Vec<ResourceId>,
    customer_name: String,
    run_id: String,
    current_epoch: u64,
    current_clk: u64,
    my_fault_gen: u64,
) {
    let primary_resource = resources[0];
    let res_label = format_resources_short(&resources);
    let configured_hold = state.demo_cfg.read().await.cs_hold_ms;
    // Default 3.0s simulated payment/read-check-write window in RA_OFF so concurrent clicks
    // reproduce Double Booking cleanly (while later clicks get SEAT_TAKEN).
    let hold_ms = if configured_hold > 0 {
        configured_hold
    } else {
        3000
    };
    let ra_off_deadline = Instant::now() + Duration::from_millis(hold_ms);
    let _cs_guard = CsLifecycleGuard::new(Arc::clone(&state), request_id, resources.clone());
    state.set_cs_deadlines_batch(request_id, &resources, ra_off_deadline);

    {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(j) = jobs.get_mut(&request_id) {
            j.status = JobStatus::Processing;
            j.replies_received = 0;
            j.replies_expected = 0;
            j.lease_remaining_ms = Some(hold_ms);
            j.updated_at = chrono::Utc::now();
        }
    }
    state.push_local_log(
        current_clk,
        "RA_OFF",
        format!(
            "[RA_OFF] Vô hiệu hóa RA (0 REQ / 0 REP) → đọc trạng thái trống và ghi trực tiếp không có loại trừ tương hỗ ({:.1}s) cho ({res_label})",
            hold_ms as f64 / 1000.0
        ),
    );

    let seat_labels: HashMap<i64, String> = state
        .storage
        .list_seats(primary_resource.showtime_id)
        .await
        .ok()
        .map(|seats| seats.into_iter().map(|s| (s.seat_id, s.label)).collect())
        .unwrap_or_default();

    // Always read ticket price from Storage Gateway showtime (never trust hardcoded fallback).
    let price_vnd = match state.storage.list_showtimes(None).await {
        Ok(sts) => match sts
            .into_iter()
            .find(|st| st.id == primary_resource.showtime_id)
        {
            Some(st) => st.price_vnd,
            None => {
                if state.current_run_id() == run_id
                    && state.fault_gen.load(Ordering::SeqCst) == my_fault_gen
                    && !state.fault.read().await.is_dead()
                {
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Failed,
                        None,
                        Vec::new(),
                        Vec::new(),
                        Some("SHOWTIME_NOT_FOUND".into()),
                    );
                }
                return;
            }
        },
        Err(e) => {
            if state.current_run_id() == run_id
                && state.fault_gen.load(Ordering::SeqCst) == my_fault_gen
                && !state.fault.read().await.is_dead()
            {
                update_job_terminal(
                    &state,
                    request_id,
                    JobStatus::Failed,
                    None,
                    Vec::new(),
                    Vec::new(),
                    Some(e),
                );
            }
            return;
        }
    };

    let mut handles = Vec::with_capacity(resources.len());
    for (idx, &res) in resources.iter().enumerate() {
        let attempt_id = derive_seat_request_id(request_id, idx, res.seat_id);
        let sreq = shared::StorageSandboxRequest {
            attempt_id,
            run_id: run_id.clone(),
            mode: "RA_OFF".into(),
            showtime_id: res.showtime_id,
            seat_id: res.seat_id,
            node_id: state.node_id(),
            read_delay_ms: hold_ms,
            use_read_barrier: false,
            expected_participants: None,
        };
        let label = seat_labels
            .get(&res.seat_id)
            .cloned()
            .unwrap_or_else(|| format!("Ghế #{}", res.seat_id));
        let st_clone = Arc::clone(&state);
        let cust_clone = customer_name.clone();
        handles.push(tokio::spawn(async move {
            let r = st_clone.storage.sandbox_book(&sreq).await;
            (res, attempt_id, label, cust_clone, r)
        }));
    }

    let mut tickets = Vec::new();
    let mut taken_seats = Vec::new();
    let mut double_booked_seats = Vec::new();
    let mut first_err = None;

    for h in handles {
        match h.await {
            Ok((res, attempt_id, label, cust_clone, Ok(resp))) if resp.outcome == "SUCCESS" => {
                if resp.double_booked {
                    double_booked_seats.push(label.clone());
                }
                tickets.push(TicketDto {
                    ticket_id: resp.attempt_id,
                    request_id: attempt_id,
                    showtime_id: res.showtime_id,
                    seat_id: res.seat_id,
                    seat_label: label,
                    booked_by_node: state.node_id(),
                    customer_name: if resp.double_booked {
                        format!("{cust_clone} (TRÙNG x{})", resp.success_count.max(2))
                    } else {
                        format!("{cust_clone} (RA_OFF)")
                    },
                    price_vnd,
                    created_at: chrono::Utc::now(),
                });
            }
            Ok((_, _, label, _, Ok(_))) => {
                taken_seats.push(label);
            }
            Ok((_, _, _, _, Err(e))) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(format!("SANDBOX_TASK_ERR: {e}"));
                }
            }
        }
    }

    // Abort immediately if session reset, fault_gen changed, or node died during sandbox_book!
    if state.current_run_id() != run_id
        || state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
        || state.fault.read().await.is_dead()
    {
        return;
    }

    tickets.sort_by(|a, b| a.seat_label.cmp(&b.seat_label));
    taken_seats.sort();
    double_booked_seats.sort();
    state.clear_cs_deadlines_batch(request_id, &resources);

    if let Some(e) = first_err {
        state.telemetry.emit(
            run_id,
            current_epoch,
            current_clk,
            EventKind::BookingError,
            Some(primary_resource),
            Some(request_id),
            None,
            None,
            json!({
                "mode": "RA_OFF",
                "error_code": e,
                "resources": resources,
            }),
        );
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Vec::new(),
            taken_seats,
            Some(e),
        );
    } else if !tickets.is_empty() {
        state.telemetry.emit(
            run_id,
            current_epoch,
            current_clk,
            EventKind::BookingSuccess,
            Some(primary_resource),
            Some(request_id),
            None,
            None,
            json!({
                "mode": "RA_OFF",
                "sandbox": true,
                "seat_count": tickets.len(),
                "taken_seats": taken_seats,
                "double_booked_seats": double_booked_seats,
            }),
        );
        if !double_booked_seats.is_empty() {
            state.push_local_log(
                current_clk,
                "DOUBLE_BOOKED",
                format!(
                    "[RA_OFF] Vi phạm loại trừ tương hỗ (Double Booking) trên ghế [{}] — nhiều nút ghi đồng thời do không có điều phối RA.{}",
                    double_booked_seats.join(", "),
                    if !taken_seats.is_empty() {
                        format!(" (Các ghế đã được xác nhận trước: {})", taken_seats.join(", "))
                    } else {
                        String::new()
                    }
                ),
            );
        } else if !taken_seats.is_empty() {
            state.push_local_log(
                current_clk,
                "SUCCESS",
                format!(
                    "[RA_OFF] Vi phạm tính nguyên tử (Partial Commit): chỉ xác nhận {} ghế; các ghế [{}] đã được nút khác ghi nhận trước",
                    tickets.len(),
                    taken_seats.join(", ")
                ),
            );
        } else {
            state.push_local_log(
                current_clk,
                "SUCCESS",
                format!(
                    "[RA_OFF] Ghi trực tiếp thành công {} vé ({res_label}) — không phát sinh xung đột ghi trùng",
                    tickets.len()
                ),
            );
        }
        let first = tickets.first().cloned();
        let err_tag = if !double_booked_seats.is_empty() {
            Some("DOUBLE_BOOKED".into())
        } else {
            None
        };
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Success,
            first,
            tickets,
            taken_seats,
            err_tag,
        );
        if !double_booked_seats.is_empty() {
            if let Some(j) = lock_or_recover(&state.jobs).get_mut(&request_id) {
                j.double_booked_seats = double_booked_seats;
            }
        }
    } else {
        state.telemetry.emit(
            run_id,
            current_epoch,
            current_clk,
            EventKind::BookingRejected,
            Some(primary_resource),
            Some(request_id),
            None,
            None,
            json!({ "mode": "RA_OFF", "reason": "SEAT_TAKEN", "taken_seats": taken_seats }),
        );
        state.push_local_log(
            current_clk,
            "SEAT_TAKEN",
            format!(
                "[RA_OFF] Từ chối giao dịch — các ghế [{}] đã được nút khác xác nhận trước",
                taken_seats.join(", ")
            ),
        );
        update_job_terminal(
            &state,
            request_id,
            JobStatus::SeatTaken,
            None,
            Vec::new(),
            taken_seats,
            Some("SEAT_TAKEN".into()),
        );
    }
}

fn update_job_terminal(
    state: &AppState,
    request_id: Uuid,
    status: JobStatus,
    ticket: Option<TicketDto>,
    tickets: Vec<TicketDto>,
    taken_seats: Vec<String>,
    error_code: Option<String>,
) {
    let mut jobs = lock_or_recover(&state.jobs);
    if let Some(j) = jobs.get_mut(&request_id) {
        j.status = status;
        j.ticket = ticket;
        j.tickets = tickets;
        j.taken_seats = taken_seats;
        j.error_code = error_code;
        j.lease_remaining_ms = None;
        j.updated_at = chrono::Utc::now();
    }
}

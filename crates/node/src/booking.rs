use crate::app::{lock_or_recover, AppState};
use crate::storage_client::StorageBookError;
use ra_core::State;
use serde_json::json;
use shared::{CsMode, EventKind, FaultMode, JobStatus, ResourceId, StorageBookRequest};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use uuid::Uuid;

/// Executes a single booking job asynchronously after `POST /api/bookings` returns 202 Accepted.
/// Strictly follows 2-layer concurrency: acquires `local_gate[resource]` ONLY inside this worker,
/// never holds `EngineState` lock across `.await`.
pub async fn run_booking_job(
    state: Arc<AppState>,
    request_id: Uuid,
    resource: ResourceId,
    customer_name: String,
) {
    let my_fault_gen = state.fault_gen.load(Ordering::SeqCst);
    let gate = state.local_gate(resource);
    let _guard = gate.lock().await;

    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    let (run_id, current_mode, current_epoch, current_clk) = {
        let eng = lock_or_recover(&state.engine);
        (
            eng.run_id.clone(),
            eng.membership.mode,
            eng.membership.epoch,
            eng.clock.value(),
        )
    };

    // Unified RA_OFF (Sandbox TC17) mode: bypass Ricart–Agrawala completely (0 REQUEST / 0 REPLY)
    // and write directly to Laptop 5 `sandbox_attempts` (keeps real `bookings` UNIQUE untouched!).
    if current_mode == FaultMode::RaOff {
        {
            let mut jobs = lock_or_recover(&state.jobs);
            if let Some(j) = jobs.get_mut(&request_id) {
                j.status = JobStatus::Processing;
                j.replies_received = 0;
                j.replies_expected = 0;
                j.updated_at = chrono::Utc::now();
            }
        }
        state.push_local_log(
            current_clk,
            "RA_OFF",
            format!(
                "⚡ Tắt RA (0 REQ / 0 REP) → gọi thẳng Storage /internal/storage/sandbox-book ({}:{})",
                resource.showtime_id, resource.seat_id
            ),
        );
        let hold_ms = state.demo_cfg.read().await.cs_hold_ms.max(250);
        let sreq = shared::StorageSandboxRequest {
            attempt_id: request_id,
            run_id: run_id.clone(),
            mode: "RA_OFF".into(),
            showtime_id: resource.showtime_id,
            seat_id: resource.seat_id,
            node_id: state.node_id(),
            read_delay_ms: hold_ms,
            use_read_barrier: false,
            expected_participants: None,
        };
        // Fetch real seat label & showtime price from Laptop 5 so RA_OFF tickets aren't hardcoded (#69)
        let seat_label = state
            .storage
            .list_seats(resource.showtime_id)
            .await
            .ok()
            .and_then(|seats| {
                seats
                    .into_iter()
                    .find(|s| s.seat_id == resource.seat_id)
                    .map(|s| s.label)
            })
            .unwrap_or_else(|| format!("Ghế #{}", resource.seat_id));
        let price_vnd = state
            .storage
            .list_showtimes(None)
            .await
            .ok()
            .and_then(|sts| {
                sts.into_iter()
                    .find(|st| st.id == resource.showtime_id)
                    .map(|st| st.price_vnd)
            })
            .unwrap_or(85000);

        match state.storage.sandbox_book(&sreq).await {
            Ok(resp) if resp.outcome == "SUCCESS" => {
                let ticket = shared::TicketDto {
                    ticket_id: resp.attempt_id,
                    request_id,
                    showtime_id: resource.showtime_id,
                    seat_id: resource.seat_id,
                    seat_label,
                    booked_by_node: state.node_id(),
                    customer_name: format!("{customer_name} (RA_OFF)"),
                    price_vnd,
                    created_at: chrono::Utc::now(),
                };
                state.telemetry.emit(
                    run_id,
                    current_epoch,
                    current_clk,
                    EventKind::BookingSuccess,
                    Some(resource),
                    Some(request_id),
                    None,
                    None,
                    json!({ "mode": "RA_OFF", "sandbox": true }),
                );
                state.push_local_log(
                    current_clk,
                    "SUCCESS",
                    format!(
                        "⚡ RA_OFF ghi trực tiếp vào sandbox_attempts ({}:{}) — KHÔNG khóa CS!",
                        resource.showtime_id, resource.seat_id
                    ),
                );
                update_job_terminal(&state, request_id, JobStatus::Success, Some(ticket), None);
            }
            Ok(_) => {
                state.telemetry.emit(
                    run_id,
                    current_epoch,
                    current_clk,
                    EventKind::BookingRejected,
                    Some(resource),
                    Some(request_id),
                    None,
                    None,
                    json!({ "mode": "RA_OFF", "reason": "SEAT_TAKEN" }),
                );
                update_job_terminal(
                    &state,
                    request_id,
                    JobStatus::SeatTaken,
                    None,
                    Some("SEAT_TAKEN".into()),
                );
            }
            Err(e) => {
                update_job_terminal(&state, request_id, JobStatus::Failed, None, Some(e));
            }
        }
        return;
    }

    // 1. Transition RELEASED -> WANTED atomically under short EngineState lock
    let begin_result = {
        let mut eng = lock_or_recover(&state.engine);
        eng.begin(resource, request_id)
    };

    let (request_ts, actions) = match begin_result {
        Ok(res) => res,
        Err(err) => {
            let status = match err {
                ra_core::RaError::MinorityBlocked => JobStatus::PartitionBlocked,
                ra_core::RaError::NotSynced => JobStatus::Syncing,
                _ => JobStatus::Failed,
            };
            update_job_terminal(&state, request_id, status, None, Some(format!("{err}")));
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
    state.sync_job_from_engine(request_id, resource);
    state.push_local_log(
        request_ts,
        "SEND_REQ",
        format!(
            "Phát REQUEST(ts={}, N{}) cho {}:{}",
            request_ts,
            state.node_id(),
            resource.showtime_id,
            resource.seat_id
        ),
    );
    state.dispatch_actions(run_id.clone(), actions);

    // 2. Wait for all active peers' REPLYs AND atomically enter CS under the SAME engine lock (#17, #28)
    let notifier_guard = state.acquire_ready_notifier(request_id);
    let wait_started = Instant::now();
    let mut marked_blocked = false;

    let (fencing_token, enter_actions) = loop {
        // Pin and enable `.notified()` BEFORE acquiring engine lock to prevent lost wakeup (#28)
        let notified = notifier_guard.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let live_quorum = state.has_live_quorum().await;
        let dead_or_gen_changed = state.fault_gen.load(Ordering::SeqCst) != my_fault_gen
            || state.fault.read().await.is_dead();

        enum WaitOutcome {
            Entered(i64, Vec<ra_core::Action>),
            StillWaiting,
            SessionChanged,
            Abort(JobStatus, &'static str, Vec<ra_core::Action>),
        }

        let outcome = {
            let mut eng = lock_or_recover(&state.engine);
            if eng.run_id != run_id {
                WaitOutcome::SessionChanged
            } else if dead_or_gen_changed {
                let acts = eng.cancel_wanted(resource, request_id).unwrap_or_default();
                WaitOutcome::Abort(JobStatus::Failed, "NODE_FAULT_DEAD", acts)
            } else if eng.membership.mode == FaultMode::FdLease
                && (!eng.membership.has_majority(state.node_id()) || !live_quorum)
            {
                let acts = eng.cancel_wanted(resource, request_id).unwrap_or_default();
                WaitOutcome::Abort(
                    JobStatus::PartitionBlocked,
                    "PARTITION_BLOCKED_MINORITY",
                    acts,
                )
            } else if !eng.membership.is_synced {
                let acts = eng.cancel_wanted(resource, request_id).unwrap_or_default();
                WaitOutcome::Abort(JobStatus::Syncing, "NODE_SYNCING_REJOIN", acts)
            } else {
                let active_matches = eng
                    .resources
                    .get(&resource)
                    .and_then(|r| r.active.as_ref())
                    .map(|a| a.id == request_id)
                    .unwrap_or(false);
                if !active_matches {
                    WaitOutcome::Abort(JobStatus::Failed, "ABORTED_WAIT", Vec::new())
                } else {
                    // Atomic check + try_enter inside the SAME EngineState lock (#17)!
                    match eng.try_enter(resource, request_id) {
                        Ok((token, acts)) => WaitOutcome::Entered(token, acts),
                        Err(ra_core::RaError::NotReadyToEnter) => WaitOutcome::StillWaiting,
                        Err(_) => {
                            let acts = eng.cancel_wanted(resource, request_id).unwrap_or_default();
                            WaitOutcome::Abort(JobStatus::Failed, "ENTER_CS_ERR", acts)
                        }
                    }
                }
            }
        };

        match outcome {
            WaitOutcome::Entered(token, acts) => {
                state.sync_job_from_engine(request_id, resource);
                break (token, acts);
            }
            WaitOutcome::SessionChanged => return,
            WaitOutcome::Abort(term, code, cancel_acts) => {
                if !cancel_acts.is_empty() {
                    state.dispatch_actions(run_id.clone(), cancel_acts);
                }
                update_job_terminal(&state, request_id, term, None, Some(code.into()));
                return;
            }
            WaitOutcome::StillWaiting => {}
        }

        if !marked_blocked && wait_started.elapsed() >= Duration::from_secs(5) {
            marked_blocked = true;
            let (clk, ep) = {
                let eng = lock_or_recover(&state.engine);
                (eng.clock.value(), eng.membership.epoch)
            };
            {
                let mut jobs = lock_or_recover(&state.jobs);
                if let Some(j) = jobs.get_mut(&request_id) {
                    j.status = JobStatus::Blocked;
                    j.updated_at = chrono::Utc::now();
                }
            }
            state.push_local_log(
                clk,
                "BLOCKED",
                format!(
                    "Quá 5s chưa đủ REPLY cho {}:{} — vẫn giữ WANTED an toàn",
                    resource.showtime_id, resource.seat_id
                ),
            );
            state.telemetry.emit(
                run_id.clone(),
                ep,
                clk,
                EventKind::WaitTimeout,
                Some(resource),
                Some(request_id),
                None,
                None,
                json!({ "waited_ms": wait_started.elapsed().as_millis() as u64 }),
            );
        }

        let _ = tokio::time::timeout(Duration::from_millis(500), notified).await;
    };

    // 3. We are now HELD inside Critical Section!
    drop(notifier_guard);
    state.dispatch_actions(run_id.clone(), enter_actions);

    let (fault_mode, epoch, clk_enter) = {
        let eng = lock_or_recover(&state.engine);
        (eng.membership.mode, eng.membership.epoch, eng.clock.value())
    };
    let demo_cfg = state.demo_cfg.read().await.clone();
    let lease_deadline = Instant::now() + Duration::from_millis(demo_cfg.lease_ttl_ms);

    if fault_mode == FaultMode::FdLease {
        lock_or_recover(&state.cs_deadlines).insert(resource, lease_deadline);
    }

    {
        let mut jobs = lock_or_recover(&state.jobs);
        if let Some(j) = jobs.get_mut(&request_id) {
            j.status = JobStatus::Processing;
            j.fencing_token = Some(fencing_token);
            j.lease_remaining_ms = if fault_mode == FaultMode::FdLease {
                Some(demo_cfg.lease_ttl_ms)
            } else {
                None
            };
            j.updated_at = chrono::Utc::now();
        }
    }
    state.push_local_log(
        clk_enter,
        "ENTER_CS",
        format!(
            "HELD {}:{} (Fence #{}, mode={:?})",
            resource.showtime_id, resource.seat_id, fencing_token, demo_cfg.cs_mode
        ),
    );

    // 4. Optional configurable CS Hold using watch::Receiver<bool> (zero lost wakeup #18)
    let mut manual_rx = state.register_manual_cs_release(resource);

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
                    "MANUAL_HOLD {}:{} — đang giữ CS, chờ bấm 'Commit & Thoát CS'",
                    resource.showtime_id, resource.seat_id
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

    state.remove_manual_cs_release(resource);

    // Abort if session was reset OR node died / fault_gen bumped while holding CS (#11, #21)
    if state.current_run_id() != run_id {
        lock_or_recover(&state.cs_deadlines).remove(&resource);
        return;
    }
    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        lock_or_recover(&state.cs_deadlines).remove(&resource);
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    // Check Lease expiration BEFORE sending storage write — NO 500ms floor past lease_deadline (#24)!
    let remaining_lease = lease_deadline.saturating_duration_since(Instant::now());
    if fault_mode == FaultMode::FdLease
        && (lease_expired_during_hold || remaining_lease < Duration::from_millis(50))
    {
        lock_or_recover(&state.cs_deadlines).remove(&resource);
        let acts = {
            let mut eng = lock_or_recover(&state.engine);
            eng.abort_held_on_lease_expired(resource, request_id)
                .unwrap_or_default()
        };
        state.dispatch_actions(run_id, acts);
        update_job_terminal(
            &state,
            request_id,
            JobStatus::Failed,
            None,
            Some("CS_LEASE_EXPIRED".into()),
        );
        state.push_local_log(
            clk_enter,
            "LEASE_EXP",
            format!(
                "Hết CS Lease ({}ms) cho {}:{} → dừng ghi DB & trả quyền CS",
                demo_cfg.lease_ttl_ms, resource.showtime_id, resource.seat_id
            ),
        );
        return;
    }

    // 5. Perform booking transaction through Laptop 5 Stateless Storage Gateway (ONLY while HELD!)
    let storage_timeout = if fault_mode == FaultMode::FdLease {
        remaining_lease
    } else {
        Duration::from_secs(5)
    };

    let book_req = StorageBookRequest {
        run_id: run_id.clone(),
        node_id: state.node_id(),
        request_id,
        showtime_id: resource.showtime_id,
        seat_id: resource.seat_id,
        customer_name,
        fault_mode,
        epoch,
        request_ts,
        fencing_token,
    };

    let storage_res = state.storage.book_in_cs(&book_req, storage_timeout).await;
    lock_or_recover(&state.cs_deadlines).remove(&resource);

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
            Some("NODE_FAULT_DEAD".into()),
        );
        return;
    }

    let (clk_after, ep_after) = {
        let eng = lock_or_recover(&state.engine);
        (eng.clock.value(), eng.membership.epoch)
    };

    match storage_res {
        Ok(resp) => {
            match resp.outcome.as_str() {
                "SUCCESS" => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingSuccess,
                        Some(resource),
                        Some(request_id),
                        None,
                        None,
                        json!({
                            "ticket_id": resp.ticket.as_ref().map(|t| t.ticket_id),
                            "fencing_token": fencing_token
                        }),
                    );
                    state.push_local_log(
                        clk_after,
                        "SUCCESS",
                        format!(
                            "Storage :8090 COMMIT thành công {}:{} (Fence #{})",
                            resource.showtime_id, resource.seat_id, fencing_token
                        ),
                    );
                    update_job_terminal(&state, request_id, JobStatus::Success, resp.ticket, None);
                }
                "SEAT_TAKEN" => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingRejected,
                        Some(resource),
                        Some(request_id),
                        None,
                        None,
                        json!({ "reason": "SEAT_TAKEN" }),
                    );
                    state.push_local_log(
                        clk_after,
                        "SEAT_TAKEN",
                        format!(
                            "Ghế {}:{} đã có chủ trong PG",
                            resource.showtime_id, resource.seat_id
                        ),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::SeatTaken,
                        None,
                        Some("SEAT_TAKEN".into()),
                    );
                }
                "FENCING_REJECTED" => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::FencingRejected,
                        Some(resource),
                        Some(request_id),
                        None,
                        None,
                        json!({ "fencing_token": fencing_token }),
                    );
                    state.push_local_log(
                        clk_after,
                        "FENCING_REJ",
                        format!("PG chặn zombie write (Fence #{})", fencing_token),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Failed,
                        None,
                        Some("FENCING_REJECTED".into()),
                    );
                }
                _ => {
                    state.telemetry.emit(
                        run_id.clone(),
                        ep_after,
                        clk_after,
                        EventKind::BookingError,
                        Some(resource),
                        Some(request_id),
                        None,
                        None,
                        json!({ "error_code": resp.error_code }),
                    );
                    update_job_terminal(
                        &state,
                        request_id,
                        JobStatus::Failed,
                        None,
                        resp.error_code.or(Some("STORAGE_ERROR".into())),
                    );
                }
            }

            // 6. Outcome is determined -> EXIT CS & flush deferred REPLYs!
            let finish_actions = {
                let mut eng = lock_or_recover(&state.engine);
                if eng.resources.get(&resource).map(|r| r.current_state()) == Some(State::Held) {
                    eng.finish(resource, request_id).unwrap_or_default()
                } else {
                    Vec::new()
                }
            };
            state.push_local_log(
                clk_after,
                "EXIT_CS",
                format!(
                    "Thoát CS {}:{} và xả deferred REPLY",
                    resource.showtime_id, resource.seat_id
                ),
            );
            state.dispatch_actions(run_id, finish_actions);
        }
        Err(StorageBookError::PreBeginUnavailable(err_code)) => {
            // Definite pre-BEGIN failure: transaction was NEVER started/committed in PG,
            // so it is completely safe to release CS in BOTH STRICT_RA and FD_LEASE (#24).
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(resource),
                Some(request_id),
                None,
                None,
                json!({ "error_code": err_code, "pre_begin": true }),
            );
            update_job_terminal(&state, request_id, JobStatus::Failed, None, Some(err_code));
            let finish_actions = {
                let mut eng = lock_or_recover(&state.engine);
                if eng.resources.get(&resource).map(|r| r.current_state()) == Some(State::Held) {
                    eng.finish(resource, request_id).unwrap_or_default()
                } else {
                    Vec::new()
                }
            };
            state.dispatch_actions(run_id, finish_actions);
        }
        Err(StorageBookError::UncertainOutcome(err_code)) => {
            // Indeterminate DB/network error after request sent:
            // - STRICT_RA: do NOT blindly release CS!
            // - FD_LEASE: WAIT until lease_deadline has fully elapsed before releasing CS (#24)!
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(resource),
                Some(request_id),
                None,
                None,
                json!({ "error_code": err_code, "uncertain_outcome": true }),
            );
            update_job_terminal(&state, request_id, JobStatus::Failed, None, Some(err_code));
            if fault_mode == FaultMode::FdLease {
                let wait_rem = lease_deadline.saturating_duration_since(Instant::now());
                if !wait_rem.is_zero() {
                    sleep(wait_rem).await;
                }
                if state.current_run_id() == run_id {
                    let finish_actions = {
                        let mut eng = lock_or_recover(&state.engine);
                        eng.abort_held_on_lease_expired(resource, request_id)
                            .unwrap_or_default()
                    };
                    state.dispatch_actions(run_id, finish_actions);
                }
            }
        }
    }
}

fn update_job_terminal(
    state: &AppState,
    request_id: Uuid,
    status: JobStatus,
    ticket: Option<shared::TicketDto>,
    error_code: Option<String>,
) {
    let mut jobs = lock_or_recover(&state.jobs);
    if let Some(j) = jobs.get_mut(&request_id) {
        j.status = status;
        j.ticket = ticket;
        j.error_code = error_code;
        j.lease_remaining_ms = None;
        j.updated_at = chrono::Utc::now();
    }
}

use crate::app::AppState;
use ra_core::State;
use serde_json::json;
use shared::{CsMode, EventKind, FaultMode, JobStatus, ResourceId, StorageBookRequest};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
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
    let gate = state.local_gate(resource);
    let _guard = gate.lock().await;

    let (run_id, current_mode, current_clk) = {
        let eng = state.engine.lock().expect("engine lock");
        (eng.run_id.clone(), eng.membership.mode, eng.clock.value())
    };

    // Unified RA_OFF (Sandbox TC17) mode: bypass Ricart–Agrawala completely (0 REQUEST / 0 REPLY)
    // and write directly to Laptop 5 `sandbox_attempts` (keeps real `bookings` UNIQUE untouched!).
    if current_mode == FaultMode::RaOff {
        {
            let mut jobs = state.jobs.lock().expect("jobs lock");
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
        match state.storage.sandbox_book(&sreq).await {
            Ok(resp) if resp.outcome == "SUCCESS" => {
                let ticket = shared::TicketDto {
                    ticket_id: resp.attempt_id,
                    request_id,
                    showtime_id: resource.showtime_id,
                    seat_id: resource.seat_id,
                    seat_label: format!("ID:{}", resource.seat_id),
                    booked_by_node: state.node_id(),
                    customer_name: format!("{customer_name} (RA_OFF)"),
                    price_vnd: 85000,
                    created_at: chrono::Utc::now(),
                };
                state.telemetry.emit(
                    run_id,
                    1,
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
                    1,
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
        let mut eng = state.engine.lock().expect("engine lock");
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
        let mut jobs = state.jobs.lock().expect("jobs lock");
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
    state.dispatch_actions(actions);

    // 2. Wait for all active peers' REPLYs (lost-wakeup-free: check under lock BEFORE awaiting)
    let notifier = state.get_or_create_notifier(request_id);
    let wait_started = Instant::now();
    let mut marked_blocked = false;

    loop {
        let notified = notifier.notified();
        let ready_state = {
            let eng = state.engine.lock().expect("engine lock");
            if eng.run_id != run_id {
                return; // Session reset happened cleanly
            }
            if eng.membership.mode == FaultMode::FdLease && !eng.membership.has_majority() {
                Err(JobStatus::PartitionBlocked)
            } else {
                match eng.resources.get(&resource).and_then(|r| r.active.as_ref()) {
                    Some(a) if a.id == request_id => Ok(a.pending.is_empty()),
                    _ => Err(JobStatus::Failed),
                }
            }
        };

        match ready_state {
            Ok(true) => {
                // Guarantee JobStore reflects 100% received REPLYs & peers before try_enter/finish!
                state.sync_job_from_engine(request_id, resource);
                break;
            }
            Err(term) => {
                update_job_terminal(&state, request_id, term, None, Some("ABORTED_WAIT".into()));
                return;
            }
            Ok(false) => {}
        }

        if !marked_blocked && wait_started.elapsed() >= Duration::from_secs(5) {
            marked_blocked = true;
            let (clk, ep) = {
                let eng = state.engine.lock().expect("engine lock");
                (eng.clock.value(), eng.membership.epoch)
            };
            {
                let mut jobs = state.jobs.lock().expect("jobs lock");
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
    }

    // 3. Enter Critical Section (HELD)
    let enter_res = {
        let mut eng = state.engine.lock().expect("engine lock");
        eng.try_enter(resource, request_id)
    };
    let (fencing_token, enter_actions) = match enter_res {
        Ok(v) => v,
        Err(e) => {
            update_job_terminal(
                &state,
                request_id,
                JobStatus::Failed,
                None,
                Some(format!("ENTER_CS_ERR: {e}")),
            );
            return;
        }
    };
    state.dispatch_actions(enter_actions);

    let (fault_mode, epoch, clk_enter) = {
        let eng = state.engine.lock().expect("engine lock");
        (eng.membership.mode, eng.membership.epoch, eng.clock.value())
    };
    let demo_cfg = state.demo_cfg.read().await.clone();
    let lease_deadline = Instant::now() + Duration::from_millis(demo_cfg.lease_ttl_ms);

    if fault_mode == FaultMode::FdLease {
        state
            .cs_deadlines
            .lock()
            .expect("deadlines lock")
            .insert(resource, lease_deadline);
    }

    {
        let mut jobs = state.jobs.lock().expect("jobs lock");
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

    // 4. Optional configurable CS Hold (0ms = real speed; >0ms = AUTO demo delay; MANUAL_HOLD = wait for button!)
    let manual_notify = Arc::new(Notify::new());
    state
        .manual_cs_releases
        .lock()
        .expect("manual_cs lock")
        .insert(resource, Arc::clone(&manual_notify));

    let lease_expired_during_hold = match demo_cfg.cs_mode {
        CsMode::Auto => {
            if demo_cfg.cs_hold_ms > 0 {
                let hold_dur = Duration::from_millis(demo_cfg.cs_hold_ms);
                if fault_mode == FaultMode::FdLease {
                    let lease_dur = Duration::from_millis(demo_cfg.lease_ttl_ms);
                    tokio::select! {
                        _ = manual_notify.notified() => false,
                        _ = sleep(hold_dur) => Instant::now() >= lease_deadline,
                        _ = sleep(lease_dur) => true,
                    }
                } else {
                    tokio::select! {
                        _ = manual_notify.notified() => false,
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
                let lease_dur = Duration::from_millis(demo_cfg.lease_ttl_ms);
                tokio::select! {
                    _ = manual_notify.notified() => false,
                    _ = sleep(lease_dur) => true,
                }
            } else {
                manual_notify.notified().await;
                false
            }
        }
    };

    state
        .manual_cs_releases
        .lock()
        .expect("manual_cs lock")
        .remove(&resource);

    // Abort if session was reset or node died while holding CS
    if state.current_run_id() != run_id || state.fault.read().await.is_dead() {
        state
            .cs_deadlines
            .lock()
            .expect("deadlines lock")
            .remove(&resource);
        return;
    }

    if fault_mode == FaultMode::FdLease
        && (lease_expired_during_hold || Instant::now() >= lease_deadline)
    {
        state
            .cs_deadlines
            .lock()
            .expect("deadlines lock")
            .remove(&resource);
        let acts = {
            let mut eng = state.engine.lock().expect("engine lock");
            eng.abort_held_on_lease_expired(resource, request_id)
                .unwrap_or_default()
        };
        state.dispatch_actions(acts);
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
        lease_deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(500))
    } else {
        Duration::from_secs(5)
    };

    let book_req = StorageBookRequest {
        run_id: run_id.clone(),
        node_id: state.config.node_id,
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
    state
        .cs_deadlines
        .lock()
        .expect("deadlines lock")
        .remove(&resource);

    if state.current_run_id() != run_id || state.fault.read().await.is_dead() {
        return;
    }

    let (clk_after, ep_after) = {
        let eng = state.engine.lock().expect("engine lock");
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
                let mut eng = state.engine.lock().expect("engine lock");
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
            state.dispatch_actions(finish_actions);
        }
        Err(err) => {
            // Indeterminate DB/network error during COMMIT:
            // - In STRICT_RA: do NOT blindly release CS!
            // - In FD_LEASE: release safely only if lease expired, relying on fencing_token.
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(resource),
                Some(request_id),
                None,
                None,
                json!({ "error": err }),
            );
            update_job_terminal(&state, request_id, JobStatus::Failed, None, Some(err));
            if fault_mode == FaultMode::FdLease {
                let finish_actions = {
                    let mut eng = state.engine.lock().expect("engine lock");
                    eng.abort_held_on_lease_expired(resource, request_id)
                        .unwrap_or_default()
                };
                state.dispatch_actions(finish_actions);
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
    let mut jobs = state.jobs.lock().expect("jobs lock");
    if let Some(j) = jobs.get_mut(&request_id) {
        j.status = status;
        j.ticket = ticket;
        j.error_code = error_code;
        j.lease_remaining_ms = None;
        j.updated_at = chrono::Utc::now();
    }
}

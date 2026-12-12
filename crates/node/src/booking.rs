use crate::app::{lock_or_recover, AppState};
use crate::storage_client::StorageBookError;
use ra_core::State;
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
            eng.run_id.clone(),
            eng.membership.mode,
            eng.membership.epoch,
            eng.clock.value(),
        )
    };

    // Unified RA_OFF (Sandbox TC17) mode: bypass Ricart–Agrawala completely (0 REQUEST / 0 REPLY)
    // and write directly to Laptop 5 `sandbox_attempts` (keeps real `bookings` UNIQUE untouched!).
    if current_mode == FaultMode::RaOff {
        let configured_hold = state.demo_cfg.read().await.cs_hold_ms;
        // Default 3.0s simulated payment/read-check-write window in RA_OFF so 2+ humans clicking
        // on LAN laptops easily reproduce Double Booking (while clicks after 3s get SEAT_TAKEN).
        let hold_ms = if configured_hold > 0 {
            configured_hold
        } else {
            3000
        };
        let ra_off_deadline = Instant::now() + Duration::from_millis(hold_ms);
        {
            let mut dls = lock_or_recover(&state.cs_deadlines);
            for &res in &resources {
                dls.insert(res, ra_off_deadline);
            }
        }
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
                "[RA_OFF] Tắt RA (0 REQ / 0 REP) → đọc ghế TRỐNG & xử lý không khóa CS ({:.1}s) cho ({res_label}) — bấm trùng lúc này sẽ gây DOUBLE BOOKING!",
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
        let price_vnd = state
            .storage
            .list_showtimes(None)
            .await
            .ok()
            .and_then(|sts| {
                sts.into_iter()
                    .find(|st| st.id == primary_resource.showtime_id)
                    .map(|st| st.price_vnd)
            })
            .unwrap_or(85000);

        // Dispatch ALL seats in the group IN PARALLEL (each with the same `read_delay_ms = hold_ms`)
        // so: (a) non-overlapping seats always book in parallel cleanly,
        //     (b) overlapping seats where 1 machine is faster -> slower gets `taken_seats` (REJECTED),
        //     (c) overlapping seats clicked concurrently -> BOTH write & report `double_booked_seats`!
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
        tickets.sort_by(|a, b| a.seat_label.cmp(&b.seat_label));
        taken_seats.sort();
        double_booked_seats.sort();
        clear_cs_deadlines(&state, &resources);

        if let Some(e) = first_err {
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
                        "[RA_OFF] CẢNH BÁO TRÙNG VÉ (DOUBLE BOOKING) trên ghế [{}] — 2+ máy cùng ghi đồng thời vì không có RA!{}",
                        double_booked_seats.join(", "),
                        if !taken_seats.is_empty() {
                            format!(" (Ghế đã bị lấy trước: {})", taken_seats.join(", "))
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
                        "[RA_OFF] Đặt song song được {} ghế; ghế [{}] đã bị máy khác nhanh hơn lấy trước!",
                        tickets.len(),
                        taken_seats.join(", ")
                    ),
                );
            } else {
                state.push_local_log(
                    current_clk,
                    "SUCCESS",
                    format!(
                        "[RA_OFF] Ghi song song thành công {} vé ({res_label}) — không trùng ghế!",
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
                    "[RA_OFF] Máy khác nhanh hơn đã lấy vé trước: [{}]",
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
                ra_core::RaError::MinorityBlocked => JobStatus::PartitionBlocked,
                ra_core::RaError::NotSynced => JobStatus::Syncing,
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
            "N{} ──▶ [{}] | REQUEST(ts={}) cho #{} ({} ghế, cần {}/{} REPLY)",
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

    // 2. Wait for ALL active peers' REPLYs on EVERY seat in the batch, then enter CS atomically (#17, #28)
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
                let acts = eng.cancel_wanted_batch(&resources, request_id);
                WaitOutcome::Abort(JobStatus::Failed, "NODE_FAULT_DEAD", acts)
            } else if eng.membership.mode == FaultMode::FdLease
                && (!eng.membership.has_majority(state.node_id()) || !live_quorum)
            {
                let acts = eng.cancel_wanted_batch(&resources, request_id);
                WaitOutcome::Abort(
                    JobStatus::PartitionBlocked,
                    "PARTITION_BLOCKED_MINORITY",
                    acts,
                )
            } else if !eng.membership.is_synced {
                let acts = eng.cancel_wanted_batch(&resources, request_id);
                WaitOutcome::Abort(JobStatus::Syncing, "NODE_SYNCING_REJOIN", acts)
            } else {
                let all_active_match = resources.iter().all(|res| {
                    eng.resources
                        .get(res)
                        .and_then(|r| r.active.as_ref())
                        .map(|a| a.id == request_id)
                        .unwrap_or(false)
                });
                if !all_active_match {
                    WaitOutcome::Abort(JobStatus::Failed, "ABORTED_WAIT", Vec::new())
                } else {
                    // Atomic batch check + try_enter_batch inside the SAME EngineState lock (zero hold-and-wait deadlock!)
                    match eng.try_enter_batch(&resources, request_id) {
                        Ok((token, acts)) => WaitOutcome::Entered(token, acts),
                        Err(ra_core::RaError::NotReadyToEnter) => WaitOutcome::StillWaiting,
                        Err(_) => {
                            let acts = eng.cancel_wanted_batch(&resources, request_id);
                            WaitOutcome::Abort(JobStatus::Failed, "ENTER_CS_ERR", acts)
                        }
                    }
                }
            }
        };

        match outcome {
            WaitOutcome::Entered(token, acts) => {
                state.sync_job_from_engine_batch(request_id, &resources);
                break (token, acts);
            }
            WaitOutcome::SessionChanged => return,
            WaitOutcome::Abort(term, code, cancel_acts) => {
                if !cancel_acts.is_empty() {
                    state.dispatch_actions(run_id.clone(), cancel_acts);
                }
                update_job_terminal(
                    &state,
                    request_id,
                    term,
                    None,
                    Vec::new(),
                    Vec::new(),
                    Some(code.into()),
                );
                return;
            }
            WaitOutcome::StillWaiting => {
                // Keep UI reply/epoch progress fresh after Epoch Changes in FD_LEASE!
                state.sync_job_from_engine_batch(request_id, &resources);
            }
        }

        if !marked_blocked && wait_started.elapsed() >= Duration::from_secs(5) {
            marked_blocked = true;
            let (clk, ep, mode_now) = {
                let eng = lock_or_recover(&state.engine);
                (eng.clock.value(), eng.membership.epoch, eng.membership.mode)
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
                    "[STRICT_RA] Quá 5s chưa đủ REPLY cho {res_label} — RA 1981 KHÔNG có Heartbeat FD/Epoch nên giữ WANTED & treo vĩnh viễn nếu peer sập trong CS!"
                )
            } else {
                format!(
                    "[FD_LEASE] Quá 5s chưa đủ REPLY cho {res_label} — giữ WANTED; nếu peer sập, Heartbeat FD sẽ chờ hết Lease TTL & đổi Epoch >= 3/4 để tự gỡ treo!"
                )
            };
            state.push_local_log(clk, "BLOCKED", block_msg);
            state.telemetry.emit(
                run_id.clone(),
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

        let _ = tokio::time::timeout(Duration::from_millis(500), notified).await;
    };

    // 3. We are now HELD inside Critical Section for ALL seats in the group!
    drop(notifier_guard);
    state.dispatch_actions(run_id.clone(), enter_actions);

    let (fault_mode, epoch, clk_enter) = {
        let eng = lock_or_recover(&state.engine);
        (eng.membership.mode, eng.membership.epoch, eng.clock.value())
    };
    let demo_cfg = state.demo_cfg.read().await.clone();
    let lease_deadline = Instant::now() + Duration::from_millis(demo_cfg.lease_ttl_ms);

    if fault_mode == FaultMode::FdLease {
        let mut dls = lock_or_recover(&state.cs_deadlines);
        for &res in &resources {
            dls.insert(res, lease_deadline);
        }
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
    let (expected_now, ok_peers_str, had_contention) = {
        let jobs = lock_or_recover(&state.jobs);
        let j_info = jobs
            .get(&request_id)
            .map(|j| {
                let ok_s = j
                    .received_peers
                    .iter()
                    .map(|id| format!("N{id}"))
                    .collect::<Vec<_>>()
                    .join(",");
                ((j.replies_received, j.replies_expected), ok_s)
            })
            .unwrap_or(((0, 0), String::new()));
        let contention = {
            let eng = lock_or_recover(&state.engine);
            resources.iter().any(|r| {
                eng.resources
                    .get(r)
                    .and_then(|rs| rs.active.as_ref())
                    .map(|a| a.contention_detected)
                    .unwrap_or(false)
            })
        };
        (j_info.0, j_info.1, contention)
    };
    state.push_local_log(
        clk_enter,
        "ENTER_CS",
        format!(
            "ĐỦ {}/{} REPLY [OK:{}] (ts={}) → VÀO CS (HELD) #{} ({} ghế | {} | Fence #{})",
            expected_now.0,
            expected_now.1,
            ok_peers_str,
            request_ts,
            res_label,
            resources.len(),
            if had_contention {
                "TRÙNG GHẾ - RA Conflict"
            } else {
                "KHÔNG TRÙNG - Fast-Path"
            },
            fencing_token
        ),
    );

    // 4. Optional configurable CS Hold using shared watch::Receiver<bool> (zero lost wakeup #18)
    let mut manual_rx = state.register_manual_cs_release_batch(&resources);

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

    state.remove_manual_cs_release_batch(&resources);

    // Abort if session was reset OR node died / fault_gen bumped while holding CS (#11, #21)
    if state.current_run_id() != run_id {
        clear_cs_deadlines(&state, &resources);
        return;
    }
    if state.fault_gen.load(Ordering::SeqCst) != my_fault_gen || state.fault.read().await.is_dead()
    {
        clear_cs_deadlines(&state, &resources);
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

    // Check Lease expiration BEFORE sending storage write — NO 500ms floor past lease_deadline (#24)!
    let remaining_lease = lease_deadline.saturating_duration_since(Instant::now());
    if fault_mode == FaultMode::FdLease
        && (lease_expired_during_hold || remaining_lease < Duration::from_millis(50))
    {
        clear_cs_deadlines(&state, &resources);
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
                "Hết CS Lease ({}ms) cho {res_label} → dừng ghi DB & trả quyền CS",
                demo_cfg.lease_ttl_ms
            ),
        );
        return;
    }

    // 5. Perform ONE atomic all-or-nothing booking transaction through Laptop 5 Storage Gateway (ONLY while HELD!)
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
        epoch,
        request_ts,
        fencing_token,
    };

    let storage_res = state.storage.book_in_cs(&book_req, storage_timeout).await;
    clear_cs_deadlines(&state, &resources);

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
        (eng.clock.value(), eng.membership.epoch)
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
                                "Từ chối toàn bộ cụm {} ghế (0 ghế đặt) — ghế đã bị đặt: {}",
                                resources.len(),
                                taken_display
                            )
                        } else {
                            format!("Ghế {taken_display} đã có chủ trong PG")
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
                        format!("PG chặn zombie write (Fence #{})", fencing_token),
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
                        json!({ "error_code": resp.error_code }),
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
                    .any(|r| eng.resources.get(r).map(|rs| rs.current_state()) == Some(State::Held))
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
                format!("Thoát CS #{res_label} (không có máy nào đang bị hoãn REPLY)")
            } else {
                let peer_list = flushed_peers
                    .iter()
                    .map(|id| format!("N{id}"))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("Thoát CS #{res_label} → Xả deferred REPLY tới: [{peer_list}]")
            };
            state.push_local_log(clk_after, "EXIT_CS", exit_msg);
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
                Some(primary_resource),
                Some(request_id),
                None,
                None,
                json!({ "error_code": err_code, "pre_begin": true }),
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
            // - FD_LEASE: WAIT until lease_deadline has fully elapsed before releasing CS (#24)!
            state.telemetry.emit(
                run_id.clone(),
                ep_after,
                clk_after,
                EventKind::BookingError,
                Some(primary_resource),
                Some(request_id),
                None,
                None,
                json!({ "error_code": err_code, "uncertain_outcome": true }),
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

fn clear_cs_deadlines(state: &AppState, resources: &[ResourceId]) {
    let mut dls = lock_or_recover(&state.cs_deadlines);
    for res in resources {
        dls.remove(res);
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

use crate::clock::LamportClock;
use crate::membership::EpochState;
use crate::state::{
    Action, ActiveRequest, DecisionEntry, DecisionKey, DeferredRequest, ResourceState, State,
};
use serde_json::json;
use shared::{
    try_compute_fencing_token, EventKind, FaultMode, FdJoinAck, NodeId, RaReply, RaRequest,
    ResourceId, MAJORITY_QUORUM, MAX_FENCING_EPOCH, MAX_LAMPORT_TS, PROTOCOL_VERSION,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RaError {
    #[error("Ricart-Agrawala engine is disabled in RA_OFF mode")]
    RaDisabled,
    #[error("node is currently syncing (is_synced=false), cannot request CS")]
    NotSynced,
    #[error("partition minority or excluded member: cannot request CS without quorum")]
    MinorityBlocked,
    #[error("insufficient active peers configured for RA")]
    InsufficientPeers,
    #[error("resource already has an active local request")]
    ResourceBusy,
    #[error("cannot enter CS: state/request/pending/membership check failed")]
    NotReadyToEnter,
    #[error("cannot exit CS: resource is not HELD by given request_id")]
    NotHeld,
    #[error("cannot cancel WANTED: resource is not WANTED by given request_id")]
    NotWanted,
    #[error("sender epoch is ahead of local epoch or node is not synced (retryable)")]
    EpochAhead,
    #[error("operation requires FD_LEASE mode")]
    InvalidMode,
    #[error("lamport clock or epoch overflow beyond fencing token bounds")]
    ClockOverflow,
    #[error("invalid envelope: {0}")]
    InvalidEnvelope(&'static str),
}

fn is_valid_node_id(id: NodeId) -> bool {
    (1..=4).contains(&id)
}

/// Pure, I/O-free Ricart–Agrawala state machine supporting both STRICT_RA and FD_LEASE.
pub struct RaEngine {
    pub self_id: NodeId,
    pub run_id: String,
    pub clock: LamportClock,
    pub membership: EpochState,
    pub resources: HashMap<ResourceId, ResourceState>,
    pub decision_cache: HashMap<DecisionKey, DecisionEntry>,
}

impl RaEngine {
    pub fn new(
        self_id: NodeId,
        run_id: String,
        mode: FaultMode,
        members: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        Self {
            self_id,
            run_id,
            clock: LamportClock::new(),
            membership: EpochState::new(mode, members),
            resources: HashMap::new(),
            decision_cache: HashMap::new(),
        }
    }

    pub fn reset(
        &mut self,
        new_run_id: String,
        mode: FaultMode,
        members: impl IntoIterator<Item = NodeId>,
        suspect_timeout_ms: u64,
        lease_ttl_ms: u64,
    ) {
        self.run_id = new_run_id;
        self.clock.reset();
        let mut m = EpochState::new(mode, members);
        m.suspect_timeout_ms = suspect_timeout_ms;
        m.lease_ttl_ms = lease_ttl_ms;
        self.membership = m;
        self.resources.clear();
        self.decision_cache.clear();
    }

    /// Strict readiness check shared by `on_reply`, `apply_epoch_change`, and `try_enter`.
    fn can_enter_cs_active(&self, active: &ActiveRequest) -> bool {
        if self.membership.mode == FaultMode::RaOff || !self.membership.is_synced {
            return false;
        }
        if !self.membership.active_members.contains(&self.self_id) {
            return false;
        }
        match self.membership.mode {
            FaultMode::RaOff => return false,
            FaultMode::StrictRa => {
                // STRICT_RA works for any fixed connected cluster N >= 2 (4/4 in full LAN demo,
                // never allowing 0/0 standalone CS) and strictly requires ALL (N - 1) REPLYs.
                if self.membership.active_members.len() < 2 {
                    return false;
                }
            }
            FaultMode::FdLease => {
                if !self.membership.has_majority(self.self_id) {
                    return false;
                }
            }
        }
        if !active.pending.is_empty() {
            return false;
        }
        let expected_peers = self.membership.other_active_peers(self.self_id);
        let min_peers = match self.membership.mode {
            FaultMode::StrictRa => 1,
            FaultMode::FdLease => MAJORITY_QUORUM - 1,
            FaultMode::RaOff => return false,
        };
        if expected_peers.len() < min_peers {
            return false;
        }
        expected_peers.iter().all(|p| active.received.contains(p))
    }

    /// Atomically ticks Lamport clock ONCE, transitions RELEASED -> WANTED,
    /// and emits identical `(request_ts, clock=request_ts)` REQUEST actions to all active peers.
    pub fn begin(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<(u64, Vec<Action>), RaError> {
        self.begin_batch(&[resource], request_id)
    }

    /// Atomic multi-seat ("đặt 1 cụm ghế") RA request:
    /// - Uses ONE single Lamport timestamp `(request_ts, self_id)` across all seats in the group
    ///   so overlapping groups obey strict global total order with ZERO deadlock!
    /// - Disjoint seat groups remain 100% independent and enter CS concurrently.
    pub fn begin_batch(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Result<(u64, Vec<Action>), RaError> {
        if resources.is_empty() {
            return Err(RaError::InvalidEnvelope("empty resource batch"));
        }
        if self.membership.mode == FaultMode::RaOff {
            return Err(RaError::RaDisabled);
        }
        if !self.membership.is_synced {
            return Err(RaError::NotSynced);
        }
        if !self.membership.active_members.contains(&self.self_id) {
            return Err(RaError::MinorityBlocked);
        }
        match self.membership.mode {
            FaultMode::RaOff => return Err(RaError::RaDisabled),
            FaultMode::FdLease => {
                if !self.membership.has_majority(self.self_id) {
                    return Err(RaError::MinorityBlocked);
                }
            }
            FaultMode::StrictRa => {
                if self.membership.active_members.len() < 2 {
                    return Err(RaError::InsufficientPeers);
                }
            }
        }

        let peers = self.membership.other_active_peers(self.self_id);
        if peers.is_empty() {
            return Err(RaError::InsufficientPeers);
        }

        let mut sorted_res: Vec<ResourceId> = resources.to_vec();
        sorted_res.sort_unstable();
        sorted_res.dedup();

        // Check ALL resources in the group are currently RELEASED before mutating anything!
        for &resource in &sorted_res {
            if let Some(res) = self.resources.get(&resource) {
                if res.current_state() != State::Released {
                    return Err(RaError::ResourceBusy);
                }
            }
        }

        // Single logical broadcast event: clock increments ONCE and is shared by all seats, peers & retries.
        let request_ts = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
        let epoch = self.membership.epoch;
        let mut actions = Vec::with_capacity(sorted_res.len() * (peers.len() + 1));

        for resource in sorted_res {
            let mut pending = HashSet::with_capacity(peers.len());
            let mut message_ids = HashMap::with_capacity(peers.len());

            actions.push(Action::EmitEvent {
                kind: EventKind::RequestCreated,
                resource: Some(resource),
                request_id: Some(request_id),
                peer_id: None,
                message_id: None,
                clock: request_ts,
                epoch,
                data: json!({
                    "request_ts": request_ts,
                    "expected_replies": peers.len(),
                }),
            });

            for &peer_id in &peers {
                let msg_id = Uuid::new_v4();
                pending.insert(peer_id);
                message_ids.insert(peer_id, msg_id);
                actions.push(Action::SendRequest(RaRequest {
                    version: PROTOCOL_VERSION,
                    run_id: self.run_id.clone(),
                    epoch,
                    message_id: msg_id,
                    msg_type: "REQUEST".to_string(),
                    sender_id: self.self_id,
                    receiver_id: peer_id,
                    resource,
                    request_id,
                    request_ts,
                    clock: request_ts,
                }));
            }

            let res = self.resources.entry(resource).or_default();
            res.state = Some(State::Wanted);
            res.active = Some(ActiveRequest {
                id: request_id,
                ts: request_ts,
                origin_epoch: epoch,
                epoch,
                message_ids,
                pending,
                received: HashSet::new(),
                contention_detected: false,
            });
        }

        Ok((request_ts, actions))
    }

    /// Pure Ricart–Agrawala priority rule: smaller `(request_ts, node_id)` has higher priority.
    pub fn should_defer(&self, resource: ResourceId, in_ts: u64, in_sender: NodeId) -> bool {
        let Some(res) = self.resources.get(&resource) else {
            return false;
        };
        match res.current_state() {
            State::Released => false,
            State::Held => true,
            State::Wanted => {
                if let Some(active) = &res.active {
                    (active.ts, self.self_id) < (in_ts, in_sender)
                } else {
                    false
                }
            }
        }
    }

    /// Processes an incoming RA REQUEST with strict envelope/epoch/membership validation,
    /// DecisionCache replay, Lamport clock update, and `should_defer` evaluation.
    pub fn on_request(&mut self, req: &RaRequest) -> Result<Vec<Action>, RaError> {
        if self.membership.mode == FaultMode::RaOff {
            return Err(RaError::RaDisabled);
        }
        if req.version != PROTOCOL_VERSION {
            return Err(RaError::InvalidEnvelope("version mismatch"));
        }
        if req.msg_type != "REQUEST" {
            return Err(RaError::InvalidEnvelope("msg_type must be REQUEST"));
        }
        if req.run_id != self.run_id {
            return Err(RaError::InvalidEnvelope("run_id mismatch"));
        }
        if !is_valid_node_id(req.sender_id)
            || req.receiver_id != self.self_id
            || req.sender_id == self.self_id
        {
            return Err(RaError::InvalidEnvelope("sender/receiver mismatch"));
        }
        if req.request_ts == 0 || req.clock != req.request_ts {
            return Err(RaError::InvalidEnvelope(
                "request_ts and clock must match and be > 0",
            ));
        }
        if req.clock >= MAX_LAMPORT_TS || req.epoch == 0 || req.epoch > MAX_FENCING_EPOCH {
            return Err(RaError::InvalidEnvelope("clock or epoch out of bounds"));
        }

        if self.membership.mode == FaultMode::StrictRa && !self.membership.is_synced {
            // After a DEAD crash in STRICT_RA, even if the node revives online, classic RA (1981)
            // has no JOIN/JOIN_ACK recovery protocol; staying unsynced prevents issuing stale REPLYs
            // so waiting peers remain hung (and mutual exclusion stays safe) until Reset or FD_LEASE.
            return Err(RaError::NotSynced);
        }

        if self.membership.mode == FaultMode::FdLease {
            // Bug #06: If sender is on a newer epoch or we have not finished syncing,
            // reject as retryable WITHOUT touching clock or writing a stale epoch into DecisionCache.
            if !self.membership.is_synced || req.epoch > self.membership.epoch {
                return Err(RaError::EpochAhead);
            }
            // Bug #01/#02: Refuse to act if we ourselves are excluded from active_members.
            if !self.membership.active_members.contains(&self.self_id) {
                return Err(RaError::MinorityBlocked);
            }
            // Bug #02: Refuse to grant REPLY to any sender NOT in active_members (even if req.epoch == local epoch!).
            // Surviving active members whose retried REQUEST crossed an epoch boundary are allowed through.
            if !self.membership.active_members.contains(&req.sender_id) {
                let clk = self.clock.value();
                let active_vec: Vec<NodeId> =
                    self.membership.active_members.iter().copied().collect();
                return Ok(vec![
                    Action::EmitEvent {
                        kind: EventKind::RejoinRequired,
                        resource: Some(req.resource),
                        request_id: Some(req.request_id),
                        peer_id: Some(req.sender_id),
                        message_id: Some(req.message_id),
                        clock: clk,
                        epoch: self.membership.epoch,
                        data: json!({
                            "stale_epoch": req.epoch,
                            "current_epoch": self.membership.epoch
                        }),
                    },
                    Action::SendRejoinRequired {
                        to: req.sender_id,
                        current_epoch: self.membership.epoch,
                        clock: clk,
                        active_members: active_vec,
                    },
                ]);
            }
        }

        let key = DecisionKey {
            run_id: req.run_id.clone(),
            sender_id: req.sender_id,
            request_id: req.request_id,
            resource: req.resource,
        };

        // DecisionCache: exact replay for duplicate retries without re-evaluating or creating a new message_id.
        // Mark `is_replay: true` so transport does not emit duplicate EventKind::ReplySent telemetry (#28/#31).
        if let Some(entry) = self.decision_cache.get(&key) {
            return match entry {
                DecisionEntry::Granted(saved_reply) => {
                    let mut reply = saved_reply.clone();
                    if self.membership.mode == FaultMode::FdLease
                        && reply.epoch < self.membership.epoch
                    {
                        reply.epoch = self.membership.epoch;
                    }
                    Ok(vec![Action::SendReply {
                        reply,
                        is_replay: true,
                    }])
                }
                DecisionEntry::Deferred(_) => Ok(Vec::new()),
            };
        }

        let clk_after_recv = self
            .clock
            .try_on_receive(req.clock)
            .map_err(|_| RaError::ClockOverflow)?;
        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::RequestReceived,
            resource: Some(req.resource),
            request_id: Some(req.request_id),
            peer_id: Some(req.sender_id),
            message_id: Some(req.message_id),
            clock: clk_after_recv,
            epoch: self.membership.epoch,
            data: json!({ "request_ts": req.request_ts, "sender_epoch": req.epoch }),
        }];

        let (local_state_before, own_ts_before) = self
            .resources
            .get(&req.resource)
            .map(|r| (r.current_state(), r.active.as_ref().map(|a| a.ts)))
            .unwrap_or((State::Released, None));

        if local_state_before != State::Released {
            if let Some(active) = self
                .resources
                .get_mut(&req.resource)
                .and_then(|r| r.active.as_mut())
            {
                active.contention_detected = true;
            }
        }

        if self.should_defer(req.resource, req.request_ts, req.sender_id) {
            let def = DeferredRequest {
                sender: req.sender_id,
                request_id: req.request_id,
                request_ts: req.request_ts,
                message_id: req.message_id,
                epoch: self.membership.epoch,
            };
            let deferred_count = {
                let rs = self.resources.entry(req.resource).or_default();
                rs.deferred.insert(req.request_id, def.clone());
                rs.deferred.len()
            };
            self.decision_cache
                .insert(key, DecisionEntry::Deferred(def));
            let own_state_str = match local_state_before {
                State::Held => "HELD",
                State::Wanted => "WANTED",
                State::Released => "RELEASED",
            };
            actions.push(Action::EmitEvent {
                kind: EventKind::ReplyDeferred,
                resource: Some(req.resource),
                request_id: Some(req.request_id),
                peer_id: Some(req.sender_id),
                message_id: Some(req.message_id),
                clock: clk_after_recv,
                epoch: self.membership.epoch,
                data: json!({
                    "request_ts": req.request_ts,
                    "own_state": own_state_str,
                    "own_ts": own_ts_before,
                    "deferred_count": deferred_count,
                }),
            });
        } else {
            let reply_clock = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
            let reply = RaReply {
                version: PROTOCOL_VERSION,
                run_id: self.run_id.clone(),
                epoch: self.membership.epoch,
                message_id: Uuid::new_v4(),
                in_reply_to: req.message_id,
                msg_type: "REPLY".to_string(),
                sender_id: self.self_id,
                receiver_id: req.sender_id,
                resource: req.resource,
                request_id: req.request_id,
                request_ts: req.request_ts,
                clock: reply_clock,
            };
            self.decision_cache
                .insert(key, DecisionEntry::Granted(reply.clone()));
            actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
        }

        Ok(actions)
    }

    /// Processes an incoming RA REPLY; validates state, request_id, epoch, `in_reply_to`,
    /// and `pending` BEFORE updating Lamport Clock or emitting `ReplyReceived` (#14).
    pub fn on_reply(&mut self, reply: &RaReply) -> Result<Vec<Action>, RaError> {
        if self.membership.mode == FaultMode::RaOff {
            return Err(RaError::RaDisabled);
        }
        if reply.version != PROTOCOL_VERSION {
            return Err(RaError::InvalidEnvelope("version mismatch"));
        }
        if reply.msg_type != "REPLY" {
            return Err(RaError::InvalidEnvelope("msg_type must be REPLY"));
        }
        if reply.run_id != self.run_id {
            return Err(RaError::InvalidEnvelope("run_id mismatch"));
        }
        if !is_valid_node_id(reply.sender_id)
            || reply.receiver_id != self.self_id
            || reply.sender_id == self.self_id
        {
            return Err(RaError::InvalidEnvelope("sender/receiver mismatch"));
        }
        if reply.clock == 0
            || reply.clock >= MAX_LAMPORT_TS
            || reply.epoch == 0
            || reply.epoch > MAX_FENCING_EPOCH
        {
            return Err(RaError::InvalidEnvelope("clock or epoch out of bounds"));
        }

        if !self.membership.is_synced {
            return Ok(Vec::new());
        }
        if self.membership.mode == FaultMode::FdLease
            && !self.membership.active_members.contains(&reply.sender_id)
        {
            return Ok(Vec::new());
        }

        // Validate against active WANTED request BEFORE advancing clock or emitting ReplyReceived (#14).
        let is_valid_pending = {
            let Some(res) = self.resources.get(&reply.resource) else {
                return Ok(Vec::new());
            };
            if res.current_state() != State::Wanted {
                return Ok(Vec::new());
            }
            let Some(active) = res.active.as_ref() else {
                return Ok(Vec::new());
            };
            if active.id != reply.request_id {
                return Ok(Vec::new());
            }
            if self.membership.mode == FaultMode::FdLease
                && (reply.epoch < active.origin_epoch || reply.epoch > self.membership.epoch)
            {
                return Ok(Vec::new());
            }
            if active.message_ids.get(&reply.sender_id) != Some(&reply.in_reply_to) {
                return Ok(Vec::new());
            }
            active.pending.contains(&reply.sender_id)
        };

        if !is_valid_pending {
            return Ok(Vec::new());
        }

        let clk = self
            .clock
            .try_on_receive(reply.clock)
            .map_err(|_| RaError::ClockOverflow)?;

        let (ready, req_ts, received_peers, pending_peers, replies_expected) = {
            let expected_cnt = self.membership.expected_replies(self.self_id);
            let res = self.resources.get_mut(&reply.resource).expect("checked");
            let active = res.active.as_mut().expect("checked");
            active.pending.remove(&reply.sender_id);
            active.received.insert(reply.sender_id);
            let mut rec: Vec<NodeId> = active.received.iter().copied().collect();
            rec.sort_unstable();
            let mut pend: Vec<NodeId> = active.pending.iter().copied().collect();
            pend.sort_unstable();
            let ts = active.ts;
            let active_clone = active.clone();
            (
                self.can_enter_cs_active(&active_clone),
                ts,
                rec,
                pend,
                expected_cnt,
            )
        };

        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::ReplyReceived,
            resource: Some(reply.resource),
            request_id: Some(reply.request_id),
            peer_id: Some(reply.sender_id),
            message_id: Some(reply.message_id),
            clock: clk,
            epoch: self.membership.epoch,
            data: json!({
                "in_reply_to": reply.in_reply_to,
                "reply_epoch": reply.epoch,
                "request_ts": req_ts,
                "reply_clock": reply.clock,
                "replies_received": received_peers.len(),
                "replies_expected": replies_expected,
                "received_peers": received_peers,
                "pending_peers": pending_peers,
                "ready_for_cs": ready,
            }),
        }];

        if ready {
            actions.push(Action::NotifyReady {
                resource: reply.resource,
                request_id: reply.request_id,
            });
        }

        Ok(actions)
    }

    /// Transitions WANTED -> HELD atomically strictly when `can_enter_cs_active` holds.
    /// Returns `(fencing_token, actions)`.
    pub fn try_enter(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<(i64, Vec<Action>), RaError> {
        self.try_enter_batch(&[resource], request_id)
    }

    /// Transitions ALL resources in a seat group from `WANTED -> HELD` atomically ONLY when
    /// EVERY resource in the group has received ALL required `REPLY`s (zero hold-and-wait deadlock!).
    pub fn try_enter_batch(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Result<(i64, Vec<Action>), RaError> {
        if resources.is_empty() {
            return Err(RaError::NotReadyToEnter);
        }
        let mut sorted_res: Vec<ResourceId> = resources.to_vec();
        sorted_res.sort_unstable();
        sorted_res.dedup();

        let mut active_ts: Option<u64> = None;
        for &resource in &sorted_res {
            let Some(res) = self.resources.get(&resource) else {
                return Err(RaError::NotReadyToEnter);
            };
            if res.current_state() != State::Wanted {
                return Err(RaError::NotReadyToEnter);
            }
            let Some(active) = &res.active else {
                return Err(RaError::NotReadyToEnter);
            };
            if active.id != request_id || !self.can_enter_cs_active(active) {
                return Err(RaError::NotReadyToEnter);
            }
            active_ts = Some(active.ts);
        }

        let ts = active_ts.ok_or(RaError::NotReadyToEnter)?;
        let epoch = self.membership.epoch;
        let fencing_token = try_compute_fencing_token(epoch, ts, self.self_id)
            .map_err(|_| RaError::ClockOverflow)?;
        let clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;

        let expected_cnt = self.membership.expected_replies(self.self_id);
        let mut actions = Vec::with_capacity(sorted_res.len());
        for resource in sorted_res {
            let res = self.resources.get_mut(&resource).expect("checked");
            res.state = Some(State::Held);
            let (mut rec, contention) = res
                .active
                .as_ref()
                .map(|a| {
                    let mut v: Vec<NodeId> = a.received.iter().copied().collect();
                    v.sort_unstable();
                    (v, a.contention_detected)
                })
                .unwrap_or_else(|| (Vec::new(), false));
            rec.sort_unstable();
            actions.push(Action::EmitEvent {
                kind: EventKind::EnterCs,
                resource: Some(resource),
                request_id: Some(request_id),
                peer_id: None,
                message_id: None,
                clock: clk,
                epoch,
                data: json!({
                    "fencing_token": fencing_token,
                    "request_ts": ts,
                    "replies_received": rec.len(),
                    "replies_expected": expected_cnt,
                    "received_peers": rec,
                    "contention_detected": contention,
                }),
            });
        }

        Ok((fencing_token, actions))
    }

    /// Cancels ALL `WANTED` resources in a batch and flushes deferred REPLYs.
    pub fn cancel_wanted_batch(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Vec<Action> {
        let mut all = Vec::new();
        for &r in resources {
            if let Ok(acts) = self.cancel_wanted(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Releases ALL `HELD` resources in a batch (`EXIT_CS`) and flushes deferred REPLYs.
    pub fn finish_batch(&mut self, resources: &[ResourceId], request_id: Uuid) -> Vec<Action> {
        let mut all = Vec::new();
        for &r in resources {
            if let Ok(acts) = self.finish(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Releases ALL `HELD` resources in a batch on `FD_LEASE` expiration (`LEASE_EXPIRED`).
    pub fn abort_held_batch_on_lease_expired(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Vec<Action> {
        let mut all = Vec::new();
        for &r in resources {
            if let Ok(acts) = self.abort_held_on_lease_expired(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Cancels a `WANTED` request (e.g., on partition block, timeout, or reset), transitions
    /// `WANTED -> RELEASED`, and flushes deferred REPLYs so peers are never deadlocked (#17).
    pub fn cancel_wanted(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<Vec<Action>, RaError> {
        let Some(res) = self.resources.get_mut(&resource) else {
            return Err(RaError::NotWanted);
        };
        if res.current_state() != State::Wanted {
            return Err(RaError::NotWanted);
        }
        if res.active.as_ref().map(|a| a.id) != Some(request_id) {
            return Err(RaError::NotWanted);
        }

        res.state = Some(State::Released);
        res.active = None;
        let mut deferred_list: Vec<DeferredRequest> =
            res.deferred.drain().map(|(_, v)| v).collect();
        deferred_list.sort_by_key(|d| (d.request_ts, d.sender));

        let epoch = self.membership.epoch;
        let mut actions = Vec::new();
        for def in deferred_list {
            let key = DecisionKey {
                run_id: self.run_id.clone(),
                sender_id: def.sender,
                request_id: def.request_id,
                resource,
            };
            if self.membership.mode == FaultMode::FdLease
                && !self.membership.active_members.contains(&def.sender)
            {
                if matches!(
                    self.decision_cache.get(&key),
                    Some(DecisionEntry::Deferred(_))
                ) {
                    self.decision_cache.remove(&key);
                }
                continue;
            }
            let reply_clock = self.clock.tick();
            let reply = RaReply {
                version: PROTOCOL_VERSION,
                run_id: self.run_id.clone(),
                epoch,
                message_id: Uuid::new_v4(),
                in_reply_to: def.message_id,
                msg_type: "REPLY".to_string(),
                sender_id: self.self_id,
                receiver_id: def.sender,
                resource,
                request_id: def.request_id,
                request_ts: def.request_ts,
                clock: reply_clock,
            };
            self.decision_cache
                .insert(key, DecisionEntry::Granted(reply.clone()));
            actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
        }
        Ok(actions)
    }

    /// Transitions HELD -> RELEASED, generates exact RaReply for all deferred peers,
    /// promotes DecisionCache entries to `Granted(reply)`, and emits `SendReply`.
    pub fn finish(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<Vec<Action>, RaError> {
        self.release_cs_internal(resource, request_id, EventKind::ExitCs)
    }

    /// Releases CS when FD_LEASE TTL expires before DB commit completes.
    pub fn abort_held_on_lease_expired(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<Vec<Action>, RaError> {
        self.release_cs_internal(resource, request_id, EventKind::LeaseExpired)
    }

    fn release_cs_internal(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
        exit_kind: EventKind,
    ) -> Result<Vec<Action>, RaError> {
        let Some(res) = self.resources.get_mut(&resource) else {
            return Err(RaError::NotHeld);
        };
        if res.current_state() != State::Held {
            return Err(RaError::NotHeld);
        }
        if res.active.as_ref().map(|a| a.id) != Some(request_id) {
            return Err(RaError::NotHeld);
        }

        res.state = Some(State::Released);
        res.active = None;
        let mut deferred_list: Vec<DeferredRequest> =
            res.deferred.drain().map(|(_, v)| v).collect();
        deferred_list.sort_by_key(|d| (d.request_ts, d.sender));

        let epoch = self.membership.epoch;
        let exit_clk = self.clock.tick();

        let mut reply_actions = Vec::new();
        for def in deferred_list {
            let key = DecisionKey {
                run_id: self.run_id.clone(),
                sender_id: def.sender,
                request_id: def.request_id,
                resource,
            };
            if self.membership.mode == FaultMode::FdLease
                && !self.membership.active_members.contains(&def.sender)
            {
                // Bug #27: Clean stale Deferred entry in decision_cache for excluded peer.
                if matches!(
                    self.decision_cache.get(&key),
                    Some(DecisionEntry::Deferred(_))
                ) {
                    self.decision_cache.remove(&key);
                }
                continue;
            }
            let reply_clock = self.clock.tick();
            let reply = RaReply {
                version: PROTOCOL_VERSION,
                run_id: self.run_id.clone(),
                epoch,
                message_id: Uuid::new_v4(),
                in_reply_to: def.message_id,
                msg_type: "REPLY".to_string(),
                sender_id: self.self_id,
                receiver_id: def.sender,
                resource,
                request_id: def.request_id,
                request_ts: def.request_ts,
                clock: reply_clock,
            };
            self.decision_cache
                .insert(key, DecisionEntry::Granted(reply.clone()));
            reply_actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
        }

        // Bug #27: deferred_count reflects actual replies sent, not skipped excluded peers.
        let mut actions = Vec::with_capacity(reply_actions.len() + 1);
        actions.push(Action::EmitEvent {
            kind: exit_kind,
            resource: Some(resource),
            request_id: Some(request_id),
            peer_id: None,
            message_id: None,
            clock: exit_clk,
            epoch,
            data: json!({ "deferred_count": reply_actions.len() }),
        });
        actions.extend(reply_actions);

        Ok(actions)
    }

    /// FD_LEASE Majority Epoch View Change:
    /// - Rejects any view with `< MAJORITY_QUORUM` valid members (#04).
    /// - If `self_id` was excluded from `new_members`, sets `is_synced = false` and clears local RAM (#01).
    /// - Adds newly joined peers (`new_members \ old_members`) into `active.pending` and emits catch-up REQUESTs (#03).
    /// - Re-sends REQUEST(epoch=new_epoch) to surviving pending peers so waiters never hang (#05).
    /// - Cleans stale `DecisionEntry::Deferred` entries for excluded peers (#27).
    pub fn apply_epoch_change(
        &mut self,
        new_epoch: u64,
        new_members: BTreeSet<NodeId>,
        voters: BTreeSet<NodeId>,
        reason: &str,
    ) -> Vec<Action> {
        if self.membership.mode != FaultMode::FdLease
            || new_epoch <= self.membership.epoch
            || new_epoch > MAX_FENCING_EPOCH
        {
            return Vec::new();
        }
        let valid_members: BTreeSet<NodeId> = new_members
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        if valid_members.len() < MAJORITY_QUORUM {
            return Vec::new();
        }
        let valid_voters: BTreeSet<NodeId> = voters
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();

        let old_members = self.membership.active_members.clone();
        self.membership.epoch = new_epoch;
        self.membership.active_members = valid_members.clone();
        if valid_voters.len() >= MAJORITY_QUORUM {
            self.membership.epoch_voters = valid_voters;
        } else {
            self.membership.epoch_voters = valid_members.clone();
        }

        let clk = self.clock.tick();

        // Bug #01: If we ourselves were excluded from the majority view, isolate immediately!
        if !valid_members.contains(&self.self_id) {
            self.membership.is_synced = false;
            self.membership.join_acks.clear();
            self.resources.clear();
            self.decision_cache
                .retain(|_, v| !matches!(v, DecisionEntry::Deferred(_)));
            return vec![Action::EmitEvent {
                kind: EventKind::EpochChanged,
                resource: None,
                request_id: None,
                peer_id: None,
                message_id: None,
                clock: clk,
                epoch: new_epoch,
                data: json!({
                    "active_members": valid_members.iter().copied().collect::<Vec<_>>(),
                    "reason": reason,
                    "self_excluded": true,
                }),
            }];
        }

        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::EpochChanged,
            resource: None,
            request_id: None,
            peer_id: None,
            message_id: None,
            clock: clk,
            epoch: new_epoch,
            data: json!({
                "active_members": valid_members.iter().copied().collect::<Vec<_>>(),
                "reason": reason,
            }),
        }];

        // Bug #03: Peers newly added in this epoch must be queried before entering CS!
        let added_peers: Vec<NodeId> = valid_members
            .difference(&old_members)
            .copied()
            .filter(|&p| p != self.self_id)
            .collect();

        let run_id = self.run_id.clone();
        let self_id = self.self_id;
        let is_synced = self.membership.is_synced;
        let has_maj = self.membership.has_majority(self_id);
        let expected_peers = self.membership.other_active_peers(self_id);

        let mut stale_deferred_keys = Vec::new();
        for (resource, res) in &mut self.resources {
            if res.current_state() == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    active.pending.retain(|peer| valid_members.contains(peer));
                    active.received.retain(|peer| valid_members.contains(peer));
                    for &added in &added_peers {
                        if !active.received.contains(&added) {
                            active.pending.insert(added);
                            active.message_ids.insert(added, Uuid::new_v4());
                        }
                    }
                    active.epoch = new_epoch;

                    let ready_now = is_synced
                        && has_maj
                        && active.pending.is_empty()
                        && expected_peers.len() >= MAJORITY_QUORUM - 1
                        && expected_peers.iter().all(|p| active.received.contains(p));

                    if ready_now {
                        actions.push(Action::NotifyReady {
                            resource: *resource,
                            request_id: active.id,
                        });
                    } else if is_synced && has_maj {
                        // Re-send REQUEST with the new epoch to all remaining live pending peers
                        // (including newly added peers) so surviving waiters never hang (#03/#05).
                        let mut sorted_pending: Vec<NodeId> =
                            active.pending.iter().copied().collect();
                        sorted_pending.sort_unstable();
                        for peer_id in sorted_pending {
                            let msg_id = *active
                                .message_ids
                                .entry(peer_id)
                                .or_insert_with(Uuid::new_v4);
                            actions.push(Action::SendRequest(RaRequest {
                                version: PROTOCOL_VERSION,
                                run_id: run_id.clone(),
                                epoch: new_epoch,
                                message_id: msg_id,
                                msg_type: "REQUEST".to_string(),
                                sender_id: self_id,
                                receiver_id: peer_id,
                                resource: *resource,
                                request_id: active.id,
                                request_ts: active.ts,
                                clock: active.ts,
                            }));
                        }
                    }
                }
            }
            // Bug #27: Clean excluded peers from deferred AND record their DecisionCache keys.
            let mut removed_deferred = Vec::new();
            res.deferred.retain(|_, d| {
                let keep = valid_members.contains(&d.sender);
                if !keep {
                    removed_deferred.push((d.sender, d.request_id));
                }
                keep
            });
            for (sender, req_id) in removed_deferred {
                stale_deferred_keys.push(DecisionKey {
                    run_id: run_id.clone(),
                    sender_id: sender,
                    request_id: req_id,
                    resource: *resource,
                });
            }
        }
        for key in stale_deferred_keys {
            if matches!(
                self.decision_cache.get(&key),
                Some(DecisionEntry::Deferred(_))
            ) {
                self.decision_cache.remove(&key);
            }
        }

        actions
    }

    /// Dynamic Re-join Step 1: isolate reviving node (`is_synced = false`, clear RAM state).
    pub fn begin_rejoin(&mut self) -> Vec<Action> {
        if self.membership.mode != FaultMode::FdLease {
            return Vec::new();
        }
        self.resources.clear();
        self.decision_cache.clear();
        self.membership.is_synced = false;
        self.membership.join_acks.clear();
        let clk = self.clock.value();
        vec![Action::EmitEvent {
            kind: EventKind::NodeJoining,
            resource: None,
            request_id: None,
            peer_id: None,
            message_id: None,
            clock: clk,
            epoch: self.membership.epoch,
            data: json!({ "is_synced": false }),
        }]
    }

    /// Dynamic Re-join Step 2 (on alive peers): adds joining node, bumps epoch if previously
    /// excluded, and returns catch-up REQUESTs for ALL locally WANTED resources where
    /// `!active.received.contains(&joining_node)` (#12).
    pub fn handle_peer_join(
        &mut self,
        joining_node: NodeId,
    ) -> Result<(FdJoinAck, Vec<Action>), RaError> {
        if self.membership.mode != FaultMode::FdLease {
            return Err(RaError::InvalidMode);
        }
        if !is_valid_node_id(joining_node) || joining_node == self.self_id {
            return Err(RaError::InvalidEnvelope("invalid joining_node"));
        }
        if !self.membership.is_synced {
            return Err(RaError::NotSynced);
        }
        if !self.membership.has_majority(self.self_id) {
            return Err(RaError::MinorityBlocked);
        }

        let epoch_bumped = !self.membership.active_members.contains(&joining_node);
        if epoch_bumped {
            if self.membership.epoch >= MAX_FENCING_EPOCH {
                return Err(RaError::ClockOverflow);
            }
            self.membership.active_members.insert(joining_node);
            self.membership.epoch += 1;
            // Preserve majority quorum proof (>= 3) so lagging peers can also converge via Heartbeat.
            self.membership.epoch_voters = self.membership.active_members.clone();
        }

        let epoch = self.membership.epoch;
        let clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
        let active_vec: Vec<NodeId> = self.membership.active_members.iter().copied().collect();

        let mut actions = Vec::new();
        if epoch_bumped {
            actions.push(Action::EmitEvent {
                kind: EventKind::EpochChanged,
                resource: None,
                request_id: None,
                peer_id: Some(joining_node),
                message_id: None,
                clock: clk,
                epoch,
                data: json!({ "rejoined_node": joining_node, "active_members": active_vec }),
            });
        }

        // Remove any stale Deferred requests from the crashed-and-restarted joining_node.
        let run_id = self.run_id.clone();
        let mut stale_keys = Vec::new();
        for (resource, res) in &mut self.resources {
            res.deferred.retain(|_, d| {
                let keep = d.sender != joining_node;
                if !keep {
                    stale_keys.push(DecisionKey {
                        run_id: run_id.clone(),
                        sender_id: d.sender,
                        request_id: d.request_id,
                        resource: *resource,
                    });
                }
                keep
            });
            // Send catch-up REQUEST for every WANTED resource where we do NOT yet have a REPLY
            // from joining_node — even if joining_node was still in `pending` (e.g. fast restart
            // before T_suspect) (#12). Use a fresh message_id so pre-crash replies cannot match.
            if res.current_state() == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    active.epoch = epoch;
                    if !active.received.contains(&joining_node) {
                        let msg_id = Uuid::new_v4();
                        active.pending.insert(joining_node);
                        active.message_ids.insert(joining_node, msg_id);
                        actions.push(Action::SendRequest(RaRequest {
                            version: PROTOCOL_VERSION,
                            run_id: run_id.clone(),
                            epoch,
                            message_id: msg_id,
                            msg_type: "REQUEST".to_string(),
                            sender_id: self.self_id,
                            receiver_id: joining_node,
                            resource: *resource,
                            request_id: active.id,
                            request_ts: active.ts,
                            clock: active.ts,
                        }));
                    }
                }
            }
        }
        for key in stale_keys {
            if matches!(
                self.decision_cache.get(&key),
                Some(DecisionEntry::Deferred(_))
            ) {
                self.decision_cache.remove(&key);
            }
        }

        let ack = FdJoinAck {
            run_id: self.run_id.clone(),
            sender_id: self.self_id,
            receiver_id: joining_node,
            epoch,
            clock: clk,
            active_members: active_vec,
        };
        Ok((ack, actions))
    }

    /// Dynamic Re-join Step 3 (on reviving node): syncs Lamport clock, epoch, active_members,
    /// rejects stale-epoch ACKs, resets `join_acks` on epoch bump, and unlocks `is_synced = true`
    /// ONLY when `has_majority(self_id)` AND `join_acks.len() >= MAJORITY_QUORUM - 1` (#13).
    pub fn on_join_ack(&mut self, ack: &FdJoinAck) -> Vec<Action> {
        if self.membership.mode != FaultMode::FdLease
            || ack.run_id != self.run_id
            || ack.receiver_id != self.self_id
            || !is_valid_node_id(ack.sender_id)
            || ack.sender_id == self.self_id
            || ack.epoch == 0
            || ack.epoch > MAX_FENCING_EPOCH
            || ack.clock >= MAX_LAMPORT_TS
        {
            return Vec::new();
        }
        // Bug #13: Reject ACKs from stale epochs.
        if ack.epoch < self.membership.epoch {
            return Vec::new();
        }

        let Ok(clk) = self.clock.try_on_receive(ack.clock) else {
            return Vec::new();
        };

        let mut merged: BTreeSet<NodeId> = ack
            .active_members
            .iter()
            .copied()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        merged.insert(self.self_id);

        if ack.epoch > self.membership.epoch {
            self.membership.epoch = ack.epoch;
            self.membership.active_members = merged;
            self.membership.join_acks.clear();
        } else if merged.len() > self.membership.active_members.len() {
            self.membership.active_members = merged;
        }
        self.membership.join_acks.insert(ack.sender_id);

        // Bug #13: Must belong to a real majority (>= 3 members) AND receive >= 2 same-epoch ACKs
        // (self + >=2 alive peers = >=3 nodes majority).
        let required_acks = MAJORITY_QUORUM - 1;
        if !self.membership.is_synced
            && self.membership.has_majority(self.self_id)
            && self.membership.join_acks.len() >= required_acks
        {
            self.membership.is_synced = true;
            let mut voters: BTreeSet<NodeId> = self.membership.join_acks.iter().copied().collect();
            voters.insert(self.self_id);
            self.membership.epoch_voters = voters;
            return vec![Action::EmitEvent {
                kind: EventKind::NodeRejoined,
                resource: None,
                request_id: None,
                peer_id: None,
                message_id: None,
                clock: clk,
                epoch: self.membership.epoch,
                data: json!({
                    "clock": clk,
                    "epoch": self.membership.epoch,
                    "active_members": self.membership.active_members.iter().copied().collect::<Vec<_>>(),
                }),
            }];
        }
        Vec::new()
    }

    /// Simulates local RAM loss when `DEAD` fault is injected (clears resources, deferred queue,
    /// and decision cache so no stale Wanted/Held/Deferred state survives crash) (#21/#27).
    pub fn simulate_crash_ram_loss(&mut self) {
        self.resources.clear();
        self.decision_cache.clear();
        self.membership.is_synced = false;
        self.membership.join_acks.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    fn all_four() -> [NodeId; 4] {
        [1, 2, 3, 4]
    }

    #[test]
    fn broadcast_uses_single_request_ts_across_all_peers() {
        let mut eng = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        let res = ResourceId::new(101, 5);
        let req_id = Uuid::new_v4();
        let (ts, actions) = eng.begin(res, req_id).unwrap();
        assert_eq!(ts, 1);
        assert_eq!(eng.clock.value(), 1);
        let reqs: Vec<_> = actions
            .iter()
            .filter_map(|a| match a {
                Action::SendRequest(r) => Some(r),
                _ => None,
            })
            .collect();
        assert_eq!(reqs.len(), 3);
        for r in reqs {
            assert_eq!(r.request_ts, 1);
            assert_eq!(r.clock, 1);
            assert_eq!(r.sender_id, 1);
            assert_ne!(r.receiver_id, 1);
        }
    }

    #[test]
    fn tie_break_prefers_lower_node_id_and_defers_higher() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        let mut n2 = RaEngine::new(2, "run-1".into(), FaultMode::StrictRa, all_four());

        let (_, a1) = n1.begin(res, Uuid::new_v4()).unwrap();
        let (_, a2) = n2.begin(res, Uuid::new_v4()).unwrap();

        let req_1_to_2 = a1
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 2 => Some(r),
                _ => None,
            })
            .unwrap();
        let req_2_to_1 = a2
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 1 => Some(r),
                _ => None,
            })
            .unwrap();

        // N2 receives (1,1) while holding (1,2) -> MUST reply immediately!
        let r2 = n2.on_request(&req_1_to_2).unwrap();
        assert!(r2.iter().any(|a| matches!(a, Action::SendReply { .. })));

        // N1 receives (1,2) while holding (1,1) -> MUST defer!
        let r1 = n1.on_request(&req_2_to_1).unwrap();
        assert!(!r1.iter().any(|a| matches!(a, Action::SendReply { .. })));
        assert!(r1.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::ReplyDeferred,
                ..
            }
        )));
    }

    #[test]
    fn duplicate_request_replays_exact_original_reply_and_reply_dedups_by_peer() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        let mut n2 = RaEngine::new(2, "run-1".into(), FaultMode::StrictRa, all_four());
        let req_id = Uuid::new_v4();
        let (_, acts) = n1.begin(res, req_id).unwrap();
        let req_1_to_2 = acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 2 => Some(r),
                _ => None,
            })
            .unwrap();

        let first = n2.on_request(&req_1_to_2).unwrap();
        let (rep1, is_rep1) = first
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, is_replay } => Some((reply, is_replay)),
                _ => None,
            })
            .unwrap();
        assert!(!is_rep1);
        let clock_after_first = n2.clock.value();

        // Duplicate retry with same message_id/request_id -> exact same RaReply, clock unchanged, is_replay=true!
        let second = n2.on_request(&req_1_to_2).unwrap();
        let (rep2, is_rep2) = second
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, is_replay } => Some((reply, is_replay)),
                _ => None,
            })
            .unwrap();
        assert!(is_rep2);
        assert_eq!(rep1, rep2);
        assert_eq!(n2.clock.value(), clock_after_first);

        // Sending rep1 twice to N1 only removes N2 once and second duplicate does NOT advance clock or emit ReplyReceived (#14)
        let r_first = n1.on_reply(&rep1).unwrap();
        assert_eq!(r_first.len(), 1);
        let clk_after_valid_reply = n1.clock.value();
        let r_dup = n1.on_reply(&rep2).unwrap();
        assert!(r_dup.is_empty());
        assert_eq!(n1.clock.value(), clk_after_valid_reply);

        let pending = &n1.resources[&res].active.as_ref().unwrap().pending;
        assert_eq!(pending.len(), 2);
        assert!(n1.try_enter(res, req_id).is_err());
    }

    #[test]
    fn independent_resources_enter_cs_concurrently() {
        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        let r_a = ResourceId::new(101, 1);
        let r_b = ResourceId::new(101, 2);
        let req_a = Uuid::new_v4();
        let (_, acts) = n1.begin(r_a, req_a).unwrap();
        // Deliver valid replies from peers 2, 3, 4 matching exact message_ids
        for a in acts {
            if let Action::SendRequest(r) = a {
                n1.on_reply(&RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: "run-1".into(),
                    epoch: 1,
                    message_id: Uuid::new_v4(),
                    in_reply_to: r.message_id,
                    msg_type: "REPLY".into(),
                    sender_id: r.receiver_id,
                    receiver_id: 1,
                    resource: r_a,
                    request_id: req_a,
                    request_ts: r.request_ts,
                    clock: 2,
                })
                .unwrap();
            }
        }
        n1.try_enter(r_a, req_a).unwrap();

        // Incoming REQUEST for r_b while N1 holds r_a -> MUST reply immediately!
        let in_b = RaRequest {
            version: 1,
            run_id: "run-1".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: r_b,
            request_id: Uuid::new_v4(),
            request_ts: 99,
            clock: 99,
        };
        let acts = n1.on_request(&in_b).unwrap();
        assert!(acts.iter().any(|a| matches!(a, Action::SendReply { .. })));
    }

    #[test]
    fn fd_lease_epoch_change_unblocks_and_rejoin_4_steps_syncs_clock() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-fd".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-fd".into(), FaultMode::FdLease, all_four());

        let req_id = Uuid::new_v4();
        let (_, acts) = n1.begin(res, req_id).unwrap();
        // Receive valid replies from 2, 3 only (4 is dead)
        for a in acts {
            if let Action::SendRequest(r) = a {
                if r.receiver_id == 2 || r.receiver_id == 3 {
                    n1.on_reply(&RaReply {
                        version: 1,
                        run_id: "run-fd".into(),
                        epoch: 1,
                        message_id: Uuid::new_v4(),
                        in_reply_to: r.message_id,
                        msg_type: "REPLY".into(),
                        sender_id: r.receiver_id,
                        receiver_id: 1,
                        resource: res,
                        request_id: req_id,
                        request_ts: r.request_ts,
                        clock: 5,
                    })
                    .unwrap();
                }
            }
        }
        assert!(n1.try_enter(res, req_id).is_err());

        // Epoch 2 excludes N4 (majority 3/4 = {1,2,3}) -> N1 immediately unblocks!
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        let evs = n1.apply_epoch_change(2, m2.clone(), m2, "N4 crashed");
        assert!(evs.iter().any(|a| matches!(a, Action::NotifyReady { .. })));
        assert!(n1.try_enter(res, req_id).is_ok());

        // Now test Dynamic Re-join: N4 restarts at clock 0, sends JOIN while N1 is WANTED on another seat
        let res2 = ResourceId::new(101, 6);
        n1.begin(res2, Uuid::new_v4()).unwrap();
        n4.begin_rejoin();
        assert!(!n4.membership.is_synced);
        assert_eq!(
            n4.begin(res2, Uuid::new_v4()).unwrap_err(),
            RaError::NotSynced
        );

        let (ack1, acts1) = n1.handle_peer_join(4).unwrap();
        // N1 MUST emit catch-up REQUEST for res2!
        assert!(acts1.iter().any(
            |a| matches!(a, Action::SendRequest(r) if r.receiver_id == 4 && r.resource == res2)
        ));
        // If catch-up REQUEST arrives at N4 BEFORE JOIN_ACK, N4 returns EpochAhead without caching (#06)!
        let catchup_req = acts1
            .iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            n4.on_request(&catchup_req).unwrap_err(),
            RaError::EpochAhead
        );
        assert!(n4.decision_cache.is_empty());

        // Simulate 2 ACKs from alive majority peers {1,2} -> N4 syncs clock & unlocks is_synced!
        n4.on_join_ack(&ack1);
        assert!(!n4.membership.is_synced); // 1 ACK is not enough (#13)
        let mut a2 = ack1.clone();
        a2.sender_id = 2;
        n4.on_join_ack(&a2);
        assert!(n4.membership.is_synced);
        assert!(n4.clock.value() > ack1.clock);
    }

    #[test]
    fn excluded_node_loses_majority_and_cannot_get_reply_or_enter_cs() {
        // Regression test for #01, #02, #04
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-1".into(), FaultMode::FdLease, all_four());

        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        n1.apply_epoch_change(2, m2.clone(), m2.clone(), "exclude N4");
        n4.apply_epoch_change(2, m2.clone(), m2, "exclude N4");

        // N4 must immediately lose is_synced & majority (#01)
        assert!(!n4.membership.is_synced);
        assert!(!n4.membership.has_majority(4));
        assert_eq!(
            n4.begin(res, Uuid::new_v4()).unwrap_err(),
            RaError::NotSynced
        );

        // Even if N4 crafts a REQUEST claiming epoch=2, N1 rejects with SendRejoinRequired (#02)
        let forged = RaRequest {
            version: 1,
            run_id: "run-1".into(),
            epoch: 2,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 4,
            receiver_id: 1,
            resource: res,
            request_id: Uuid::new_v4(),
            request_ts: 10,
            clock: 10,
        };
        let acts = n1.on_request(&forged).unwrap();
        assert!(acts
            .iter()
            .any(|a| matches!(a, Action::SendRejoinRequired { to: 4, .. })));
        assert!(!acts.iter().any(|a| matches!(a, Action::SendReply { .. })));

        // Minority epoch change (< 3 members) must be rejected (#04)
        let minority: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        let evs = n1.apply_epoch_change(3, minority.clone(), minority, "split 2-2");
        assert!(evs.is_empty());
        assert_eq!(n1.membership.epoch, 2);
    }

    #[test]
    fn apply_epoch_change_adds_rejoined_peer_to_pending_and_emits_catchup() {
        // Regression test for #03
        let res = ResourceId::new(101, 5);
        let mut n2 = RaEngine::new(2, "run-1".into(), FaultMode::FdLease, [1, 2, 3]);
        n2.membership.epoch = 2;

        let req_id = Uuid::new_v4();
        n2.begin(res, req_id).unwrap();
        assert_eq!(n2.resources[&res].active.as_ref().unwrap().pending.len(), 2);

        // N2 learns via Heartbeat that N4 rejoined at epoch 3 ({1,2,3,4})
        let m3: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        let acts = n2.apply_epoch_change(3, m3.clone(), m3, "N4 rejoined");
        assert!(n2.resources[&res]
            .active
            .as_ref()
            .unwrap()
            .pending
            .contains(&4));
        assert!(acts.iter().any(
            |a| matches!(a, Action::SendRequest(r) if r.receiver_id == 4 && r.epoch == 3 && r.request_id == req_id)
        ));
    }

    #[test]
    fn clock_overflow_and_ra_off_and_cancel_wanted_guards() {
        // Regression test for #15, #16, #17, #27
        let res = ResourceId::new(101, 5);
        let mut off = RaEngine::new(1, "run-off".into(), FaultMode::RaOff, all_four());
        assert_eq!(
            off.begin(res, Uuid::new_v4()).unwrap_err(),
            RaError::RaDisabled
        );

        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        // Oversized remote clock rejected as invalid envelope (#15/#16)
        let bad_req = RaRequest {
            version: 1,
            run_id: "run-1".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: res,
            request_id: Uuid::new_v4(),
            request_ts: MAX_LAMPORT_TS,
            clock: MAX_LAMPORT_TS,
        };
        assert!(matches!(
            n1.on_request(&bad_req),
            Err(RaError::InvalidEnvelope(_))
        ));

        // cancel_wanted flushes deferred replies and restores State::Released (#17)
        let req_id = Uuid::new_v4();
        n1.begin(res, req_id).unwrap();
        let lower_prio = RaRequest {
            version: 1,
            run_id: "run-1".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: res,
            request_id: Uuid::new_v4(),
            request_ts: 5,
            clock: 5,
        };
        n1.on_request(&lower_prio).unwrap();
        assert_eq!(n1.resources[&res].deferred.len(), 1);
        let cancel_acts = n1.cancel_wanted(res, req_id).unwrap();
        assert_eq!(n1.resources[&res].current_state(), State::Released);
        assert!(cancel_acts
            .iter()
            .any(|a| matches!(a, Action::SendReply { reply, .. } if reply.receiver_id == 2)));
    }

    /// Seeded deterministic 4-node in-memory oracle with message reordering & duplication!
    /// Asserts mutual exclusion invariant: max_concurrent_cs(resource) <= 1 at every step.
    #[test]
    fn in_memory_4_node_seeded_oracle_guarantees_mutual_exclusion() {
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "oracle-1".into(), FaultMode::StrictRa, all_four()),
                )
            })
            .collect();

        #[derive(Clone)]
        enum Wire {
            Req(RaRequest),
            Rep(RaReply),
        }

        let mut net: VecDeque<Wire> = VecDeque::new();
        let mut active_reqs: HashMap<(NodeId, ResourceId), Uuid> = HashMap::new();
        let mut in_cs: HashMap<ResourceId, HashSet<NodeId>> = HashMap::new();
        let mut completed = 0usize;

        let resources = [ResourceId::new(101, 5), ResourceId::new(101, 6)];
        for &res in &resources {
            for id in all_four() {
                let req_id = Uuid::new_v4();
                active_reqs.insert((id, res), req_id);
                let (_, actions) = nodes.get_mut(&id).unwrap().begin(res, req_id).unwrap();
                for a in actions {
                    if let Action::SendRequest(r) = a {
                        net.push_back(Wire::Req(r.clone()));
                        if r.sender_id % 2 == 0 {
                            net.push_back(Wire::Req(r));
                        }
                    }
                }
            }
        }

        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_rand = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut steps = 0usize;
        while (!net.is_empty() || !in_cs.values().all(|s| s.is_empty())) && steps < 5000 {
            steps += 1;

            let held_list: Vec<(ResourceId, NodeId)> = in_cs
                .iter()
                .flat_map(|(&r, set)| set.iter().map(move |&id| (r, id)))
                .collect();
            if !held_list.is_empty() && (net.is_empty() || next_rand() % 3 == 0) {
                let (r, id) = held_list[next_rand() % held_list.len()];
                let req_id = active_reqs[&(id, r)];
                let acts = nodes.get_mut(&id).unwrap().finish(r, req_id).unwrap();
                in_cs.get_mut(&r).unwrap().remove(&id);
                completed += 1;
                for a in acts {
                    if let Action::SendReply { reply, .. } = a {
                        net.push_back(Wire::Rep(reply));
                    }
                }
                continue;
            }

            if net.is_empty() {
                break;
            }
            let idx = next_rand() % net.len();
            let pkt = net.remove(idx).unwrap();
            match pkt {
                Wire::Req(r) => {
                    let acts = nodes
                        .get_mut(&r.receiver_id)
                        .unwrap()
                        .on_request(&r)
                        .unwrap();
                    for a in acts {
                        if let Action::SendReply { reply, .. } = a {
                            net.push_back(Wire::Rep(reply.clone()));
                            if next_rand() % 4 == 0 {
                                net.push_back(Wire::Rep(reply));
                            }
                        }
                    }
                }
                Wire::Rep(rep) => {
                    let acts = nodes
                        .get_mut(&rep.receiver_id)
                        .unwrap()
                        .on_reply(&rep)
                        .unwrap();
                    for a in acts {
                        if let Action::NotifyReady {
                            resource,
                            request_id,
                        } = a
                        {
                            let (_, _) = nodes
                                .get_mut(&rep.receiver_id)
                                .unwrap()
                                .try_enter(resource, request_id)
                                .unwrap();
                            let entry = in_cs.entry(resource).or_default();
                            entry.insert(rep.receiver_id);
                            assert!(
                                entry.len() <= 1,
                                "VIOLATION! Concurrent CS on {:?}: {:?}",
                                resource,
                                entry
                            );
                        }
                    }
                }
            }
        }

        assert_eq!(completed, 8);
    }

    #[test]
    fn fd_lease_crash_held_unblocks_all_surviving_waiters_without_hang() {
        let res = ResourceId::new(101, 5);
        let members = [1, 2, 3, 4];
        let mut nodes: HashMap<NodeId, RaEngine> = members
            .iter()
            .map(|&id| {
                (
                    id,
                    RaEngine::new(id, "demo-b".into(), FaultMode::FdLease, members),
                )
            })
            .collect();

        // 1. N2 enters HELD first in Epoch 1
        let req2 = Uuid::new_v4();
        let (_, acts2) = nodes.get_mut(&2).unwrap().begin(res, req2).unwrap();
        for a in acts2 {
            if let Action::SendRequest(r) = a {
                let rep_acts = nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap();
                for ra in rep_acts {
                    if let Action::SendReply { reply, .. } = ra {
                        nodes
                            .get_mut(&reply.receiver_id)
                            .unwrap()
                            .on_reply(&reply)
                            .unwrap();
                    }
                }
            }
        }
        nodes.get_mut(&2).unwrap().try_enter(res, req2).unwrap();
        assert_eq!(nodes[&2].resources[&res].current_state(), State::Held);

        // 2. While N2 is HELD, N1, N3, N4 all request the SAME seat in Epoch 1
        let mut req_ids = HashMap::new();
        let mut inflight_reqs = Vec::new();
        for &id in &[1u32, 3, 4] {
            let rid = Uuid::new_v4();
            req_ids.insert(id, rid);
            let (_, acts) = nodes.get_mut(&id).unwrap().begin(res, rid).unwrap();
            for a in acts {
                if let Action::SendRequest(r) = a {
                    inflight_reqs.push(r);
                }
            }
        }

        let mut delayed_ep1_reply_to_n3: Option<RaReply> = None;
        for r in &inflight_reqs {
            let acts = nodes
                .get_mut(&r.receiver_id)
                .unwrap()
                .on_request(r)
                .unwrap();
            for a in acts {
                if let Action::SendReply { reply, .. } = a {
                    if reply.sender_id == 4 && reply.receiver_id == 3 {
                        delayed_ep1_reply_to_n3 = Some(reply);
                    } else {
                        nodes
                            .get_mut(&reply.receiver_id)
                            .unwrap()
                            .on_reply(&reply)
                            .unwrap();
                    }
                }
            }
        }

        // 3. N2 CRASHES while HELD! Surviving majority {1, 3, 4} advance to Epoch 2.
        let new_members: BTreeSet<NodeId> = [1, 3, 4].into_iter().collect();
        let mut wire_reqs: VecDeque<RaRequest> = VecDeque::new();
        let mut wire_reps: VecDeque<RaReply> = VecDeque::new();
        let mut ready_queue: VecDeque<NodeId> = VecDeque::new();

        for &id in &[1u32, 3, 4] {
            let acts = nodes.get_mut(&id).unwrap().apply_epoch_change(
                2,
                new_members.clone(),
                new_members.clone(),
                "N2 crashed while HELD",
            );
            for a in acts {
                match a {
                    Action::SendRequest(r) => wire_reqs.push_back(r),
                    Action::NotifyReady { .. } => ready_queue.push_back(id),
                    _ => {}
                }
            }
        }

        if let Some(stale_rep) = delayed_ep1_reply_to_n3 {
            let acts = nodes.get_mut(&3).unwrap().on_reply(&stale_rep).unwrap();
            for a in acts {
                if let Action::NotifyReady { .. } = a {
                    ready_queue.push_back(3);
                }
            }
        }
        if let Some(stale_n3_to_n1) = inflight_reqs
            .iter()
            .find(|r| r.sender_id == 3 && r.receiver_id == 1)
        {
            let acts = nodes
                .get_mut(&1)
                .unwrap()
                .on_request(stale_n3_to_n1)
                .unwrap();
            assert!(
                !acts
                    .iter()
                    .any(|a| matches!(a, Action::SendRejoinRequired { .. })),
                "Active member N3 must NEVER be evicted by REJOIN_REQUIRED across epoch boundary!"
            );
        }

        // 4. Pump the Epoch-2 network & execute CS sequentially for ALL 3 surviving nodes!
        let mut completed_order = Vec::new();
        let mut guard = 0;
        while (!wire_reqs.is_empty() || !wire_reps.is_empty() || !ready_queue.is_empty())
            && guard < 100
        {
            guard += 1;
            while let Some(r) = wire_reqs.pop_front() {
                let acts = nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap();
                for a in acts {
                    assert!(!matches!(a, Action::SendRejoinRequired { .. }));
                    if let Action::SendReply { reply, .. } = a {
                        wire_reps.push_back(reply);
                    }
                }
            }
            while let Some(rep) = wire_reps.pop_front() {
                let acts = nodes
                    .get_mut(&rep.receiver_id)
                    .unwrap()
                    .on_reply(&rep)
                    .unwrap();
                for a in acts {
                    if let Action::NotifyReady { .. } = a {
                        ready_queue.push_back(rep.receiver_id);
                    }
                }
            }
            if let Some(winner) = ready_queue.pop_front() {
                if nodes[&winner].resources[&res].current_state() == State::Wanted {
                    let rid = req_ids[&winner];
                    nodes.get_mut(&winner).unwrap().try_enter(res, rid).unwrap();
                    let fin = nodes.get_mut(&winner).unwrap().finish(res, rid).unwrap();
                    completed_order.push(winner);
                    for a in fin {
                        if let Action::SendReply { reply, .. } = a {
                            wire_reps.push_back(reply);
                        }
                    }
                }
            }
        }

        assert_eq!(completed_order, vec![1, 3, 4]);
    }

    /// Seeded 4-node FD_LEASE oracle testing crash + epoch exclusion + Dynamic Re-join + contention (#78).
    #[test]
    fn in_memory_4_node_fd_lease_oracle_crash_and_rejoin_preserves_mutual_exclusion() {
        let res = ResourceId::new(101, 8);
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "oracle-fd".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        // Phase 1: N1, N2, N3 contend while N4 crashes and is excluded at Epoch 2
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        nodes.get_mut(&4).unwrap().simulate_crash_ram_loss();
        for &id in &[1u32, 2, 3] {
            nodes
                .get_mut(&id)
                .unwrap()
                .apply_epoch_change(2, m2.clone(), m2.clone(), "N4 dead");
        }

        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let (_, a1) = nodes.get_mut(&1).unwrap().begin(res, r1).unwrap();
        let (_, a2) = nodes.get_mut(&2).unwrap().begin(res, r2).unwrap();

        // Phase 2: Before N1/N2 finish, N4 revives and performs 4-step Dynamic Re-join!
        nodes.get_mut(&4).unwrap().begin_rejoin();
        let mut req_queue: VecDeque<RaRequest> = VecDeque::new();
        let mut rep_queue: VecDeque<RaReply> = VecDeque::new();
        for a in a1.into_iter().chain(a2) {
            if let Action::SendRequest(r) = a {
                req_queue.push_back(r);
            }
        }

        // Alive peers N1, N2 handle JOIN(4) -> deliver JOIN_ACK FIRST, then catch-up REQUESTs
        let mut join_acks = Vec::new();
        for &peer in &[1u32, 2] {
            let (ack, acts) = nodes.get_mut(&peer).unwrap().handle_peer_join(4).unwrap();
            join_acks.push(ack);
            for a in acts {
                if let Action::SendRequest(r) = a {
                    req_queue.push_back(r);
                }
            }
        }
        for ack in &join_acks {
            nodes.get_mut(&4).unwrap().on_join_ack(ack);
        }
        assert!(nodes[&4].membership.is_synced);

        // N3 learns epoch 3 via quorum heartbeat proof from N4 ({1,2,4})
        let voters3 = nodes[&4].membership.epoch_voters.clone();
        let members3 = nodes[&4].membership.active_members.clone();
        assert!(voters3.len() >= MAJORITY_QUORUM);
        nodes
            .get_mut(&3)
            .unwrap()
            .apply_epoch_change(3, members3, voters3, "hb sync");

        // Now N4 also contends on the SAME seat!
        let r4 = Uuid::new_v4();
        let (_, a4) = nodes.get_mut(&4).unwrap().begin(res, r4).unwrap();
        for a in a4 {
            if let Action::SendRequest(r) = a {
                req_queue.push_back(r);
            }
        }

        let req_map: HashMap<NodeId, Uuid> = [(1, r1), (2, r2), (4, r4)].into_iter().collect();
        let mut in_cs: HashSet<NodeId> = HashSet::new();
        let mut completed: Vec<NodeId> = Vec::new();
        let mut last_fencing: i64 = 0;

        for _ in 0..300 {
            if let Some(r) = req_queue.pop_front() {
                match nodes.get_mut(&r.receiver_id).unwrap().on_request(&r) {
                    Ok(acts) => {
                        for a in acts {
                            if let Action::SendReply { reply, .. } = a {
                                rep_queue.push_back(reply);
                            }
                        }
                    }
                    Err(RaError::EpochAhead) => req_queue.push_back(r),
                    Err(e) => panic!("unexpected error: {e:?}"),
                }
                continue;
            }
            if let Some(rep) = rep_queue.pop_front() {
                let acts = nodes
                    .get_mut(&rep.receiver_id)
                    .unwrap()
                    .on_reply(&rep)
                    .unwrap();
                for a in acts {
                    if let Action::NotifyReady {
                        resource,
                        request_id,
                    } = a
                    {
                        let (token, _) = nodes
                            .get_mut(&rep.receiver_id)
                            .unwrap()
                            .try_enter(resource, request_id)
                            .unwrap();
                        in_cs.insert(rep.receiver_id);
                        assert!(in_cs.len() <= 1, "FD_LEASE Mutual Exclusion violation!");
                        assert!(
                            token > last_fencing,
                            "Fencing token must strictly increase!"
                        );
                        last_fencing = token;
                    }
                }
                continue;
            }
            if let Some(&holder) = in_cs.iter().next() {
                let rid = req_map[&holder];
                let fin = nodes.get_mut(&holder).unwrap().finish(res, rid).unwrap();
                in_cs.remove(&holder);
                completed.push(holder);
                for a in fin {
                    if let Action::SendReply { reply, .. } = a {
                        rep_queue.push_back(reply);
                    }
                }
                continue;
            }
            break;
        }

        assert_eq!(completed.len(), 3);
        assert!(completed.contains(&1) && completed.contains(&2) && completed.contains(&4));
    }

    #[test]
    fn batch_ra_disjoint_groups_enter_concurrently_and_overlapping_groups_serialize() {
        let g1 = [ResourceId::new(101, 1), ResourceId::new(101, 2)]; // N1: {A01, A02}
        let g2 = [ResourceId::new(101, 2), ResourceId::new(101, 3)]; // N2: {A02, A03} (overlaps A02)
        let g3 = [ResourceId::new(101, 9), ResourceId::new(101, 10)]; // N3: {B01, B02} (disjoint!)

        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "batch-1".into(), FaultMode::StrictRa, all_four()),
                )
            })
            .collect();

        let id1 = Uuid::new_v4();
        let id2 = Uuid::new_v4();
        let id3 = Uuid::new_v4();
        let (_, a1) = nodes.get_mut(&1).unwrap().begin_batch(&g1, id1).unwrap();
        let (_, a2) = nodes.get_mut(&2).unwrap().begin_batch(&g2, id2).unwrap();
        let (_, a3) = nodes.get_mut(&3).unwrap().begin_batch(&g3, id3).unwrap();

        let mut reqs: VecDeque<RaRequest> = VecDeque::new();
        let mut reps: VecDeque<RaReply> = VecDeque::new();
        for a in a1.into_iter().chain(a2).chain(a3) {
            if let Action::SendRequest(r) = a {
                reqs.push_back(r);
            }
        }

        while let Some(r) = reqs.pop_front() {
            for a in nodes
                .get_mut(&r.receiver_id)
                .unwrap()
                .on_request(&r)
                .unwrap()
            {
                if let Action::SendReply { reply, .. } = a {
                    reps.push_back(reply);
                }
            }
        }
        while let Some(rep) = reps.pop_front() {
            nodes
                .get_mut(&rep.receiver_id)
                .unwrap()
                .on_reply(&rep)
                .unwrap();
        }

        // Disjoint N1 ({A01,A02}) AND N3 ({B01,B02}) MUST both enter CS concurrently!
        assert!(nodes.get_mut(&1).unwrap().try_enter_batch(&g1, id1).is_ok());
        assert!(nodes.get_mut(&3).unwrap().try_enter_batch(&g3, id3).is_ok());
        // Overlapping N2 ({A02,A03}) MUST be blocked while N1 holds A02!
        assert_eq!(
            nodes
                .get_mut(&2)
                .unwrap()
                .try_enter_batch(&g2, id2)
                .unwrap_err(),
            RaError::NotReadyToEnter
        );

        // Once N1 exits its batch, deferred REPLY for A02 unblocks N2 cleanly!
        let fin1 = nodes.get_mut(&1).unwrap().finish_batch(&g1, id1);
        for a in fin1 {
            if let Action::SendReply { reply, .. } = a {
                nodes
                    .get_mut(&reply.receiver_id)
                    .unwrap()
                    .on_reply(&reply)
                    .unwrap();
            }
        }
        assert!(nodes.get_mut(&2).unwrap().try_enter_batch(&g2, id2).is_ok());
    }

    #[test]
    fn strict_ra_hangs_forever_when_cs_holder_crashes_unlike_fd_lease() {
        let seat = ResourceId::new(101, 5);
        let mut strict_nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "strict-hang".into(), FaultMode::StrictRa, all_four()),
                )
            })
            .collect();

        // N2 enters CS (HELD) in STRICT_RA
        let req2 = Uuid::new_v4();
        let (_, acts2) = strict_nodes.get_mut(&2).unwrap().begin(seat, req2).unwrap();
        for a in acts2 {
            if let Action::SendRequest(r) = a {
                for ra in strict_nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap()
                {
                    if let Action::SendReply { reply, .. } = ra {
                        strict_nodes
                            .get_mut(&reply.receiver_id)
                            .unwrap()
                            .on_reply(&reply)
                            .unwrap();
                    }
                }
            }
        }
        strict_nodes
            .get_mut(&2)
            .unwrap()
            .try_enter(seat, req2)
            .unwrap();

        // N1 requests the same seat while N2 is HELD -> N2 defers N1, then N2 CRASHES!
        let req1 = Uuid::new_v4();
        let (_, acts1) = strict_nodes.get_mut(&1).unwrap().begin(seat, req1).unwrap();
        for a in acts1 {
            if let Action::SendRequest(r) = a {
                for ra in strict_nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap()
                {
                    if let Action::SendReply { reply, .. } = ra {
                        strict_nodes
                            .get_mut(&reply.receiver_id)
                            .unwrap()
                            .on_reply(&reply)
                            .unwrap();
                    }
                }
            }
        }
        strict_nodes.get_mut(&2).unwrap().simulate_crash_ram_loss();

        // STRICT_RA MUST stay permanently blocked (cannot change epoch, cannot enter CS with 2/3 replies!)
        let m2: BTreeSet<NodeId> = [1, 3, 4].into_iter().collect();
        assert!(strict_nodes
            .get_mut(&1)
            .unwrap()
            .apply_epoch_change(2, m2.clone(), m2, "ignored in STRICT_RA")
            .is_empty());
        assert_eq!(
            strict_nodes
                .get_mut(&1)
                .unwrap()
                .try_enter(seat, req1)
                .unwrap_err(),
            RaError::NotReadyToEnter
        );
        assert_eq!(
            strict_nodes
                .get_mut(&1)
                .unwrap()
                .handle_peer_join(2)
                .unwrap_err(),
            RaError::InvalidMode
        );
    }

    #[test]
    fn batch_ra_full_room_40_seats_succeeds_atomically() {
        let members: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        let mut nodes: std::collections::BTreeMap<NodeId, RaEngine> = (1..=4)
            .map(|id| {
                (
                    id,
                    RaEngine::new(
                        id,
                        "run-full40".into(),
                        FaultMode::StrictRa,
                        members.clone(),
                    ),
                )
            })
            .collect();

        let all_40: Vec<ResourceId> = (1..=40).map(|sid| ResourceId::new(101, sid)).collect();
        let req_id = Uuid::new_v4();
        let (ts, req_actions) = nodes
            .get_mut(&1)
            .unwrap()
            .begin_batch(&all_40, req_id)
            .unwrap();
        assert_eq!(req_actions.len(), 40 * 4); // 40 RequestCreated + 120 SendRequest

        for act in req_actions {
            if let Action::SendRequest(req) = act {
                assert_eq!(req.request_ts, ts);
                let reply_acts = nodes
                    .get_mut(&req.receiver_id)
                    .unwrap()
                    .on_request(&req)
                    .unwrap();
                for ra in reply_acts {
                    if let Action::SendReply { reply, .. } = ra {
                        nodes
                            .get_mut(&reply.receiver_id)
                            .unwrap()
                            .on_reply(&reply)
                            .unwrap();
                    }
                }
            }
        }

        let (token, enter_acts) = nodes
            .get_mut(&1)
            .unwrap()
            .try_enter_batch(&all_40, req_id)
            .unwrap();
        assert!(token > 0);
        assert_eq!(enter_acts.len(), 40);

        let fin_acts = nodes.get_mut(&1).unwrap().finish_batch(&all_40, req_id);
        assert_eq!(fin_acts.len(), 40);
        for res in &all_40 {
            assert_eq!(nodes[&1].resources[res].current_state(), State::Released);
        }
    }

    #[test]
    fn strict_ra_revived_after_crash_stays_unsynced_and_peers_stay_hung() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n2 = RaEngine::new(2, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n3 = RaEngine::new(3, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n4 = RaEngine::new(4, "run-strict-hang".into(), FaultMode::StrictRa, all_four());

        // N1 enters CS (HELD)
        let req1 = Uuid::new_v4();
        let (_, a1) = n1.begin(res, req1).unwrap();
        for act in a1 {
            if let Action::SendRequest(r) = act {
                let rep_acts = match r.receiver_id {
                    2 => n2.on_request(&r).unwrap(),
                    3 => n3.on_request(&r).unwrap(),
                    4 => n4.on_request(&r).unwrap(),
                    _ => unreachable!(),
                };
                for ra in rep_acts {
                    if let Action::SendReply { reply, .. } = ra {
                        n1.on_reply(&reply).unwrap();
                    }
                }
            }
        }
        n1.try_enter(res, req1).unwrap();

        // N2 requests the same seat -> N3 & N4 reply, N1 defers N2
        let req2 = Uuid::new_v4();
        let (_, a2) = n2.begin(res, req2).unwrap();
        let mut req_n2_to_n1 = None;
        for act in a2 {
            if let Action::SendRequest(r) = act {
                let rep_acts = match r.receiver_id {
                    1 => {
                        req_n2_to_n1 = Some(r.clone());
                        n1.on_request(&r).unwrap()
                    }
                    3 => n3.on_request(&r).unwrap(),
                    4 => n4.on_request(&r).unwrap(),
                    _ => unreachable!(),
                };
                for ra in rep_acts {
                    if let Action::SendReply { reply, .. } = ra {
                        n2.on_reply(&reply).unwrap();
                    }
                }
            }
        }
        assert_eq!(
            n2.try_enter(res, req2).unwrap_err(),
            RaError::NotReadyToEnter
        );

        // N1 crashes in CS (RAM wiped, is_synced = false)
        n1.simulate_crash_ram_loss();
        assert!(!n1.membership.is_synced);

        // Even after N1 comes back online in STRICT_RA (attempting rejoin without FD_LEASE),
        // N1 stays unsynced: it refuses to reply to N2's retried REQUEST and cannot begin new CS!
        assert_eq!(
            n1.on_request(req_n2_to_n1.as_ref().unwrap()).unwrap_err(),
            RaError::NotSynced
        );
        assert_eq!(
            n1.begin(res, Uuid::new_v4()).unwrap_err(),
            RaError::NotSynced
        );
        assert_eq!(
            n2.try_enter(res, req2).unwrap_err(),
            RaError::NotReadyToEnter
        );
    }
}

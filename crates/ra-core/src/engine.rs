use crate::clock::LamportClock;
use crate::membership::EpochState;
use crate::state::{
    Action, ActiveRequest, DecisionEntry, DecisionKey, DeferredRequest, ResourceState, State,
};
use serde_json::json;
use shared::{
    compute_fencing_token, EventKind, FaultMode, FdJoinAck, NodeId, RaReply, RaRequest, ResourceId,
    PROTOCOL_VERSION,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RaError {
    #[error("node is currently syncing (is_synced=false), cannot request CS")]
    NotSynced,
    #[error("partition minority: cannot request CS without quorum")]
    MinorityBlocked,
    #[error("resource already has an active local request")]
    ResourceBusy,
    #[error("cannot enter CS: state/request/pending check failed")]
    NotReadyToEnter,
    #[error("cannot exit CS: resource is not HELD by given request_id")]
    NotHeld,
    #[error("invalid envelope: {0}")]
    InvalidEnvelope(&'static str),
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

    /// Atomically ticks Lamport clock ONCE, transitions RELEASED -> WANTED,
    /// and emits identical (request_ts, clock=request_ts) REQUEST actions to all active peers.
    pub fn begin(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<(u64, Vec<Action>), RaError> {
        if !self.membership.is_synced {
            return Err(RaError::NotSynced);
        }
        if self.membership.mode == FaultMode::FdLease && !self.membership.has_majority() {
            return Err(RaError::MinorityBlocked);
        }

        let res = self.resources.entry(resource).or_default();
        if res.current_state() != State::Released {
            return Err(RaError::ResourceBusy);
        }

        // Single logical broadcast event: clock increments ONCE and is shared by all peers & retries.
        let request_ts = self.clock.tick();
        let epoch = self.membership.epoch;
        let peers = self.membership.other_active_peers(self.self_id);

        let mut pending = HashSet::with_capacity(peers.len());
        let mut message_ids = HashMap::with_capacity(peers.len());
        let mut actions = Vec::with_capacity(peers.len() + 2);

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

        for peer_id in peers {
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

        let ready_now = pending.is_empty();
        res.state = Some(State::Wanted);
        res.active = Some(ActiveRequest {
            id: request_id,
            ts: request_ts,
            epoch,
            message_ids,
            pending,
            received: HashSet::new(),
        });

        if ready_now {
            actions.push(Action::NotifyReady {
                resource,
                request_id,
            });
        }

        Ok((request_ts, actions))
    }

    /// Pure Ricart–Agrawala priority rule: smaller (request_ts, node_id) has higher priority.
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

    /// Processes an incoming RA REQUEST with epoch validation, DecisionCache replay,
    /// Lamport clock update, and `should_defer` evaluation.
    pub fn on_request(&mut self, req: &RaRequest) -> Result<Vec<Action>, RaError> {
        if req.run_id != self.run_id {
            return Err(RaError::InvalidEnvelope("run_id mismatch"));
        }
        if req.receiver_id != self.self_id || req.sender_id == self.self_id {
            return Err(RaError::InvalidEnvelope("sender/receiver mismatch"));
        }

        // False Positive Timeout / Stale Epoch defense in FD_LEASE
        if self.membership.mode == FaultMode::FdLease && req.epoch < self.membership.epoch {
            let clk = self.clock.value();
            let active_vec: Vec<NodeId> = self.membership.active_members.iter().copied().collect();
            return Ok(vec![
                Action::EmitEvent {
                    kind: EventKind::RejoinRequired,
                    resource: Some(req.resource),
                    request_id: Some(req.request_id),
                    peer_id: Some(req.sender_id),
                    message_id: Some(req.message_id),
                    clock: clk,
                    epoch: self.membership.epoch,
                    data: json!({ "stale_epoch": req.epoch, "current_epoch": self.membership.epoch }),
                },
                Action::SendRejoinRequired {
                    to: req.sender_id,
                    current_epoch: self.membership.epoch,
                    clock: clk,
                    active_members: active_vec,
                },
            ]);
        }

        let key = DecisionKey {
            run_id: req.run_id.clone(),
            sender_id: req.sender_id,
            request_id: req.request_id,
            resource: req.resource,
        };

        // DecisionCache: exact replay for duplicate retries without re-evaluating or creating a new message_id
        if let Some(entry) = self.decision_cache.get(&key) {
            return match entry {
                DecisionEntry::Granted(saved_reply) => {
                    Ok(vec![Action::SendReply(saved_reply.clone())])
                }
                DecisionEntry::Deferred(_) => Ok(Vec::new()),
            };
        }

        let clk_after_recv = self.clock.on_receive(req.clock);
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

        if self.should_defer(req.resource, req.request_ts, req.sender_id) {
            let def = DeferredRequest {
                sender: req.sender_id,
                request_id: req.request_id,
                request_ts: req.request_ts,
                message_id: req.message_id,
                epoch: self.membership.epoch,
            };
            self.resources
                .entry(req.resource)
                .or_default()
                .deferred
                .insert(req.request_id, def.clone());
            self.decision_cache
                .insert(key, DecisionEntry::Deferred(def));
            actions.push(Action::EmitEvent {
                kind: EventKind::ReplyDeferred,
                resource: Some(req.resource),
                request_id: Some(req.request_id),
                peer_id: Some(req.sender_id),
                message_id: Some(req.message_id),
                clock: clk_after_recv,
                epoch: self.membership.epoch,
                data: json!({ "request_ts": req.request_ts }),
            });
        } else {
            let reply_clock = self.clock.tick();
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
                clock: reply_clock,
            };
            self.decision_cache
                .insert(key, DecisionEntry::Granted(reply.clone()));
            actions.push(Action::SendReply(reply));
        }

        Ok(actions)
    }

    /// Processes an incoming RA REPLY; deduplicates strictly by sender NodeId in `HashSet`.
    pub fn on_reply(&mut self, reply: &RaReply) -> Result<Vec<Action>, RaError> {
        if reply.run_id != self.run_id {
            return Err(RaError::InvalidEnvelope("run_id mismatch"));
        }
        if reply.receiver_id != self.self_id || reply.sender_id == self.self_id {
            return Err(RaError::InvalidEnvelope("sender/receiver mismatch"));
        }

        let clk = self.clock.on_receive(reply.clock);
        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::ReplyReceived,
            resource: Some(reply.resource),
            request_id: Some(reply.request_id),
            peer_id: Some(reply.sender_id),
            message_id: Some(reply.message_id),
            clock: clk,
            epoch: self.membership.epoch,
            data: json!({ "in_reply_to": reply.in_reply_to, "reply_epoch": reply.epoch }),
        }];

        let Some(res) = self.resources.get_mut(&reply.resource) else {
            return Ok(actions);
        };
        if res.current_state() != State::Wanted {
            return Ok(actions);
        }
        let Some(active) = res.active.as_mut() else {
            return Ok(actions);
        };
        if active.id != reply.request_id {
            return Ok(actions);
        }
        if self.membership.mode == FaultMode::FdLease && reply.epoch < active.epoch {
            return Ok(actions);
        }

        if active.pending.remove(&reply.sender_id) {
            active.received.insert(reply.sender_id);
            if active.pending.is_empty() {
                actions.push(Action::NotifyReady {
                    resource: reply.resource,
                    request_id: active.id,
                });
            }
        }

        Ok(actions)
    }

    /// Transitions WANTED -> HELD strictly when `pending` is empty.
    /// Returns `(fencing_token, actions)`.
    pub fn try_enter(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<(i64, Vec<Action>), RaError> {
        let Some(res) = self.resources.get_mut(&resource) else {
            return Err(RaError::NotReadyToEnter);
        };
        if res.current_state() != State::Wanted {
            return Err(RaError::NotReadyToEnter);
        }
        let Some(active) = &res.active else {
            return Err(RaError::NotReadyToEnter);
        };
        if active.id != request_id || !active.pending.is_empty() {
            return Err(RaError::NotReadyToEnter);
        }

        let epoch = self.membership.epoch;
        let ts = active.ts;
        let fencing_token = compute_fencing_token(epoch, ts, self.self_id);
        let clk = self.clock.tick();
        res.state = Some(State::Held);

        Ok((
            fencing_token,
            vec![Action::EmitEvent {
                kind: EventKind::EnterCs,
                resource: Some(resource),
                request_id: Some(request_id),
                peer_id: None,
                message_id: None,
                clock: clk,
                epoch,
                data: json!({ "fencing_token": fencing_token, "request_ts": ts }),
            }],
        ))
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
        let mut actions = vec![Action::EmitEvent {
            kind: exit_kind,
            resource: Some(resource),
            request_id: Some(request_id),
            peer_id: None,
            message_id: None,
            clock: exit_clk,
            epoch,
            data: json!({ "deferred_count": deferred_list.len() }),
        }];

        for def in deferred_list {
            if self.membership.mode == FaultMode::FdLease
                && !self.membership.active_members.contains(&def.sender)
            {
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
                clock: reply_clock,
            };
            let key = DecisionKey {
                run_id: self.run_id.clone(),
                sender_id: def.sender,
                request_id: def.request_id,
                resource,
            };
            self.decision_cache
                .insert(key, DecisionEntry::Granted(reply.clone()));
            actions.push(Action::SendReply(reply));
        }

        Ok(actions)
    }

    /// FD_LEASE Majority Epoch View Change: updates `active_members`, removes excluded peers
    /// from pending sets, and wakes any WANTED requests that now satisfy the new epoch quorum.
    pub fn apply_epoch_change(
        &mut self,
        new_epoch: u64,
        new_members: BTreeSet<NodeId>,
        reason: &str,
    ) -> Vec<Action> {
        if self.membership.mode != FaultMode::FdLease || new_epoch <= self.membership.epoch {
            return Vec::new();
        }
        self.membership.epoch = new_epoch;
        self.membership.active_members = new_members.clone();

        let clk = self.clock.tick();
        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::EpochChanged,
            resource: None,
            request_id: None,
            peer_id: None,
            message_id: None,
            clock: clk,
            epoch: new_epoch,
            data: json!({
                "active_members": new_members.iter().copied().collect::<Vec<_>>(),
                "reason": reason,
            }),
        }];

        for (resource, res) in &mut self.resources {
            if res.current_state() == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    active.pending.retain(|peer| new_members.contains(peer));
                    active.epoch = new_epoch;
                    if active.pending.is_empty() && self.membership.has_majority() {
                        actions.push(Action::NotifyReady {
                            resource: *resource,
                            request_id: active.id,
                        });
                    }
                }
            }
            res.deferred.retain(|_, d| new_members.contains(&d.sender));
        }

        actions
    }

    /// Dynamic Re-join Step 1: isolate reviving node (`is_synced = false`, clear RAM state).
    pub fn begin_rejoin(&mut self) -> Vec<Action> {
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

    /// Dynamic Re-join Step 2 (on alive peers): adds joining node, bumps epoch,
    /// and returns catch-up REQUESTs for any locally WANTED resources so joining node cannot cut in line.
    pub fn handle_peer_join(&mut self, joining_node: NodeId) -> (FdJoinAck, Vec<Action>) {
        if !self.membership.active_members.contains(&joining_node) {
            self.membership.active_members.insert(joining_node);
            self.membership.epoch += 1;
        }
        let epoch = self.membership.epoch;
        let clk = self.clock.tick();
        let active_vec: Vec<NodeId> = self.membership.active_members.iter().copied().collect();

        let mut actions = vec![Action::EmitEvent {
            kind: EventKind::EpochChanged,
            resource: None,
            request_id: None,
            peer_id: Some(joining_node),
            message_id: None,
            clock: clk,
            epoch,
            data: json!({ "rejoined_node": joining_node, "active_members": active_vec }),
        }];

        // Send catch-up REQUEST for every resource currently WANTED so the revived node respects our priority!
        for (resource, res) in &mut self.resources {
            if res.current_state() == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    if !active.received.contains(&joining_node)
                        && !active.pending.contains(&joining_node)
                    {
                        let msg_id = Uuid::new_v4();
                        active.pending.insert(joining_node);
                        active.message_ids.insert(joining_node, msg_id);
                        actions.push(Action::SendRequest(RaRequest {
                            version: PROTOCOL_VERSION,
                            run_id: self.run_id.clone(),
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

        let ack = FdJoinAck {
            run_id: self.run_id.clone(),
            sender_id: self.self_id,
            receiver_id: joining_node,
            epoch,
            clock: clk,
            active_members: active_vec,
        };
        (ack, actions)
    }

    /// Dynamic Re-join Step 3 (on reviving node): syncs Lamport clock, epoch, active_members,
    /// and unlocks `is_synced = true` only after receiving majority JOIN_ACKs.
    pub fn on_join_ack(&mut self, ack: &FdJoinAck) -> Vec<Action> {
        if ack.run_id != self.run_id || ack.receiver_id != self.self_id {
            return Vec::new();
        }
        let clk = self.clock.on_receive(ack.clock);
        if ack.epoch >= self.membership.epoch {
            self.membership.epoch = ack.epoch;
            let mut merged: BTreeSet<NodeId> = ack.active_members.iter().copied().collect();
            merged.insert(self.self_id);
            self.membership.active_members = merged;
        }
        self.membership.join_acks.insert(ack.sender_id);

        let needed = self
            .membership
            .quorum_size()
            .min(self.membership.active_members.len().saturating_sub(1));
        if !self.membership.is_synced && self.membership.join_acks.len() >= needed.max(1) {
            self.membership.is_synced = true;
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

    /// Simulates local RAM loss when `DEAD` fault is injected (clears deferred queue).
    pub fn simulate_crash_ram_loss(&mut self) {
        for res in self.resources.values_mut() {
            res.deferred.clear();
        }
        self.membership.is_synced = false;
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
        assert!(r2.iter().any(|a| matches!(a, Action::SendReply(_))));

        // N1 receives (1,2) while holding (1,1) -> MUST defer!
        let r1 = n1.on_request(&req_2_to_1).unwrap();
        assert!(!r1.iter().any(|a| matches!(a, Action::SendReply(_))));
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
        let rep1 = first
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply(r) => Some(r),
                _ => None,
            })
            .unwrap();
        let clock_after_first = n2.clock.value();

        // Duplicate retry with same message_id/request_id -> exact same RaReply, clock unchanged!
        let second = n2.on_request(&req_1_to_2).unwrap();
        let rep2 = second
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply(r) => Some(r),
                _ => None,
            })
            .unwrap();
        assert_eq!(rep1, rep2);
        assert_eq!(n2.clock.value(), clock_after_first);

        // Sending rep1 twice to N1 only removes N2 once (still 2 pending)
        n1.on_reply(&rep1).unwrap();
        n1.on_reply(&rep2).unwrap();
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
        let (_, _) = n1.begin(r_a, req_a).unwrap();
        // Force N1 into HELD on r_a
        n1.resources
            .get_mut(&r_a)
            .unwrap()
            .active
            .as_mut()
            .unwrap()
            .pending
            .clear();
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
        assert!(acts.iter().any(|a| matches!(a, Action::SendReply(_))));
    }

    #[test]
    fn fd_lease_epoch_change_unblocks_and_rejoin_4_steps_syncs_clock() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-fd".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-fd".into(), FaultMode::FdLease, all_four());

        let req_id = Uuid::new_v4();
        n1.begin(res, req_id).unwrap();
        // Receive replies from 2, 3 only (4 is dead)
        for p in [2u32, 3] {
            n1.on_reply(&RaReply {
                version: 1,
                run_id: "run-fd".into(),
                epoch: 1,
                message_id: Uuid::new_v4(),
                in_reply_to: Uuid::new_v4(),
                msg_type: "REPLY".into(),
                sender_id: p,
                receiver_id: 1,
                resource: res,
                request_id: req_id,
                clock: 5,
            })
            .unwrap();
        }
        assert!(n1.try_enter(res, req_id).is_err());

        // Epoch 2 excludes N4 (majority 3/4 = {1,2,3}) -> N1 immediately unblocks!
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        let evs = n1.apply_epoch_change(2, m2, "N4 crashed");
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

        let (ack1, acts1) = n1.handle_peer_join(4);
        // N1 MUST emit catch-up REQUEST for res2!
        assert!(acts1.iter().any(
            |a| matches!(a, Action::SendRequest(r) if r.receiver_id == 4 && r.resource == res2)
        ));
        // Simulate 3 ACKs from majority {1,2,3} -> N4 syncs clock & unlocks is_synced!
        n4.on_join_ack(&ack1);
        for p in [2u32, 3] {
            let mut a = ack1.clone();
            a.sender_id = p;
            n4.on_join_ack(&a);
        }
        assert!(n4.membership.is_synced);
        assert!(n4.clock.value() > ack1.clock);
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
        // All 4 nodes contend on seat 5 AND seat 6 simultaneously!
        for &res in &resources {
            for id in all_four() {
                let req_id = Uuid::new_v4();
                active_reqs.insert((id, res), req_id);
                let (_, actions) = nodes.get_mut(&id).unwrap().begin(res, req_id).unwrap();
                for a in actions {
                    if let Action::SendRequest(r) = a {
                        net.push_back(Wire::Req(r.clone()));
                        // Inject duplicate packet to prove DecisionCache + HashSet safety!
                        if r.sender_id % 2 == 0 {
                            net.push_back(Wire::Req(r));
                        }
                    }
                }
            }
        }

        // Deterministic LCG RNG for reproducible packet reordering
        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_rand = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let mut steps = 0usize;
        while (!net.is_empty() || !in_cs.values().all(|s| s.is_empty())) && steps < 5000 {
            steps += 1;

            // Randomly exit someone currently in CS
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
                    if let Action::SendReply(rep) = a {
                        net.push_back(Wire::Rep(rep));
                    }
                }
                continue;
            }

            if net.is_empty() {
                break;
            }
            // Pick a random packet from the network queue (simulates arbitrary LAN reordering!)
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
                        if let Action::SendReply(rep) = a {
                            net.push_back(Wire::Rep(rep.clone()));
                            if next_rand() % 4 == 0 {
                                net.push_back(Wire::Rep(rep)); // duplicate REPLY!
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
                            // MUTUAL EXCLUSION ORACLE INVARIANT:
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

        // All 8 bookings (4 nodes × 2 resources) MUST complete without deadlock or overlap!
        assert_eq!(completed, 8);
    }
}

use crate::clock::LamportClock;
use crate::membership::EpochState;
use crate::state::{
    Action, ActiveRequest, DecisionEntry, DecisionKey, DeferredRequest, EnterCsBatchResult,
    ResourceState, State,
};
use serde_json::json;
use shared::{
    is_valid_node_id, try_compute_fencing_token, EventKind, FaultMode, FdJoinAck, NodeId, RaReply,
    RaRequest, ResourceId, MAJORITY_QUORUM, MAX_FENCING_EPOCH, MAX_LAMPORT_TS, PROTOCOL_VERSION,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use thiserror::Error;
use uuid::Uuid;

/// Bounded FIFO capacity for `DecisionEntry::Granted` entries in `decision_cache`.
/// `DecisionEntry::Deferred` entries are NEVER evicted while a peer awaits a deferred REPLY.
pub const MAX_GRANTED_DECISION_CACHE: usize = 2000;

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
    #[error("joining node is not in active_members; run 2-phase join consensus first")]
    MemberNotInActiveEpoch,
    #[error("operation requires FD_LEASE mode")]
    InvalidMode,
    #[error("lamport clock or epoch overflow beyond fencing token bounds")]
    ClockOverflow,
    #[error("invalid envelope: {0}")]
    InvalidEnvelope(&'static str),
}

fn can_enter_cs(self_id: NodeId, membership: &EpochState, active: &ActiveRequest) -> bool {
    if membership.mode == FaultMode::RaOff || !membership.is_synced {
        return false;
    }
    if !membership.active_members.contains(&self_id) {
        return false;
    }
    match membership.mode {
        FaultMode::RaOff => return false,
        FaultMode::StrictRa => {
            if membership.active_members.len() < 2 {
                return false;
            }
        }
        FaultMode::FdLease => {
            if !membership.has_majority(self_id) {
                return false;
            }
        }
    }
    if !active.pending.is_empty() {
        return false;
    }
    let expected_peers = membership.other_active_peers(self_id);
    let min_peers = match membership.mode {
        FaultMode::StrictRa => 1,
        FaultMode::FdLease => MAJORITY_QUORUM - 1,
        FaultMode::RaOff => return false,
    };
    if expected_peers.len() < min_peers {
        return false;
    }
    expected_peers.iter().all(|p| active.received.contains(p))
}

/// Pure, I/O-free Ricart-Agrawala state machine supporting both `STRICT_RA` and `FD_LEASE`.
pub struct RaEngine {
    self_id: NodeId,
    run_id: String,
    clock: LamportClock,
    membership: EpochState,
    resources: HashMap<ResourceId, ResourceState>,
    decision_cache: HashMap<DecisionKey, DecisionEntry>,
    granted_decision_order: VecDeque<DecisionKey>,
    /// Secondary bounded FIFO cache for rotated catch-up `message_id`s (when a fast crash-restart
    /// catch-up REQUEST races with an older in-flight REQUEST for the same `DecisionKey`).
    catchup_granted_replies: HashMap<(DecisionKey, Uuid), RaReply>,
    catchup_granted_order: VecDeque<(DecisionKey, Uuid)>,
    /// Minimum epoch from which each rejoined peer's messages are valid (prevents stale-epoch
    /// pre-crash zombie REQUEST/REPLY replay after a node rejoins in a higher epoch).
    member_joined_epoch: BTreeMap<NodeId, u64>,
    /// Peers added in the most recent `apply_epoch_change` whose catch-up `message_id` has not
    /// yet been handed off to `handle_peer_join`.
    freshly_added_peers: BTreeSet<NodeId>,
    /// Last observed `rejoin_nonce` per peer so retried `JOIN` preserves `message_id` while a
    /// brand-new fast crash-restart invalidates pre-crash `REPLY`s and mints a fresh `message_id`.
    last_peer_rejoin_nonce: BTreeMap<NodeId, Uuid>,
    /// Paxos-style 2-phase vote promise: at most one `(proposed_epoch, proposed_members)` per epoch.
    voted_epoch_proposal: Option<(u64, BTreeSet<NodeId>)>,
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
            granted_decision_order: VecDeque::new(),
            catchup_granted_replies: HashMap::new(),
            catchup_granted_order: VecDeque::new(),
            member_joined_epoch: BTreeMap::new(),
            freshly_added_peers: BTreeSet::new(),
            last_peer_rejoin_nonce: BTreeMap::new(),
            voted_epoch_proposal: None,
        }
    }

    pub fn self_id(&self) -> NodeId {
        self.self_id
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn clock(&self) -> u64 {
        self.clock.value()
    }

    pub fn membership(&self) -> &EpochState {
        &self.membership
    }

    pub fn resources(&self) -> &HashMap<ResourceId, ResourceState> {
        &self.resources
    }

    pub fn resource(&self, resource: &ResourceId) -> Option<&ResourceState> {
        self.resources.get(resource)
    }

    pub fn decision_cache_len(&self) -> usize {
        self.decision_cache.len()
    }

    pub fn voted_epoch_proposal(&self) -> Option<(u64, &BTreeSet<NodeId>)> {
        self.voted_epoch_proposal
            .as_ref()
            .map(|(ep, members)| (*ep, members))
    }

    /// Returns all currently `HELD` resources in deterministic ascending order.
    pub fn held_resources(&self) -> Vec<ResourceId> {
        let mut held: Vec<ResourceId> = self
            .resources
            .iter()
            .filter(|(_, rs)| rs.state == State::Held)
            .map(|(&res, _)| res)
            .collect();
        held.sort_unstable();
        held
    }

    /// Verifies that this node is synced, holds quorum (in `FD_LEASE`), and currently holds
    /// `State::Held` with matching `request_id` on EVERY resource in `resources`.
    pub fn is_holding_all(&self, resources: &[ResourceId], request_id: Uuid) -> bool {
        if resources.is_empty()
            || self.membership.mode == FaultMode::RaOff
            || !self.membership.is_synced
            || !self.membership.active_members.contains(&self.self_id)
        {
            return false;
        }
        if self.membership.mode == FaultMode::FdLease && !self.membership.has_majority(self.self_id)
        {
            return false;
        }
        resources.iter().all(|res| {
            self.resources.get(res).is_some_and(|rs| {
                rs.state == State::Held && rs.active.as_ref().is_some_and(|a| a.id == request_id)
            })
        })
    }

    /// Resets the entire RA engine for a new coordinated session (`run_id`).
    pub fn reset_session(
        &mut self,
        self_id: NodeId,
        new_run_id: String,
        mode: FaultMode,
        members: impl IntoIterator<Item = NodeId>,
    ) {
        self.self_id = self_id;
        self.run_id = new_run_id;
        self.clock.reset();
        self.membership = EpochState::new(mode, members);
        self.resources.clear();
        self.decision_cache.clear();
        self.granted_decision_order.clear();
        self.catchup_granted_replies.clear();
        self.catchup_granted_order.clear();
        self.member_joined_epoch.clear();
        self.freshly_added_peers.clear();
        self.last_peer_rejoin_nonce.clear();
        self.voted_epoch_proposal = None;
    }

    /// Updates bootstrap peer membership (e.g., during initial LAN cluster discovery).
    /// Refuses to overwrite live `FD_LEASE` membership once epoch > 1 or requests are active
    /// (live `FD_LEASE` membership changes must go through 2-phase consensus + Dynamic Re-join).
    pub fn set_bootstrap_members(
        &mut self,
        self_id: NodeId,
        members: impl IntoIterator<Item = NodeId>,
        mode: FaultMode,
    ) -> Result<(), RaError> {
        if !is_valid_node_id(self_id) {
            return Err(RaError::InvalidEnvelope("invalid self_id"));
        }
        if self.membership.mode == FaultMode::FdLease
            && mode == FaultMode::FdLease
            && (self.membership.epoch > 1 || !self.resources.is_empty())
        {
            return Err(RaError::InvalidMode);
        }
        let valid_members: BTreeSet<NodeId> = members
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        self.self_id = self_id;
        self.membership.mode = mode;
        self.membership.active_members = valid_members.clone();
        self.membership.epoch_voters = valid_members;
        if mode != FaultMode::FdLease {
            self.voted_epoch_proposal = None;
        }
        Ok(())
    }

    /// Switches `FaultMode` (e.g., `TEST_MODE` preparation).
    pub fn set_fault_mode(&mut self, mode: FaultMode) {
        self.membership.mode = mode;
        if mode != FaultMode::FdLease {
            self.voted_epoch_proposal = None;
        }
    }

    /// Expands the quorum voter proof for the current `epoch` when learning additional valid
    /// voters from a same-epoch peer Heartbeat.
    pub fn merge_same_epoch_voters(&mut self, epoch: u64, voters: BTreeSet<NodeId>) {
        if self.membership.mode != FaultMode::FdLease || epoch != self.membership.epoch {
            return;
        }
        let valid_voters: BTreeSet<NodeId> = voters
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        if valid_voters.len() >= MAJORITY_QUORUM
            && valid_voters.len() > self.membership.epoch_voters.len()
        {
            self.membership.epoch_voters = valid_voters;
        }
    }

    /// Paxos-style 2-phase epoch vote promise (`FD_LEASE`).
    /// Guarantees a node votes for at most ONE `proposed_members` view for `proposed_epoch`
    /// (`epoch + 1`), preventing split-brain dual commits when two proposers race.
    pub fn record_epoch_vote(
        &mut self,
        proposed_epoch: u64,
        proposed_members: &BTreeSet<NodeId>,
    ) -> bool {
        if self.membership.mode != FaultMode::FdLease
            || !self.membership.is_synced
            || !self.membership.has_majority(self.self_id)
        {
            return false;
        }
        if proposed_epoch != self.membership.epoch.saturating_add(1)
            || proposed_epoch > MAX_FENCING_EPOCH
        {
            return false;
        }
        if proposed_members.len() < MAJORITY_QUORUM
            || !proposed_members.contains(&self.self_id)
            || !proposed_members.iter().all(|&id| is_valid_node_id(id))
        {
            return false;
        }
        if let Some((promised_epoch, ref promised_members)) = self.voted_epoch_proposal {
            if promised_epoch == proposed_epoch {
                return promised_members == proposed_members;
            }
            if promised_epoch > proposed_epoch {
                return false;
            }
        }
        self.voted_epoch_proposal = Some((proposed_epoch, proposed_members.clone()));
        true
    }

    fn cache_granted_decision(&mut self, key: DecisionKey, reply: RaReply) {
        let prev = self
            .decision_cache
            .insert(key.clone(), DecisionEntry::Granted(reply));
        if !matches!(prev, Some(DecisionEntry::Granted(_))) {
            self.granted_decision_order.push_back(key);
        }
        while self.granted_decision_order.len() > MAX_GRANTED_DECISION_CACHE {
            if let Some(old_key) = self.granted_decision_order.pop_front() {
                if matches!(
                    self.decision_cache.get(&old_key),
                    Some(DecisionEntry::Granted(_))
                ) {
                    self.decision_cache.remove(&old_key);
                }
            }
        }
    }

    fn cache_catchup_granted_reply(&mut self, key: DecisionKey, in_reply_to: Uuid, reply: RaReply) {
        let ck = (key, in_reply_to);
        if self
            .catchup_granted_replies
            .insert(ck.clone(), reply)
            .is_none()
        {
            self.catchup_granted_order.push_back(ck);
        }
        while self.catchup_granted_order.len() > MAX_GRANTED_DECISION_CACHE {
            if let Some(old_ck) = self.catchup_granted_order.pop_front() {
                self.catchup_granted_replies.remove(&old_ck);
            }
        }
    }

    /// Atomically ticks Lamport clock ONCE, transitions `RELEASED -> WANTED`,
    /// and emits identical `(request_ts, clock=request_ts)` REQUEST actions to all active peers.
    pub fn begin(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<(u64, Vec<Action>), RaError> {
        self.begin_batch(&[resource], request_id)
    }

    /// Atomic multi-seat RA request:
    /// - Uses ONE single Lamport timestamp `(request_ts, self_id)` across all seats in the group
    ///   so overlapping groups obey strict global total order with ZERO deadlock.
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

        // Check ALL resources in the group are currently RELEASED before mutating anything.
        for &resource in &sorted_res {
            if let Some(res) = self.resources.get(&resource) {
                if res.state != State::Released {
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
            res.state = State::Wanted;
            res.active = Some(ActiveRequest {
                id: request_id,
                ts: request_ts,
                origin_epoch: epoch,
                message_ids,
                pending,
                received: HashSet::new(),
                contention_detected: false,
            });
        }

        Ok((request_ts, actions))
    }

    /// Pure Ricart-Agrawala priority rule: smaller `(request_ts, node_id)` has higher priority.
    pub fn should_defer(&self, resource: ResourceId, in_ts: u64, in_sender: NodeId) -> bool {
        let Some(res) = self.resources.get(&resource) else {
            return false;
        };
        match res.state {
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
    /// DecisionCache exact replay, atomic Lamport clock headroom check, and `should_defer`.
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
        if req.clock > MAX_LAMPORT_TS || req.epoch == 0 || req.epoch > MAX_FENCING_EPOCH {
            return Err(RaError::InvalidEnvelope("clock or epoch out of bounds"));
        }

        if self.membership.mode == FaultMode::StrictRa {
            if !self.membership.is_synced {
                return Err(RaError::NotSynced);
            }
            if !self.membership.active_members.contains(&self.self_id)
                || !self.membership.active_members.contains(&req.sender_id)
                || req.epoch != self.membership.epoch
            {
                return Err(RaError::InvalidEnvelope(
                    "strict_ra membership or epoch mismatch",
                ));
            }
        }

        if self.membership.mode == FaultMode::FdLease {
            if !self.membership.is_synced || req.epoch > self.membership.epoch {
                return Err(RaError::EpochAhead);
            }
            if !self.membership.has_majority(self.self_id) {
                return Err(RaError::MinorityBlocked);
            }
            let min_epoch = self
                .member_joined_epoch
                .get(&req.sender_id)
                .copied()
                .unwrap_or(1);
            if !self.membership.active_members.contains(&req.sender_id) || req.epoch < min_epoch {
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
                            "min_member_epoch": min_epoch,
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

        // DecisionCache: replay exact original RaReply unchanged (preserving message_id, clock, epoch).
        // If a fast crash-restart rotated `req.message_id` and raced with an older in-flight REQUEST
        // for the same `DecisionKey`, handle the distinct `message_id` safely without deadlock.
        if let Some(entry) = self.decision_cache.get(&key) {
            match entry {
                DecisionEntry::Granted(saved_reply) => {
                    if saved_reply.in_reply_to == req.message_id {
                        return Ok(vec![Action::SendReply {
                            reply: saved_reply.clone(),
                            is_replay: true,
                        }]);
                    }
                    if let Some(cached_catchup) = self
                        .catchup_granted_replies
                        .get(&(key.clone(), req.message_id))
                    {
                        return Ok(vec![Action::SendReply {
                            reply: cached_catchup.clone(),
                            is_replay: true,
                        }]);
                    }
                    if self
                        .resources
                        .get(&req.resource)
                        .and_then(|r| r.deferred.get(&(req.sender_id, req.request_id)))
                        .is_some_and(|d| {
                            d.message_id == req.message_id
                                || d.extra_message_ids.contains(&req.message_id)
                        })
                    {
                        return Ok(Vec::new());
                    }
                    let defer_catchup =
                        self.should_defer(req.resource, req.request_ts, req.sender_id);
                    let extra_ticks = if defer_catchup { 0 } else { 1 };
                    self.clock
                        .check_receive_headroom(req.clock, extra_ticks)
                        .map_err(|_| RaError::ClockOverflow)?;
                    let _clk_after_recv = self
                        .clock
                        .try_on_receive(req.clock)
                        .map_err(|_| RaError::ClockOverflow)?;
                    if defer_catchup {
                        let rs = self.resources.entry(req.resource).or_default();
                        match rs.deferred.get_mut(&(req.sender_id, req.request_id)) {
                            Some(def) => {
                                if def.message_id != req.message_id
                                    && !def.extra_message_ids.contains(&req.message_id)
                                    && def.extra_message_ids.len() < 8
                                {
                                    def.extra_message_ids.push(req.message_id);
                                }
                            }
                            None => {
                                rs.deferred.insert(
                                    (req.sender_id, req.request_id),
                                    DeferredRequest {
                                        sender: req.sender_id,
                                        request_id: req.request_id,
                                        request_ts: req.request_ts,
                                        message_id: req.message_id,
                                        extra_message_ids: Vec::new(),
                                    },
                                );
                            }
                        }
                        return Ok(Vec::new());
                    }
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
                    self.cache_catchup_granted_reply(key, req.message_id, reply.clone());
                    return Ok(vec![Action::SendReply {
                        reply,
                        is_replay: false,
                    }]);
                }
                DecisionEntry::Deferred => {
                    if let Some(def) = self
                        .resources
                        .get_mut(&req.resource)
                        .and_then(|r| r.deferred.get_mut(&(req.sender_id, req.request_id)))
                    {
                        if def.message_id != req.message_id
                            && !def.extra_message_ids.contains(&req.message_id)
                            && def.extra_message_ids.len() < 8
                        {
                            def.extra_message_ids.push(req.message_id);
                        }
                    }
                    return Ok(Vec::new());
                }
            }
        }

        let defer = self.should_defer(req.resource, req.request_ts, req.sender_id);
        let extra_ticks = if defer { 0 } else { 1 };
        // Validate full clock headroom BEFORE mutating clock or `active.contention_detected`.
        self.clock
            .check_receive_headroom(req.clock, extra_ticks)
            .map_err(|_| RaError::ClockOverflow)?;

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
            .map(|r| (r.state, r.active.as_ref().map(|a| a.ts)))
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

        if defer {
            let def = DeferredRequest {
                sender: req.sender_id,
                request_id: req.request_id,
                request_ts: req.request_ts,
                message_id: req.message_id,
                extra_message_ids: Vec::new(),
            };
            let deferred_count = {
                let rs = self.resources.entry(req.resource).or_default();
                rs.deferred.insert((req.sender_id, req.request_id), def);
                rs.deferred.len()
            };
            self.decision_cache.insert(key, DecisionEntry::Deferred);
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
            self.cache_granted_decision(key, reply.clone());
            actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
        }

        Ok(actions)
    }

    /// Processes an incoming RA REPLY; validates state, `request_id`, `request_ts`, epoch,
    /// `in_reply_to`, and `pending` BEFORE updating Lamport Clock or emitting `ReplyReceived`.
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
            || reply.clock > MAX_LAMPORT_TS
            || reply.epoch == 0
            || reply.epoch > MAX_FENCING_EPOCH
        {
            return Err(RaError::InvalidEnvelope("clock or epoch out of bounds"));
        }

        if !self.membership.is_synced {
            return Ok(Vec::new());
        }
        if self.membership.mode == FaultMode::StrictRa
            && (reply.epoch != self.membership.epoch
                || !self.membership.active_members.contains(&self.self_id)
                || !self.membership.active_members.contains(&reply.sender_id))
        {
            return Err(RaError::InvalidEnvelope(
                "strict_ra membership or epoch mismatch",
            ));
        }
        if self.membership.mode == FaultMode::FdLease {
            if reply.epoch > self.membership.epoch {
                return Err(RaError::EpochAhead);
            }
            if !self.membership.active_members.contains(&reply.sender_id) {
                return Ok(Vec::new());
            }
        }

        // Validate against active WANTED request BEFORE advancing clock or emitting ReplyReceived.
        let is_valid_pending = {
            let Some(res) = self.resources.get(&reply.resource) else {
                return Ok(Vec::new());
            };
            if res.state != State::Wanted {
                return Ok(Vec::new());
            }
            let Some(active) = res.active.as_ref() else {
                return Ok(Vec::new());
            };
            if active.id != reply.request_id {
                return Ok(Vec::new());
            }
            if reply.request_ts != 0 && reply.request_ts != active.ts {
                return Err(RaError::InvalidEnvelope("reply request_ts mismatch"));
            }
            if self.membership.mode == FaultMode::FdLease {
                let min_peer_epoch = self
                    .member_joined_epoch
                    .get(&reply.sender_id)
                    .copied()
                    .unwrap_or(1);
                if reply.epoch < active.origin_epoch.max(min_peer_epoch) {
                    return Ok(Vec::new());
                }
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

        let self_id = self.self_id;
        let membership = &self.membership;
        let expected_cnt = membership.expected_replies(self_id);
        let (ready, req_ts, received_peers, pending_peers) = {
            let res = self.resources.get_mut(&reply.resource).expect("checked");
            let active = res.active.as_mut().expect("checked");
            active.pending.remove(&reply.sender_id);
            active.received.insert(reply.sender_id);
            let mut rec: Vec<NodeId> = active.received.iter().copied().collect();
            rec.sort_unstable();
            let mut pend: Vec<NodeId> = active.pending.iter().copied().collect();
            pend.sort_unstable();
            let ts = active.ts;
            let ready = can_enter_cs(self_id, membership, active);
            (ready, ts, rec, pend)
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
                "replies_expected": expected_cnt,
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

    /// Transitions `WANTED -> HELD` atomically strictly when `can_enter_cs` holds.
    pub fn try_enter(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<EnterCsBatchResult, RaError> {
        self.try_enter_batch(&[resource], request_id)
    }

    /// Transitions ALL resources in a seat group from `WANTED -> HELD` atomically ONLY when
    /// EVERY resource in the group has received ALL required `REPLY`s (zero hold-and-wait deadlock).
    /// Returns `EnterCsBatchResult` with `entered_epoch`, `fencing_token`, and `actions` captured
    /// atomically from the same engine state.
    pub fn try_enter_batch(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Result<EnterCsBatchResult, RaError> {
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
            if res.state != State::Wanted {
                return Err(RaError::NotReadyToEnter);
            }
            let Some(active) = &res.active else {
                return Err(RaError::NotReadyToEnter);
            };
            if active.id != request_id || !can_enter_cs(self.self_id, &self.membership, active) {
                return Err(RaError::NotReadyToEnter);
            }
            if let Some(prev_ts) = active_ts {
                if prev_ts != active.ts {
                    return Err(RaError::NotReadyToEnter);
                }
            }
            active_ts = Some(active.ts);
        }

        let ts = active_ts.ok_or(RaError::NotReadyToEnter)?;
        let epoch = self.membership.epoch;
        let fencing_token =
            try_compute_fencing_token(epoch, ts, self.self_id).ok_or(RaError::ClockOverflow)?;
        let clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;

        let expected_cnt = self.membership.expected_replies(self.self_id);
        let mut actions = Vec::with_capacity(sorted_res.len());
        for resource in sorted_res {
            let res = self.resources.get_mut(&resource).expect("checked");
            res.state = State::Held;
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

        Ok(EnterCsBatchResult {
            entered_epoch: epoch,
            fencing_token,
            actions,
        })
    }

    /// Cancels ALL `WANTED` resources in a batch (deduplicated) and flushes deferred REPLYs.
    pub fn cancel_wanted_batch(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Vec<Action> {
        let mut sorted_res: Vec<ResourceId> = resources.to_vec();
        sorted_res.sort_unstable();
        sorted_res.dedup();
        let mut all = Vec::new();
        for r in sorted_res {
            if let Ok(acts) = self.cancel_wanted(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Releases ALL `HELD` resources in a batch (deduplicated, `EXIT_CS`) and flushes deferred REPLYs.
    pub fn finish_batch(&mut self, resources: &[ResourceId], request_id: Uuid) -> Vec<Action> {
        let mut sorted_res: Vec<ResourceId> = resources.to_vec();
        sorted_res.sort_unstable();
        sorted_res.dedup();
        let mut all = Vec::new();
        for r in sorted_res {
            if let Ok(acts) = self.finish(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Releases ALL `HELD` resources in a batch (deduplicated) on `FD_LEASE` expiration (`LEASE_EXPIRED`).
    pub fn abort_held_batch_on_lease_expired(
        &mut self,
        resources: &[ResourceId],
        request_id: Uuid,
    ) -> Vec<Action> {
        let mut sorted_res: Vec<ResourceId> = resources.to_vec();
        sorted_res.sort_unstable();
        sorted_res.dedup();
        let mut all = Vec::new();
        for r in sorted_res {
            if let Ok(acts) = self.abort_held_on_lease_expired(r, request_id) {
                all.extend(acts);
            }
        }
        all
    }

    /// Cancels a `WANTED` request (e.g., on partition block, timeout, or reset), transitions
    /// `WANTED -> RELEASED`, and flushes deferred REPLYs so peers are never deadlocked.
    pub fn cancel_wanted(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<Vec<Action>, RaError> {
        let reply_count: u64 = {
            let Some(res) = self.resources.get(&resource) else {
                return Err(RaError::NotWanted);
            };
            if res.state != State::Wanted {
                return Err(RaError::NotWanted);
            }
            if res.active.as_ref().map(|a| a.id) != Some(request_id) {
                return Err(RaError::NotWanted);
            }
            res.deferred
                .values()
                .filter(|d| {
                    self.membership.mode != FaultMode::FdLease
                        || self.membership.active_members.contains(&d.sender)
                })
                .map(|d| (1 + d.extra_message_ids.len()) as u64)
                .sum()
        };

        self.clock
            .check_tick_headroom(reply_count)
            .map_err(|_| RaError::ClockOverflow)?;

        let res = self.resources.get_mut(&resource).expect("checked");
        res.state = State::Released;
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
                if matches!(self.decision_cache.get(&key), Some(DecisionEntry::Deferred)) {
                    self.decision_cache.remove(&key);
                }
                continue;
            }
            let reply_clock = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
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
            if matches!(
                self.decision_cache.get(&key),
                Some(DecisionEntry::Granted(existing)) if existing.in_reply_to != def.message_id
            ) {
                self.cache_catchup_granted_reply(key.clone(), def.message_id, reply.clone());
            } else {
                self.cache_granted_decision(key.clone(), reply.clone());
            }
            actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
            for extra_mid in def.extra_message_ids {
                let extra_clock = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
                let extra_reply = RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: self.run_id.clone(),
                    epoch,
                    message_id: Uuid::new_v4(),
                    in_reply_to: extra_mid,
                    msg_type: "REPLY".to_string(),
                    sender_id: self.self_id,
                    receiver_id: def.sender,
                    resource,
                    request_id: def.request_id,
                    request_ts: def.request_ts,
                    clock: extra_clock,
                };
                self.cache_catchup_granted_reply(key.clone(), extra_mid, extra_reply.clone());
                actions.push(Action::SendReply {
                    reply: extra_reply,
                    is_replay: false,
                });
            }
        }
        Ok(actions)
    }

    /// Transitions `HELD -> RELEASED`, generates exact `RaReply` for all deferred peers,
    /// promotes `DecisionCache` entries to `Granted(reply)`, and emits `SendReply`.
    pub fn finish(
        &mut self,
        resource: ResourceId,
        request_id: Uuid,
    ) -> Result<Vec<Action>, RaError> {
        self.release_cs_internal(resource, request_id, EventKind::ExitCs)
    }

    /// Releases CS when `FD_LEASE` TTL expires before DB commit completes.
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
        let reply_count: u64 = {
            let Some(res) = self.resources.get(&resource) else {
                return Err(RaError::NotHeld);
            };
            if res.state != State::Held {
                return Err(RaError::NotHeld);
            }
            if res.active.as_ref().map(|a| a.id) != Some(request_id) {
                return Err(RaError::NotHeld);
            }
            res.deferred
                .values()
                .filter(|d| {
                    self.membership.mode != FaultMode::FdLease
                        || self.membership.active_members.contains(&d.sender)
                })
                .map(|d| (1 + d.extra_message_ids.len()) as u64)
                .sum()
        };

        self.clock
            .check_tick_headroom(1 + reply_count)
            .map_err(|_| RaError::ClockOverflow)?;

        let res = self.resources.get_mut(&resource).expect("checked");
        res.state = State::Released;
        res.active = None;
        let mut deferred_list: Vec<DeferredRequest> =
            res.deferred.drain().map(|(_, v)| v).collect();
        deferred_list.sort_by_key(|d| (d.request_ts, d.sender));

        let epoch = self.membership.epoch;
        let exit_clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;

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
                if matches!(self.decision_cache.get(&key), Some(DecisionEntry::Deferred)) {
                    self.decision_cache.remove(&key);
                }
                continue;
            }
            let reply_clock = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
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
            if matches!(
                self.decision_cache.get(&key),
                Some(DecisionEntry::Granted(existing)) if existing.in_reply_to != def.message_id
            ) {
                self.cache_catchup_granted_reply(key.clone(), def.message_id, reply.clone());
            } else {
                self.cache_granted_decision(key.clone(), reply.clone());
            }
            reply_actions.push(Action::SendReply {
                reply,
                is_replay: false,
            });
            for extra_mid in def.extra_message_ids {
                let extra_clock = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;
                let extra_reply = RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: self.run_id.clone(),
                    epoch,
                    message_id: Uuid::new_v4(),
                    in_reply_to: extra_mid,
                    msg_type: "REPLY".to_string(),
                    sender_id: self.self_id,
                    receiver_id: def.sender,
                    resource,
                    request_id: def.request_id,
                    request_ts: def.request_ts,
                    clock: extra_clock,
                };
                self.cache_catchup_granted_reply(key.clone(), extra_mid, extra_reply.clone());
                reply_actions.push(Action::SendReply {
                    reply: extra_reply,
                    is_replay: false,
                });
            }
        }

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

    /// `FD_LEASE` Majority Epoch View Change:
    /// - Strictly requires `valid_members.len() >= MAJORITY_QUORUM` AND `valid_voters.len() >= MAJORITY_QUORUM`
    ///   (NEVER fabricates quorum voters).
    /// - Tracks `member_joined_epoch` for newly added peers so stale-epoch pre-crash zombie
    ///   REQUEST/REPLY packets from rejoined peers are rejected.
    /// - If `self_id` was excluded from `new_members`, emits `LeaseExpired` for any currently
    ///   `HELD` resources BEFORE clearing local RAM, sets `is_synced = false`, and emits `EpochChanged`.
    /// - Adds newly joined peers (`new_members \ old_members`) into `active.pending` and emits catch-up REQUESTs.
    /// - Re-sends `REQUEST(epoch=new_epoch)` to surviving pending peers so waiters never hang.
    pub fn apply_epoch_change(
        &mut self,
        new_epoch: u64,
        new_members: BTreeSet<NodeId>,
        voters: BTreeSet<NodeId>,
        reason: &str,
    ) -> Result<Vec<Action>, RaError> {
        if self.membership.mode != FaultMode::FdLease {
            return Err(RaError::InvalidMode);
        }
        if new_epoch > MAX_FENCING_EPOCH {
            return Err(RaError::ClockOverflow);
        }
        if new_epoch <= self.membership.epoch {
            return Ok(Vec::new());
        }
        let valid_members: BTreeSet<NodeId> = new_members
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        let valid_voters: BTreeSet<NodeId> = voters
            .into_iter()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        if valid_members.len() < MAJORITY_QUORUM || valid_voters.len() < MAJORITY_QUORUM {
            return Err(RaError::MinorityBlocked);
        }

        let clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;

        let old_members = self.membership.active_members.clone();
        self.membership.epoch = new_epoch;
        self.membership.active_members = valid_members.clone();
        self.membership.epoch_voters = valid_voters;
        if self
            .voted_epoch_proposal
            .as_ref()
            .is_some_and(|(ep, _)| *ep <= new_epoch)
        {
            self.voted_epoch_proposal = None;
        }

        let added_peers: Vec<NodeId> = valid_members
            .difference(&old_members)
            .copied()
            .filter(|&p| p != self.self_id)
            .collect();
        self.freshly_added_peers.clear();
        for &p in &added_peers {
            self.member_joined_epoch.insert(p, new_epoch);
            self.freshly_added_peers.insert(p);
        }

        // If we ourselves were excluded from the majority view, emit LeaseExpired for any HELD
        // resources so Monitor LiveSeatMap clears stale overlays, then isolate immediately.
        if !valid_members.contains(&self.self_id) {
            let mut held_entries: Vec<(ResourceId, Option<Uuid>)> = self
                .resources
                .iter()
                .filter(|(_, r)| r.state == State::Held)
                .map(|(&res, r)| (res, r.active.as_ref().map(|a| a.id)))
                .collect();
            held_entries.sort_by_key(|(res, _)| *res);

            let mut actions = Vec::with_capacity(held_entries.len() + 1);
            for (res, req_id) in held_entries {
                actions.push(Action::EmitEvent {
                    kind: EventKind::LeaseExpired,
                    resource: Some(res),
                    request_id: req_id,
                    peer_id: None,
                    message_id: None,
                    clock: clk,
                    epoch: new_epoch,
                    data: json!({
                        "reason": reason,
                        "self_excluded": true,
                    }),
                });
            }

            self.membership.is_synced = false;
            self.membership.join_acks.clear();
            self.membership.rejoin_nonce = None;
            self.resources.clear();
            self.decision_cache
                .retain(|_, v| !matches!(v, DecisionEntry::Deferred));

            actions.push(Action::EmitEvent {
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
            });
            return Ok(actions);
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

        let run_id = self.run_id.clone();
        let self_id = self.self_id;
        let membership = &self.membership;
        let is_synced = membership.is_synced;
        let has_maj = membership.has_majority(self_id);

        let mut sorted_resource_keys: Vec<ResourceId> = self.resources.keys().copied().collect();
        sorted_resource_keys.sort_unstable();

        let mut stale_deferred_keys = Vec::new();
        for resource in sorted_resource_keys {
            let res = self.resources.get_mut(&resource).expect("present");
            if res.state == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    active.pending.retain(|peer| valid_members.contains(peer));
                    active.received.retain(|peer| valid_members.contains(peer));
                    for &added in &added_peers {
                        if !active.received.contains(&added) {
                            active.pending.insert(added);
                            active.message_ids.insert(added, Uuid::new_v4());
                        }
                    }

                    let ready_now = can_enter_cs(self_id, membership, active);
                    if ready_now {
                        actions.push(Action::NotifyReady {
                            resource,
                            request_id: active.id,
                        });
                    } else if is_synced && has_maj {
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
                                resource,
                                request_id: active.id,
                                request_ts: active.ts,
                                clock: active.ts,
                            }));
                        }
                    }
                }
            }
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
                    resource,
                });
            }
        }
        for key in stale_deferred_keys {
            if matches!(self.decision_cache.get(&key), Some(DecisionEntry::Deferred)) {
                self.decision_cache.remove(&key);
            }
        }

        Ok(actions)
    }

    /// Dynamic Re-join Step 1: isolates reviving node (`is_synced = false`), clears RAM state,
    /// mints and stores a fresh `rejoin_nonce` on `EpochState`, and emits `NodeJoining`.
    pub fn begin_rejoin(&mut self) -> Vec<Action> {
        if self.membership.mode != FaultMode::FdLease {
            return Vec::new();
        }
        self.resources.clear();
        self.decision_cache.clear();
        self.granted_decision_order.clear();
        self.catchup_granted_replies.clear();
        self.catchup_granted_order.clear();
        self.freshly_added_peers.clear();
        self.voted_epoch_proposal = None;
        self.membership.is_synced = false;
        self.membership.join_acks.clear();
        let nonce = Uuid::new_v4();
        self.membership.rejoin_nonce = Some(nonce);
        let clk = self.clock.try_tick().unwrap_or_else(|_| self.clock.value());
        vec![Action::EmitEvent {
            kind: EventKind::NodeJoining,
            resource: None,
            request_id: None,
            peer_id: None,
            message_id: None,
            clock: clk,
            epoch: self.membership.epoch,
            data: json!({
                "is_synced": false,
                "rejoin_nonce": nonce,
            }),
        }]
    }

    /// Dynamic Re-join Step 2 (on alive peers):
    /// - Requires `joining_node` to already be in `active_members` (if previously evicted, the
    ///   caller MUST run 2-phase majority Join consensus -> `apply_epoch_change` first; returns
    ///   `Err(RaError::MemberNotInActiveEpoch)` rather than unilaterally bumping epoch or forging voters).
    /// - On a genuinely NEW rejoin instance (fresh `rejoin_nonce`, or `None` while `!pending`),
    ///   ALWAYS invalidates any pre-crash `REPLY` from `joining_node` (`active.received.remove`),
    ///   re-inserts `joining_node` into `active.pending`, mints a fresh `message_id` (unless
    ///   `apply_epoch_change` just minted a post-crash `message_id` for this peer in the same
    ///   epoch), cleans stale `Deferred` entries from `joining_node`, and emits catch-up `REQUEST`s.
    /// - On a retried `JOIN` carrying the SAME `rejoin_nonce`, REUSES the existing `message_id`
    ///   so peer `DecisionCache` replays always match `in_reply_to` (zero deadlock).
    pub fn handle_peer_join(
        &mut self,
        joining_node: NodeId,
        rejoin_nonce: Option<Uuid>,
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
        if !self.membership.active_members.contains(&joining_node) {
            return Err(RaError::MemberNotInActiveEpoch);
        }

        let clk = self.clock.try_tick().map_err(|_| RaError::ClockOverflow)?;

        let is_new_rejoin_by_nonce = match rejoin_nonce {
            Some(nonce) => self.last_peer_rejoin_nonce.get(&joining_node) != Some(&nonce),
            None => false, // Evaluated per-resource below: new iff `!active.pending.contains(&joining_node)`
        };
        if let Some(nonce) = rejoin_nonce {
            self.last_peer_rejoin_nonce.insert(joining_node, nonce);
        }
        let just_added_by_consensus = self.freshly_added_peers.remove(&joining_node);

        let epoch = self.membership.epoch;
        let active_vec: Vec<NodeId> = self.membership.active_members.iter().copied().collect();
        let voters_vec: Vec<NodeId> = self.membership.epoch_voters.iter().copied().collect();
        let run_id = self.run_id.clone();

        let mut actions = Vec::new();
        let mut stale_keys = Vec::new();

        let mut sorted_resource_keys: Vec<ResourceId> = self.resources.keys().copied().collect();
        sorted_resource_keys.sort_unstable();

        let clean_deferred =
            is_new_rejoin_by_nonce || rejoin_nonce.is_none() || just_added_by_consensus;

        for resource in sorted_resource_keys {
            let res = self.resources.get_mut(&resource).expect("present");
            if clean_deferred {
                res.deferred.retain(|_, d| {
                    let keep = d.sender != joining_node;
                    if !keep {
                        stale_keys.push(DecisionKey {
                            run_id: run_id.clone(),
                            sender_id: d.sender,
                            request_id: d.request_id,
                            resource,
                        });
                    }
                    keep
                });
            }

            if res.state == State::Wanted {
                if let Some(active) = res.active.as_mut() {
                    let treat_as_new_for_res = match rejoin_nonce {
                        Some(_) => is_new_rejoin_by_nonce,
                        None => !active.pending.contains(&joining_node),
                    };
                    if treat_as_new_for_res {
                        if just_added_by_consensus
                            && !active.received.contains(&joining_node)
                            && active.message_ids.contains_key(&joining_node)
                        {
                            // `apply_epoch_change` just added this peer at this epoch and minted a
                            // post-crash message_id; reuse it to prevent DecisionCache mismatch.
                            active.pending.insert(joining_node);
                        } else {
                            // Fast crash-restart (or fresh rejoin): invalidate any pre-crash REPLY
                            // and mint a new message_id so stale pre-crash REPLYs cannot match.
                            active.received.remove(&joining_node);
                            active.pending.insert(joining_node);
                            active.message_ids.insert(joining_node, Uuid::new_v4());
                        }
                        let msg_id = active.message_ids[&joining_node];
                        actions.push(Action::SendRequest(RaRequest {
                            version: PROTOCOL_VERSION,
                            run_id: run_id.clone(),
                            epoch,
                            message_id: msg_id,
                            msg_type: "REQUEST".to_string(),
                            sender_id: self.self_id,
                            receiver_id: joining_node,
                            resource,
                            request_id: active.id,
                            request_ts: active.ts,
                            clock: active.ts,
                        }));
                    } else if !active.received.contains(&joining_node) {
                        // Duplicate/retried JOIN with same nonce (or legacy None while pending):
                        // reuse existing message_id so peer DecisionCache replay matches in_reply_to.
                        active.pending.insert(joining_node);
                        let msg_id = *active
                            .message_ids
                            .entry(joining_node)
                            .or_insert_with(Uuid::new_v4);
                        actions.push(Action::SendRequest(RaRequest {
                            version: PROTOCOL_VERSION,
                            run_id: run_id.clone(),
                            epoch,
                            message_id: msg_id,
                            msg_type: "REQUEST".to_string(),
                            sender_id: self.self_id,
                            receiver_id: joining_node,
                            resource,
                            request_id: active.id,
                            request_ts: active.ts,
                            clock: active.ts,
                        }));
                    }
                }
            }
        }

        for key in stale_keys {
            if matches!(self.decision_cache.get(&key), Some(DecisionEntry::Deferred)) {
                self.decision_cache.remove(&key);
            }
        }

        let ack = FdJoinAck {
            run_id,
            sender_id: self.self_id,
            receiver_id: joining_node,
            epoch,
            clock: clk,
            active_members: active_vec,
            epoch_voters: voters_vec,
        };
        Ok((ack, actions))
    }

    /// Dynamic Re-join Step 3 (on reviving node):
    /// - Immediately returns `Ok(Vec::new())` if already synced (never mutates membership post-sync).
    /// - Rejects minority or self-excluding ACKs (`NEVER` fabricates `self_id` into `active_members`
    ///   or `epoch_voters`).
    /// - Tracks `join_acks` strictly for the highest consistent `(epoch, active_members)` view.
    /// - Unlocks `is_synced = true` ONLY when ALL other peers in `active_members` have ACKed
    ///   (3/3 for `{1,2,3,4}`, 2/2 for `{1,2,4}`), guaranteeing full clock sync and catch-up
    ///   `REQUEST` delivery from every active peer before entering CS.
    pub fn on_join_ack(&mut self, ack: &FdJoinAck) -> Result<Vec<Action>, RaError> {
        if self.membership.mode != FaultMode::FdLease {
            return Err(RaError::InvalidMode);
        }
        if self.membership.is_synced {
            return Ok(Vec::new());
        }
        if ack.run_id != self.run_id {
            return Err(RaError::InvalidEnvelope("run_id mismatch"));
        }
        if !is_valid_node_id(ack.sender_id)
            || ack.receiver_id != self.self_id
            || ack.sender_id == self.self_id
        {
            return Err(RaError::InvalidEnvelope("sender/receiver mismatch"));
        }
        if ack.epoch == 0
            || ack.epoch > MAX_FENCING_EPOCH
            || ack.clock == 0
            || ack.clock > MAX_LAMPORT_TS
        {
            return Err(RaError::InvalidEnvelope("clock or epoch out of bounds"));
        }

        let ack_members: BTreeSet<NodeId> = ack
            .active_members
            .iter()
            .copied()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        if !ack_members.contains(&self.self_id) || ack_members.len() < MAJORITY_QUORUM {
            return Err(RaError::MinorityBlocked);
        }
        if !ack_members.contains(&ack.sender_id) {
            return Err(RaError::InvalidEnvelope(
                "join_ack sender not in active_members",
            ));
        }

        let ack_voters: BTreeSet<NodeId> = ack
            .epoch_voters
            .iter()
            .copied()
            .filter(|&id| is_valid_node_id(id))
            .collect();
        if ack_voters.len() < MAJORITY_QUORUM {
            return Err(RaError::MinorityBlocked);
        }

        // Ignore stale-epoch ACKs without touching local clock or state.
        if ack.epoch < self.membership.epoch {
            return Ok(Vec::new());
        }

        // Reject conflicting active_members at the same epoch once ACKs for this epoch exist.
        if ack.epoch == self.membership.epoch
            && !self.membership.join_acks.is_empty()
            && ack_members != self.membership.active_members
        {
            return Err(RaError::InvalidEnvelope(
                "conflicting active_members for same epoch",
            ));
        }

        // Validate clock headroom before mutating membership or clock.
        self.clock
            .check_receive_headroom(ack.clock, 0)
            .map_err(|_| RaError::ClockOverflow)?;
        let clk = self
            .clock
            .try_on_receive(ack.clock)
            .map_err(|_| RaError::ClockOverflow)?;

        if ack.epoch > self.membership.epoch || self.membership.join_acks.is_empty() {
            self.membership.epoch = ack.epoch;
            self.membership.active_members = ack_members;
            self.membership.epoch_voters = ack_voters;
            self.membership.join_acks.clear();
            if self
                .voted_epoch_proposal
                .as_ref()
                .is_some_and(|(ep, _)| *ep <= ack.epoch)
            {
                self.voted_epoch_proposal = None;
            }
        } else if ack_voters.len() > self.membership.epoch_voters.len() {
            self.membership.epoch_voters = ack_voters;
        }

        self.membership.join_acks.insert(ack.sender_id);

        // Unlock is_synced ONLY when ALL other peers in active_members have ACKed.
        let required_peers = self.membership.other_active_peers(self.self_id);
        let all_peers_acked = required_peers.len() >= MAJORITY_QUORUM - 1
            && required_peers
                .iter()
                .all(|p| self.membership.join_acks.contains(p));

        if self.membership.has_majority(self.self_id) && all_peers_acked {
            self.membership.is_synced = true;
            self.membership.rejoin_nonce = None;
            return Ok(vec![Action::EmitEvent {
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
                    "epoch_voters": self.membership.epoch_voters.iter().copied().collect::<Vec<_>>(),
                }),
            }]);
        }
        Ok(Vec::new())
    }

    /// Simulates local RAM loss when `DEAD` fault is injected: resets Lamport clock to `0`,
    /// clears resources, deferred queues, decision cache, vote promises, and marks `!is_synced`.
    pub fn simulate_crash_ram_loss(&mut self) {
        self.clock.reset();
        self.resources.clear();
        self.decision_cache.clear();
        self.granted_decision_order.clear();
        self.catchup_granted_replies.clear();
        self.catchup_granted_order.clear();
        self.member_joined_epoch.clear();
        self.freshly_added_peers.clear();
        self.last_peer_rejoin_nonce.clear();
        self.voted_epoch_proposal = None;
        self.membership.is_synced = false;
        self.membership.join_acks.clear();
        self.membership.rejoin_nonce = None;
    }

    #[cfg(test)]
    fn set_clock_for_test(&mut self, value: u64) {
        self.clock.set_for_test(value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shared::CLUSTER_SIZE;
    use std::collections::VecDeque;

    fn all_four() -> [NodeId; CLUSTER_SIZE] {
        [1, 2, 3, 4]
    }

    type ConsensusResult = Result<(BTreeSet<NodeId>, HashMap<NodeId, Vec<Action>>), RaError>;

    /// Helper: executes genuine 2-phase majority consensus (`record_epoch_vote` -> `apply_epoch_change`)
    /// across the provided alive node IDs for `proposed_members`. Returns the committed voters set.
    fn run_two_phase_epoch_consensus(
        nodes: &mut HashMap<NodeId, RaEngine>,
        voters_pool: &[NodeId],
        proposed_epoch: u64,
        proposed_members: &BTreeSet<NodeId>,
        reason: &str,
    ) -> ConsensusResult {
        let mut voters = BTreeSet::new();
        for &id in voters_pool {
            if nodes
                .get_mut(&id)
                .unwrap()
                .record_epoch_vote(proposed_epoch, proposed_members)
            {
                voters.insert(id);
            }
        }
        if voters.len() < MAJORITY_QUORUM {
            return Err(RaError::MinorityBlocked);
        }
        let mut emitted = HashMap::new();
        for &id in voters_pool {
            let acts = nodes.get_mut(&id).unwrap().apply_epoch_change(
                proposed_epoch,
                proposed_members.clone(),
                voters.clone(),
                reason,
            )?;
            emitted.insert(id, acts);
        }
        Ok((voters, emitted))
    }

    #[test]
    fn broadcast_uses_single_request_ts_across_all_peers() {
        let mut eng = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
        let res = ResourceId::new(101, 5);
        let req_id = Uuid::new_v4();
        let (ts, actions) = eng.begin(res, req_id).unwrap();
        assert_eq!(ts, 1);
        assert_eq!(eng.clock(), 1);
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

        let r2 = n2.on_request(&req_1_to_2).unwrap();
        assert!(r2.iter().any(|a| matches!(a, Action::SendReply { .. })));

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
        let clock_after_first = n2.clock();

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
        assert_eq!(n2.clock(), clock_after_first);

        let r_first = n1.on_reply(&rep1).unwrap();
        assert_eq!(r_first.len(), 1);
        let clk_after_valid_reply = n1.clock();
        let r_dup = n1.on_reply(&rep2).unwrap();
        assert!(r_dup.is_empty());
        assert_eq!(n1.clock(), clk_after_valid_reply);

        let pending = &n1.resource(&res).unwrap().active.as_ref().unwrap().pending;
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
        let entered = n1.try_enter(r_a, req_a).unwrap();
        assert_eq!(entered.entered_epoch, 1);
        assert!(n1.is_holding_all(&[r_a], req_a));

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

    /// Bug #A1 regression test: exact counterexample of fast crash-restart BEFORE `T_suspect`.
    /// N1 is WANTED having already received N4's pre-crash REPLY; N4 crashes & restarts while
    /// still in `active_members = {1,2,3,4}` at Epoch 1. Proves:
    /// 1) N4 CANNOT unlock `is_synced` with only 2/3 ACKs (N2, N3) — must wait for N1's ACK too.
    /// 2) N1 invalidates N4's pre-crash REPLY on `handle_peer_join` and sends catch-up REQUEST.
    /// 3) Even when N4 immediately contends on the same seat post-sync, N1 & N4 NEVER enter HELD
    ///    simultaneously and both serialize strictly cleanly!
    #[test]
    fn fast_crash_restart_before_suspect_never_violates_mutual_exclusion() {
        let seat = ResourceId::new(101, 5);
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "fast-restart".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        // Advance N1 clock slightly to simulate realistic run state (C1 = 5 on begin)
        nodes.get_mut(&1).unwrap().set_clock_for_test(4);

        // 1. N1 requests seat -> ts = 5; only N4 receives and replies pre-crash!
        let req1 = Uuid::new_v4();
        let (ts1, acts1) = nodes.get_mut(&1).unwrap().begin(seat, req1).unwrap();
        assert_eq!(ts1, 5);

        let mut req_to_n2 = None;
        let mut req_to_n3 = None;
        let mut req_to_n4 = None;
        for a in acts1 {
            if let Action::SendRequest(r) = a {
                match r.receiver_id {
                    2 => req_to_n2 = Some(r),
                    3 => req_to_n3 = Some(r),
                    4 => req_to_n4 = Some(r),
                    _ => unreachable!(),
                }
            }
        }

        // N4 grants pre-crash REPLY to N1 -> N1 now has received={4}, pending={2,3}
        let pre_crash_acts = nodes
            .get_mut(&4)
            .unwrap()
            .on_request(req_to_n4.as_ref().unwrap())
            .unwrap();
        let pre_crash_reply = pre_crash_acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, .. } => Some(reply),
                _ => None,
            })
            .unwrap();
        nodes
            .get_mut(&1)
            .unwrap()
            .on_reply(&pre_crash_reply)
            .unwrap();
        assert!(nodes[&1]
            .resource(&seat)
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .received
            .contains(&4));

        // 2. N4 FAST CRASHES AND RESTARTS BEFORE T_suspect (active_members is STILL {1,2,3,4} at Epoch 1!)
        nodes.get_mut(&4).unwrap().simulate_crash_ram_loss();
        assert_eq!(nodes[&4].clock(), 0);
        nodes.get_mut(&4).unwrap().begin_rejoin();
        let nonce = nodes[&4].membership().rejoin_nonce;
        assert!(nonce.is_some());

        // N2 and N3 process JOIN(4) FIRST (their clocks are 0 -> 1, neither knows N1 is WANTED!)
        let (ack2, _) = nodes
            .get_mut(&2)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        let (ack3, _) = nodes
            .get_mut(&3)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        nodes.get_mut(&4).unwrap().on_join_ack(&ack2).unwrap();
        nodes.get_mut(&4).unwrap().on_join_ack(&ack3).unwrap();
        // CRITICAL #A1 assertion: 2/3 ACKs MUST NOT unlock is_synced when active_members={1,2,3,4}!
        assert!(
            !nodes[&4].membership().is_synced,
            "N4 must NOT unlock is_synced before receiving N1's JOIN_ACK!"
        );

        // Now N1 processes JOIN(4, nonce): MUST invalidate pre-crash REPLY from N4 and emit catch-up REQUEST!
        let (ack1, catchup_acts) = nodes
            .get_mut(&1)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        {
            let active1 = nodes[&1].resource(&seat).unwrap().active.as_ref().unwrap();
            assert!(
                !active1.received.contains(&4),
                "N1 MUST invalidate N4's pre-crash REPLY!"
            );
            assert!(
                active1.pending.contains(&4),
                "N1 MUST re-add N4 to pending!"
            );
        }
        let catchup_req = catchup_acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 && r.resource == seat => Some(r),
                _ => None,
            })
            .expect("N1 MUST emit catch-up REQUEST to N4!");
        assert_ne!(
            catchup_req.message_id,
            req_to_n4.as_ref().unwrap().message_id,
            "Catch-up REQUEST after fast crash MUST mint a fresh message_id"
        );

        // N4 receives N1's JOIN_ACK -> now 3/3 peers ACKed -> unlocks is_synced with C4 > ack1.clock > ts1!
        nodes.get_mut(&4).unwrap().on_join_ack(&ack1).unwrap();
        assert!(nodes[&4].membership().is_synced);
        assert!(nodes[&4].clock() > ts1);

        // 3. Adversarial race: N4 immediately requests the SAME seat BEFORE N1's catch-up REQUEST arrives!
        let req4 = Uuid::new_v4();
        let (ts4, acts4) = nodes.get_mut(&4).unwrap().begin(seat, req4).unwrap();
        assert!(
            ts4 > ts1,
            "N4's synced request_ts must exceed N1's request_ts"
        );

        // Pump all remaining messages (N1's reqs to N2/N3, N1's catchup_req to N4, N4's reqs to N1/N2/N3)
        let mut req_q: VecDeque<RaRequest> = VecDeque::new();
        let mut rep_q: VecDeque<RaReply> = VecDeque::new();
        req_q.push_back(req_to_n2.unwrap());
        req_q.push_back(req_to_n3.unwrap());
        req_q.push_back(catchup_req);
        for a in acts4 {
            if let Action::SendRequest(r) = a {
                req_q.push_back(r);
            }
        }
        // Also try replaying N4's stale pre-crash REPLY to N1 -> MUST be ignored!
        rep_q.push_back(pre_crash_reply);

        let req_ids: HashMap<NodeId, Uuid> = [(1, req1), (4, req4)].into_iter().collect();
        let mut in_cs: HashSet<NodeId> = HashSet::new();
        let mut entered_order = Vec::new();

        for _ in 0..100 {
            if let Some(r) = req_q.pop_front() {
                for a in nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap()
                {
                    if let Action::SendReply { reply, .. } = a {
                        rep_q.push_back(reply);
                    }
                }
                continue;
            }
            if let Some(rep) = rep_q.pop_front() {
                for a in nodes
                    .get_mut(&rep.receiver_id)
                    .unwrap()
                    .on_reply(&rep)
                    .unwrap()
                {
                    if let Action::NotifyReady {
                        resource,
                        request_id,
                    } = a
                    {
                        nodes
                            .get_mut(&rep.receiver_id)
                            .unwrap()
                            .try_enter(resource, request_id)
                            .unwrap();
                        in_cs.insert(rep.receiver_id);
                        assert!(
                            in_cs.len() <= 1,
                            "MUTUAL EXCLUSION VIOLATION! Concurrent CS: {:?}",
                            in_cs
                        );
                        entered_order.push(rep.receiver_id);
                    }
                }
                continue;
            }
            if let Some(&holder) = in_cs.iter().next() {
                let fin = nodes
                    .get_mut(&holder)
                    .unwrap()
                    .finish(seat, req_ids[&holder])
                    .unwrap();
                in_cs.remove(&holder);
                for a in fin {
                    if let Action::SendReply { reply, .. } = a {
                        rep_q.push_back(reply);
                    }
                }
                continue;
            }
            break;
        }

        assert_eq!(entered_order, vec![1, 4]);
    }

    /// Bug #A3 regression test: retried `JOIN` with the SAME `rejoin_nonce` preserves `message_id`
    /// so `DecisionCache` replay matches `in_reply_to` with zero deadlock, whereas a new crash with
    /// a different `rejoin_nonce` mints a fresh `message_id`.
    #[test]
    fn duplicate_join_retry_preserves_message_id_no_decision_cache_deadlock() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-a3".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-a3".into(), FaultMode::FdLease, all_four());

        let req1 = Uuid::new_v4();
        n1.begin(seat, req1).unwrap();

        n4.simulate_crash_ram_loss();
        n4.begin_rejoin();
        let nonce1 = n4.membership().rejoin_nonce;
        assert!(nonce1.is_some());

        // Attempt 1: N1 handles JOIN(4, nonce1) -> emits catch-up REQUEST(M1)
        let (ack1, acts_first) = n1.handle_peer_join(4, nonce1).unwrap();
        let req_m1 = acts_first
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r),
                _ => None,
            })
            .unwrap();

        // N4 completes sync (all 3 peers ACK)
        n4.on_join_ack(&ack1).unwrap();
        let mut ack2 = ack1.clone();
        ack2.sender_id = 2;
        n4.on_join_ack(&ack2).unwrap();
        let mut ack3 = ack1.clone();
        ack3.sender_id = 3;
        n4.on_join_ack(&ack3).unwrap();
        assert!(n4.membership().is_synced);

        // N4 receives M1 and caches DecisionEntry::Granted(REPLY(in_reply_to = M1)) — suppose first REPLY dropped!
        let _dropped_reply = n4.on_request(&req_m1).unwrap();

        // Attempt 2: duplicate/retried JOIN(4, SAME nonce1) reaches N1 -> MUST keep exact M1!
        let (_, acts_retry) = n1.handle_peer_join(4, nonce1).unwrap();
        let req_retry = acts_retry
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            req_retry.message_id, req_m1.message_id,
            "Duplicate JOIN retry with same nonce MUST preserve message_id!"
        );

        // N4 replays cached REPLY(in_reply_to = M1) -> N1 accepts it cleanly (NO deadlock)!
        let replay_acts = n4.on_request(&req_retry).unwrap();
        let (replayed_reply, is_replay) = replay_acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, is_replay } => Some((reply, is_replay)),
                _ => None,
            })
            .unwrap();
        assert!(is_replay);
        let on_rep_acts = n1.on_reply(&replayed_reply).unwrap();
        assert_eq!(on_rep_acts.len(), 1);
        assert!(n1
            .resource(&seat)
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .received
            .contains(&4));

        // Now N4 crashes AGAIN with a genuinely NEW nonce2 != nonce1 -> N1 MUST invalidate and mint fresh M2!
        let nonce2 = Some(Uuid::new_v4());
        let (_, acts_new_crash) = n1.handle_peer_join(4, nonce2).unwrap();
        let req_m2 = acts_new_crash
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r),
                _ => None,
            })
            .unwrap();
        assert_ne!(req_m2.message_id, req_m1.message_id);
        assert!(!n1
            .resource(&seat)
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .received
            .contains(&4));
    }

    /// Bug #A4 regression test:
    /// - Minority ACKs, self-excluding ACKs, minority-voter ACKs, and conflicting same-epoch ACKs are rejected.
    /// - `epoch_voters` NEVER fabricates `self_id`.
    /// - Late `JOIN_ACK`s arriving after `is_synced == true` are ignored without mutating membership/epoch.
    #[test]
    fn late_join_ack_after_sync_ignored_and_minority_ack_rejected() {
        let mut n4 = RaEngine::new(4, "run-a4".into(), FaultMode::FdLease, all_four());
        n4.begin_rejoin();

        // 1. Minority active_members (< 3) rejected
        let minority_ack = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 1,
            receiver_id: 4,
            epoch: 2,
            clock: 5,
            active_members: vec![1, 4],
            epoch_voters: vec![1, 2, 3],
        };
        assert_eq!(n4.on_join_ack(&minority_ack), Err(RaError::MinorityBlocked));

        // 2. Self-excluding active_members rejected (NEVER inserts self_id!)
        let excluding_ack = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 1,
            receiver_id: 4,
            epoch: 2,
            clock: 5,
            active_members: vec![1, 2, 3],
            epoch_voters: vec![1, 2, 3],
        };
        assert_eq!(
            n4.on_join_ack(&excluding_ack),
            Err(RaError::MinorityBlocked)
        );

        // 3. Minority epoch_voters (< 3) rejected
        let weak_voters_ack = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 1,
            receiver_id: 4,
            epoch: 2,
            clock: 5,
            active_members: vec![1, 2, 4],
            epoch_voters: vec![1, 2],
        };
        assert_eq!(
            n4.on_join_ack(&weak_voters_ack),
            Err(RaError::MinorityBlocked)
        );

        // 4. Conflicting active_members at the SAME epoch rejected
        let valid_ep2_n1 = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 1,
            receiver_id: 4,
            epoch: 2,
            clock: 6,
            active_members: vec![1, 2, 4],
            epoch_voters: vec![1, 2, 3],
        };
        assert!(n4.on_join_ack(&valid_ep2_n1).unwrap().is_empty());

        let conflicting_ep2_n3 = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 3,
            receiver_id: 4,
            epoch: 2,
            clock: 7,
            active_members: vec![1, 3, 4],
            epoch_voters: vec![1, 2, 3],
        };
        assert!(matches!(
            n4.on_join_ack(&conflicting_ep2_n3),
            Err(RaError::InvalidEnvelope(_))
        ));

        // 5. Consistent ACK from N2 completes 2/2 required peers for {1,2,4} -> syncs!
        let valid_ep2_n2 = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 2,
            receiver_id: 4,
            epoch: 2,
            clock: 8,
            active_members: vec![1, 2, 4],
            epoch_voters: vec![1, 2, 3],
        };
        let sync_acts = n4.on_join_ack(&valid_ep2_n2).unwrap();
        assert!(sync_acts.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::NodeRejoined,
                ..
            }
        )));
        assert!(n4.membership().is_synced);
        // MUST preserve legitimate voters {1,2,3} and NEVER insert self_id (4)!
        assert_eq!(
            n4.membership().epoch_voters,
            [1, 2, 3].into_iter().collect()
        );
        let synced_clock = n4.clock();

        // 6. Late ACK after sync MUST be ignored with zero mutation!
        let late_ack = FdJoinAck {
            run_id: "run-a4".into(),
            sender_id: 3,
            receiver_id: 4,
            epoch: 9,
            clock: 99,
            active_members: vec![1, 2, 3, 4],
            epoch_voters: vec![1, 2, 3, 4],
        };
        assert!(n4.on_join_ack(&late_ack).unwrap().is_empty());
        assert_eq!(n4.membership().epoch, 2);
        assert_eq!(
            n4.membership().active_members,
            [1, 2, 4].into_iter().collect()
        );
        assert_eq!(n4.clock(), synced_clock);
    }

    /// Bug #A2 + #A8 regression test: `apply_epoch_change` strictly rejects `< MAJORITY_QUORUM`
    /// voters (never fabricates quorum proof), and emits `LeaseExpired` for any `HELD` resource
    /// when `self_id` is excluded.
    #[test]
    fn apply_epoch_change_rejects_fewer_than_majority_voters() {
        let seat = ResourceId::new(101, 5);
        let mut n4 = RaEngine::new(4, "run-a2".into(), FaultMode::FdLease, all_four());

        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        let bad_voters: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        assert_eq!(
            n4.apply_epoch_change(2, m2.clone(), bad_voters, "forged"),
            Err(RaError::MinorityBlocked)
        );
        assert_eq!(n4.membership().epoch, 1);
        assert_eq!(
            n4.membership().active_members,
            all_four().into_iter().collect()
        );

        // Put N4 into HELD on seat, then exclude N4 with valid 3-voter quorum proof ->
        // MUST emit LeaseExpired for the HELD seat BEFORE clearing resources!
        let req4 = Uuid::new_v4();
        let (_, acts4) = n4.begin(seat, req4).unwrap();
        for a in acts4 {
            if let Action::SendRequest(r) = a {
                n4.on_reply(&RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: "run-a2".into(),
                    epoch: 1,
                    message_id: Uuid::new_v4(),
                    in_reply_to: r.message_id,
                    msg_type: "REPLY".into(),
                    sender_id: r.receiver_id,
                    receiver_id: 4,
                    resource: seat,
                    request_id: req4,
                    request_ts: r.request_ts,
                    clock: 2,
                })
                .unwrap();
            }
        }
        n4.try_enter(seat, req4).unwrap();
        assert!(n4.is_holding_all(&[seat], req4));

        let evs = n4
            .apply_epoch_change(2, m2.clone(), m2, "exclude N4")
            .unwrap();
        assert!(evs.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::LeaseExpired,
                resource: Some(r),
                request_id: Some(rid),
                ..
            } if *r == seat && *rid == req4
        )));
        assert!(evs.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::EpochChanged,
                ..
            }
        )));
        assert!(!n4.membership().is_synced);
        assert!(!n4.is_holding_all(&[seat], req4));
    }

    /// Bug #B1 at engine level: Paxos-style `record_epoch_vote` prevents split-brain dual commits
    /// when two proposers concurrently propose conflicting Epoch-2 views `{1,2,3}` vs `{1,2,4}`.
    #[test]
    fn two_phase_epoch_vote_promise_prevents_split_brain() {
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "run-vote".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        let view_a: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        let view_b: BTreeSet<NodeId> = [1, 2, 4].into_iter().collect();

        // N1 votes for view_a; repeating the identical proposal is idempotent; conflicting view_b is rejected.
        assert!(nodes.get_mut(&1).unwrap().record_epoch_vote(2, &view_a));
        assert!(nodes.get_mut(&1).unwrap().record_epoch_vote(2, &view_a));
        assert!(!nodes.get_mut(&1).unwrap().record_epoch_vote(2, &view_b));

        // N2 votes for view_b first -> N2 rejects view_a!
        assert!(nodes.get_mut(&2).unwrap().record_epoch_vote(2, &view_b));
        assert!(!nodes.get_mut(&2).unwrap().record_epoch_vote(2, &view_a));

        // N3 votes for view_a; N4 votes for view_b -> neither view reaches quorum 3 (both get only 2 votes)!
        assert!(nodes.get_mut(&3).unwrap().record_epoch_vote(2, &view_a));
        assert!(nodes.get_mut(&4).unwrap().record_epoch_vote(2, &view_b));

        // Now verify that when N1, N2, N3 all promise view_a, view_b can get at most 1 vote (N4)
        // — mathematically impossible for both to achieve >= 3!
        let mut nodes2: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "run-vote2".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();
        let votes_a: usize = [1, 2, 3, 4]
            .into_iter()
            .filter(|&id| nodes2.get_mut(&id).unwrap().record_epoch_vote(2, &view_a))
            .count();
        let votes_b: usize = [1, 2, 3, 4]
            .into_iter()
            .filter(|&id| nodes2.get_mut(&id).unwrap().record_epoch_vote(2, &view_b))
            .count();
        assert_eq!(votes_a, 3);
        assert_eq!(votes_b, 1);
        assert!(votes_a >= MAJORITY_QUORUM && votes_b < MAJORITY_QUORUM);
    }

    /// Bug #A5 regression test:
    /// 1) After N4 is evicted at Epoch 2 and rejoins at Epoch 3, delayed Epoch-1 zombie REQUEST
    ///    from N4 is rejected with `SendRejoinRequired` while continuously-alive N3's Epoch-1
    ///    REQUEST is accepted.
    /// 2) DecisionCache replays exact original `RaReply` without mutating `reply.epoch`.
    /// 3) FIFO eviction cap `MAX_GRANTED_DECISION_CACHE` bounds `Granted` entries without ever
    ///    evicting `Deferred` entries.
    #[test]
    fn delayed_epoch1_zombie_request_rejected_after_rejoin_at_epoch3() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-a5".into(), FaultMode::FdLease, all_four());

        // N3 sends an Epoch-1 REQUEST -> N1 grants & caches REPLY(epoch = 1)
        let n3_req_ep1 = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-a5".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 3,
            receiver_id: 1,
            resource: seat,
            request_id: Uuid::new_v4(),
            request_ts: 2,
            clock: 2,
        };
        let orig_rep = n1
            .on_request(&n3_req_ep1)
            .unwrap()
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, .. } => Some(reply),
                _ => None,
            })
            .unwrap();
        assert_eq!(orig_rep.epoch, 1);

        // Epoch 2 evicts N4; Epoch 3 rejoins N4 -> member_joined_epoch[4] = 3!
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        n1.apply_epoch_change(2, m2.clone(), m2.clone(), "evict N4")
            .unwrap();
        let m3: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        n1.apply_epoch_change(3, m3, m2, "rejoin N4").unwrap();

        // Delayed pre-crash Epoch-1 zombie REQUEST from N4 MUST be rejected with SendRejoinRequired!
        let zombie_n4_ep1 = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-a5".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 4,
            receiver_id: 1,
            resource: seat,
            request_id: Uuid::new_v4(),
            request_ts: 3,
            clock: 3,
        };
        let z_acts = n1.on_request(&zombie_n4_ep1).unwrap();
        assert!(z_acts.iter().any(|a| matches!(
            a,
            Action::SendRejoinRequired {
                to: 4,
                current_epoch: 3,
                ..
            }
        )));
        assert!(!z_acts.iter().any(|a| matches!(a, Action::SendReply { .. })));

        // Continuously-alive N3's retried Epoch-1 REQUEST hits DecisionCache and replays EXACT orig_rep
        // with UNCHANGED epoch == 1!
        let replay_acts = n1.on_request(&n3_req_ep1).unwrap();
        let replayed = replay_acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply {
                    reply,
                    is_replay: true,
                } => Some(reply),
                _ => None,
            })
            .unwrap();
        assert_eq!(replayed, orig_rep);
        assert_eq!(
            replayed.epoch, 1,
            "DecisionCache must NOT mutate reply.epoch"
        );

        // Verify FIFO cap MAX_GRANTED_DECISION_CACHE evicts oldest Granted while NEVER evicting Deferred!
        let held_seat = ResourceId::new(101, 99);
        let req_hold = Uuid::new_v4();
        n1.begin(held_seat, req_hold).unwrap();
        let deferred_req = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-a5".into(),
            epoch: 3,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: held_seat,
            request_id: Uuid::new_v4(),
            request_ts: 50_000,
            clock: 50_000,
        };
        n1.on_request(&deferred_req).unwrap();

        for i in 0..(MAX_GRANTED_DECISION_CACHE + 25) {
            let r = RaRequest {
                version: PROTOCOL_VERSION,
                run_id: "run-a5".into(),
                epoch: 3,
                message_id: Uuid::new_v4(),
                msg_type: "REQUEST".into(),
                sender_id: 3,
                receiver_id: 1,
                resource: ResourceId::new(200, (i as i64) + 1),
                request_id: Uuid::new_v4(),
                request_ts: (i as u64) + 1,
                clock: (i as u64) + 1,
            };
            n1.on_request(&r).unwrap();
        }
        // Cache holds at most MAX_GRANTED_DECISION_CACHE granted entries + 1 deferred entry.
        assert_eq!(n1.decision_cache_len(), MAX_GRANTED_DECISION_CACHE + 1);
        // Deferred entry MUST still be present (retried deferred_req produces empty actions, not a new defer/reply!)
        assert!(n1.on_request(&deferred_req).unwrap().is_empty());
    }

    /// Bug #A6 regression test: `on_reply` returns `Err(RaError::EpochAhead)` when `reply.epoch > local_epoch`
    /// in `FD_LEASE`, and rejects mismatched non-zero `reply.request_ts`.
    #[test]
    fn on_reply_returns_epoch_ahead_when_reply_epoch_exceeds_local() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-a6".into(), FaultMode::FdLease, all_four());
        let req1 = Uuid::new_v4();
        let (ts1, acts) = n1.begin(seat, req1).unwrap();
        let msg_to_2 = acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 2 => Some(r.message_id),
                _ => None,
            })
            .unwrap();

        let ahead_reply = RaReply {
            version: PROTOCOL_VERSION,
            run_id: "run-a6".into(),
            epoch: 2,
            message_id: Uuid::new_v4(),
            in_reply_to: msg_to_2,
            msg_type: "REPLY".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: seat,
            request_id: req1,
            request_ts: ts1,
            clock: 5,
        };
        assert_eq!(n1.on_reply(&ahead_reply), Err(RaError::EpochAhead));
        assert_eq!(n1.clock(), 1);

        let mismatched_ts_reply = RaReply {
            epoch: 1,
            request_ts: ts1 + 99,
            ..ahead_reply
        };
        assert!(matches!(
            n1.on_reply(&mismatched_ts_reply),
            Err(RaError::InvalidEnvelope(_))
        ));
    }

    /// Bug #A7 regression test: send/receive `MAX_LAMPORT_TS` consistency, atomic headroom check
    /// before mutating `clock`/`contention_detected`, and `simulate_crash_ram_loss` clock reset.
    #[test]
    fn lamport_clock_max_boundary_consistent_between_send_and_receive() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-a7".into(), FaultMode::StrictRa, all_four());

        // Clock > MAX_LAMPORT_TS rejected as InvalidEnvelope
        let over_max = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-a7".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: seat,
            request_id: Uuid::new_v4(),
            request_ts: MAX_LAMPORT_TS + 1,
            clock: MAX_LAMPORT_TS + 1,
        };
        assert!(matches!(
            n1.on_request(&over_max),
            Err(RaError::InvalidEnvelope(_))
        ));

        // Clock == MAX_LAMPORT_TS passes envelope validation but triggers ClockOverflow atomically!
        let at_max = RaRequest {
            request_ts: MAX_LAMPORT_TS,
            clock: MAX_LAMPORT_TS,
            ..over_max.clone()
        };
        assert_eq!(n1.on_request(&at_max), Err(RaError::ClockOverflow));
        assert_eq!(n1.clock(), 0);

        // N1 is WANTED at ts = 100; incoming lower-priority request at MAX_LAMPORT_TS - 1
        // is DEFERRED (needs only +1 -> reaches MAX_LAMPORT_TS) -> succeeds!
        n1.set_clock_for_test(99);
        let req1 = Uuid::new_v4();
        let (ts1, _) = n1.begin(seat, req1).unwrap();
        assert_eq!(ts1, 100);

        // Incoming HIGHER-priority request on a DIFFERENT seat (needs +2 for receive + immediate reply)
        // with clock = MAX_LAMPORT_TS - 1 MUST fail atomically with ClockOverflow (clock & contention untouched)!
        let immediate_overflow = RaRequest {
            resource: ResourceId::new(101, 6),
            request_ts: MAX_LAMPORT_TS - 1,
            clock: MAX_LAMPORT_TS - 1,
            ..over_max.clone()
        };
        assert_eq!(
            n1.on_request(&immediate_overflow),
            Err(RaError::ClockOverflow)
        );
        assert_eq!(n1.clock(), 100);

        // Same MAX_LAMPORT_TS - 1 on the SAME seat is DEFERRED (needs only +1) -> succeeds cleanly!
        let deferred_at_max_minus_1 = RaRequest {
            resource: seat,
            request_ts: MAX_LAMPORT_TS - 1,
            clock: MAX_LAMPORT_TS - 1,
            ..over_max
        };
        let def_acts = n1.on_request(&deferred_at_max_minus_1).unwrap();
        assert!(def_acts.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::ReplyDeferred,
                ..
            }
        )));
        assert_eq!(n1.clock(), MAX_LAMPORT_TS);

        // simulate_crash_ram_loss truthfully resets Lamport clock to 0!
        n1.simulate_crash_ram_loss();
        assert_eq!(n1.clock(), 0);
    }

    /// Bug #A8 regression test: deferred requests from two different peers sharing the exact same
    /// `request_id` UUID do not overwrite each other.
    #[test]
    fn deferred_requests_from_different_senders_with_same_uuid_do_not_collide() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-a8-def".into(), FaultMode::StrictRa, all_four());

        let req1 = Uuid::new_v4();
        let (_, acts) = n1.begin(seat, req1).unwrap();
        for a in acts {
            if let Action::SendRequest(r) = a {
                n1.on_reply(&RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: "run-a8-def".into(),
                    epoch: 1,
                    message_id: Uuid::new_v4(),
                    in_reply_to: r.message_id,
                    msg_type: "REPLY".into(),
                    sender_id: r.receiver_id,
                    receiver_id: 1,
                    resource: seat,
                    request_id: req1,
                    request_ts: r.request_ts,
                    clock: 2,
                })
                .unwrap();
            }
        }
        n1.try_enter(seat, req1).unwrap();

        let shared_uuid = Uuid::new_v4();
        let req_from_2 = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-a8-def".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: seat,
            request_id: shared_uuid,
            request_ts: 10,
            clock: 10,
        };
        let req_from_3 = RaRequest {
            message_id: Uuid::new_v4(),
            sender_id: 3,
            request_ts: 11,
            clock: 11,
            ..req_from_2.clone()
        };

        n1.on_request(&req_from_2).unwrap();
        n1.on_request(&req_from_3).unwrap();
        assert_eq!(n1.resource(&seat).unwrap().deferred.len(), 2);

        let fin_acts = n1.finish(seat, req1).unwrap();
        let receivers: BTreeSet<NodeId> = fin_acts
            .into_iter()
            .filter_map(|a| match a {
                Action::SendReply { reply, .. } => Some(reply.receiver_id),
                _ => None,
            })
            .collect();
        assert_eq!(receivers, [2, 3].into_iter().collect());
    }

    /// Bug #A8 regression test: `STRICT_RA` rejects non-member senders and mismatched epochs.
    #[test]
    fn strict_ra_rejects_non_member_and_wrong_epoch_request() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-strict".into(), FaultMode::StrictRa, [1, 2, 3]);

        let non_member_req = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-strict".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 4,
            receiver_id: 1,
            resource: seat,
            request_id: Uuid::new_v4(),
            request_ts: 1,
            clock: 1,
        };
        assert!(matches!(
            n1.on_request(&non_member_req),
            Err(RaError::InvalidEnvelope(_))
        ));

        let wrong_epoch_req = RaRequest {
            sender_id: 2,
            epoch: 2,
            ..non_member_req
        };
        assert!(matches!(
            n1.on_request(&wrong_epoch_req),
            Err(RaError::InvalidEnvelope(_))
        ));
    }

    #[test]
    fn abort_held_on_lease_expired_releases_and_flushes_deferred() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-lease".into(), FaultMode::FdLease, all_four());
        let req1 = Uuid::new_v4();
        let (_, acts) = n1.begin(seat, req1).unwrap();
        for a in acts {
            if let Action::SendRequest(r) = a {
                n1.on_reply(&RaReply {
                    version: PROTOCOL_VERSION,
                    run_id: "run-lease".into(),
                    epoch: 1,
                    message_id: Uuid::new_v4(),
                    in_reply_to: r.message_id,
                    msg_type: "REPLY".into(),
                    sender_id: r.receiver_id,
                    receiver_id: 1,
                    resource: seat,
                    request_id: req1,
                    request_ts: r.request_ts,
                    clock: 2,
                })
                .unwrap();
            }
        }
        n1.try_enter(seat, req1).unwrap();

        // Defer N2 while HELD
        let req2 = RaRequest {
            version: PROTOCOL_VERSION,
            run_id: "run-lease".into(),
            epoch: 1,
            message_id: Uuid::new_v4(),
            msg_type: "REQUEST".into(),
            sender_id: 2,
            receiver_id: 1,
            resource: seat,
            request_id: Uuid::new_v4(),
            request_ts: 5,
            clock: 5,
        };
        n1.on_request(&req2).unwrap();
        assert_eq!(n1.resource(&seat).unwrap().deferred.len(), 1);

        let abort_acts = n1.abort_held_on_lease_expired(seat, req1).unwrap();
        assert_eq!(n1.resource(&seat).unwrap().state, State::Released);
        assert!(abort_acts.iter().any(|a| matches!(
            a,
            Action::EmitEvent {
                kind: EventKind::LeaseExpired,
                resource: Some(r),
                ..
            } if *r == seat
        )));
        assert!(abort_acts.iter().any(|a| matches!(
            a,
            Action::SendReply { reply, is_replay: false } if reply.receiver_id == 2 && reply.in_reply_to == req2.message_id
        )));
    }

    /// Scenario C / TC22: Node crashes while `WANTED` after deferring a lower-priority waiter;
    /// surviving majority advances Epoch via 2-phase consensus and waiter immediately unblocks!
    #[test]
    fn fd_lease_crash_while_wanted_unblocks_waiter_tc22() {
        let seat = ResourceId::new(101, 5);
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "tc22".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        // Both N1 and N2 call begin(seat) at ts = 1 -> N1 has higher priority (1,1) < (1,2)
        let req1 = Uuid::new_v4();
        let req2 = Uuid::new_v4();
        let (_, a1) = nodes.get_mut(&1).unwrap().begin(seat, req1).unwrap();
        let (_, a2) = nodes.get_mut(&2).unwrap().begin(seat, req2).unwrap();

        // Deliver N2's REQUESTs to N1, N3, N4 -> N1 DEFERS N2 (still WANTED!), N3 & N4 reply to N2
        for a in a2 {
            if let Action::SendRequest(r) = a {
                for ra in nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap()
                {
                    if let Action::SendReply { reply, .. } = ra {
                        nodes.get_mut(&2).unwrap().on_reply(&reply).unwrap();
                    }
                }
            }
        }
        // Keep N1 WANTED (do not deliver N1's requests yet so N1 is strictly WANTED, not HELD)
        let _ = a1;
        assert_eq!(nodes[&1].resource(&seat).unwrap().state, State::Wanted);
        assert_eq!(nodes[&2].resource(&seat).unwrap().state, State::Wanted);
        assert_eq!(
            nodes
                .get_mut(&2)
                .unwrap()
                .try_enter(seat, req2)
                .unwrap_err(),
            RaError::NotReadyToEnter
        );

        // N1 crashes while WANTED! Surviving majority {2,3,4} run 2-phase consensus for Epoch 2
        nodes.get_mut(&1).unwrap().simulate_crash_ram_loss();
        let m2: BTreeSet<NodeId> = [2, 3, 4].into_iter().collect();
        let (_, emitted) = run_two_phase_epoch_consensus(
            &mut nodes,
            &[2, 3, 4],
            2,
            &m2,
            "N1 crashed while WANTED",
        )
        .unwrap();

        assert!(emitted[&2].iter().any(|a| matches!(
            a,
            Action::NotifyReady {
                resource,
                request_id
            } if *resource == seat && *request_id == req2
        )));
        let entered = nodes.get_mut(&2).unwrap().try_enter(seat, req2).unwrap();
        assert_eq!(entered.entered_epoch, 2);
        assert!(nodes[&2].is_holding_all(&[seat], req2));
        nodes.get_mut(&2).unwrap().finish(seat, req2).unwrap();
    }

    #[test]
    fn fd_lease_epoch_change_unblocks_and_rejoin_4_steps_syncs_clock() {
        let res = ResourceId::new(101, 5);
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "run-fd".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        let req_id = Uuid::new_v4();
        let (_, acts) = nodes.get_mut(&1).unwrap().begin(res, req_id).unwrap();
        for a in acts {
            if let Action::SendRequest(r) = a {
                if r.receiver_id == 2 || r.receiver_id == 3 {
                    nodes
                        .get_mut(&1)
                        .unwrap()
                        .on_reply(&RaReply {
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
        assert!(nodes.get_mut(&1).unwrap().try_enter(res, req_id).is_err());

        // Epoch 2 excludes N4 via 2-phase consensus -> N1 immediately unblocks!
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        let (_, evs_map) =
            run_two_phase_epoch_consensus(&mut nodes, &[1, 2, 3], 2, &m2, "N4 crashed").unwrap();
        assert!(evs_map[&1]
            .iter()
            .any(|a| matches!(a, Action::NotifyReady { .. })));
        assert!(nodes.get_mut(&1).unwrap().try_enter(res, req_id).is_ok());

        // Dynamic Re-join: N4 restarts at clock 0 while N1 is WANTED on res2
        let res2 = ResourceId::new(101, 6);
        nodes
            .get_mut(&1)
            .unwrap()
            .begin(res2, Uuid::new_v4())
            .unwrap();
        nodes.get_mut(&4).unwrap().simulate_crash_ram_loss();
        nodes.get_mut(&4).unwrap().begin_rejoin();
        let nonce = nodes[&4].membership().rejoin_nonce;
        assert!(!nodes[&4].membership().is_synced);
        assert_eq!(
            nodes
                .get_mut(&4)
                .unwrap()
                .begin(res2, Uuid::new_v4())
                .unwrap_err(),
            RaError::NotSynced
        );

        // Before 2-phase Join consensus, handle_peer_join returns MemberNotInActiveEpoch!
        assert_eq!(
            nodes
                .get_mut(&1)
                .unwrap()
                .handle_peer_join(4, nonce)
                .unwrap_err(),
            RaError::MemberNotInActiveEpoch
        );

        // Alive majority {1,2,3} run 2-phase Join consensus to re-add N4 at Epoch 3
        let m3: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        run_two_phase_epoch_consensus(&mut nodes, &[1, 2, 3], 3, &m3, "N4 rejoined").unwrap();

        let (ack1, acts1) = nodes
            .get_mut(&1)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        let (ack2, _) = nodes
            .get_mut(&2)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        let (ack3, _) = nodes
            .get_mut(&3)
            .unwrap()
            .handle_peer_join(4, nonce)
            .unwrap();
        assert!(acts1.iter().any(
            |a| matches!(a, Action::SendRequest(r) if r.receiver_id == 4 && r.resource == res2)
        ));
        let catchup_req = acts1
            .iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            nodes
                .get_mut(&4)
                .unwrap()
                .on_request(&catchup_req)
                .unwrap_err(),
            RaError::EpochAhead
        );
        assert_eq!(nodes[&4].decision_cache_len(), 0);

        // N4 needs all 3 peers {1,2,3} to ACK for {1,2,3,4}
        nodes.get_mut(&4).unwrap().on_join_ack(&ack1).unwrap();
        assert!(!nodes[&4].membership().is_synced);
        nodes.get_mut(&4).unwrap().on_join_ack(&ack2).unwrap();
        assert!(!nodes[&4].membership().is_synced);
        nodes.get_mut(&4).unwrap().on_join_ack(&ack3).unwrap();
        assert!(nodes[&4].membership().is_synced);
        assert!(nodes[&4].clock() > ack1.clock);
    }

    #[test]
    fn excluded_node_loses_majority_and_cannot_get_reply_or_enter_cs() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-1".into(), FaultMode::FdLease, all_four());

        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        n1.apply_epoch_change(2, m2.clone(), m2.clone(), "exclude N4")
            .unwrap();
        n4.apply_epoch_change(2, m2.clone(), m2, "exclude N4")
            .unwrap();

        assert!(!n4.membership().is_synced);
        assert!(!n4.membership().has_majority(4));
        assert_eq!(
            n4.begin(res, Uuid::new_v4()).unwrap_err(),
            RaError::NotSynced
        );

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

        let minority: BTreeSet<NodeId> = [1, 2].into_iter().collect();
        assert_eq!(
            n1.apply_epoch_change(3, minority.clone(), minority, "split 2-2"),
            Err(RaError::MinorityBlocked)
        );
        assert_eq!(n1.membership().epoch, 2);
    }

    #[test]
    fn apply_epoch_change_adds_rejoined_peer_to_pending_and_emits_catchup() {
        let res = ResourceId::new(101, 5);
        let mut n2 = RaEngine::new(2, "run-1".into(), FaultMode::FdLease, all_four());
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        n2.apply_epoch_change(2, m2.clone(), m2.clone(), "exclude N4")
            .unwrap();

        let req_id = Uuid::new_v4();
        n2.begin(res, req_id).unwrap();
        assert_eq!(
            n2.resource(&res)
                .unwrap()
                .active
                .as_ref()
                .unwrap()
                .pending
                .len(),
            2
        );

        let m3: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        let acts = n2.apply_epoch_change(3, m3, m2, "N4 rejoined").unwrap();
        assert!(n2
            .resource(&res)
            .unwrap()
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
        let res = ResourceId::new(101, 5);
        let mut off = RaEngine::new(1, "run-off".into(), FaultMode::RaOff, all_four());
        assert_eq!(
            off.begin(res, Uuid::new_v4()).unwrap_err(),
            RaError::RaDisabled
        );

        let mut n1 = RaEngine::new(1, "run-1".into(), FaultMode::StrictRa, all_four());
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
        assert_eq!(n1.resource(&res).unwrap().deferred.len(), 1);
        let cancel_acts = n1.cancel_wanted(res, req_id).unwrap();
        assert_eq!(n1.resource(&res).unwrap().state, State::Released);
        assert!(cancel_acts
            .iter()
            .any(|a| matches!(a, Action::SendReply { reply, .. } if reply.receiver_id == 2)));
    }

    /// Verifies exact Ricart-Agrawala `2 * (N - 1) = 6` logical message complexity per CS
    /// (`12` unique REQUESTs + `12` unique REPLYs = `24` logical messages for 4-way contention!).
    #[test]
    fn in_memory_4_node_oracle_verifies_exact_2_n_minus_1_message_complexity() {
        let seat = ResourceId::new(101, 5);
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "msg-complexity".into(), FaultMode::StrictRa, all_four()),
                )
            })
            .collect();

        let mut req_q: VecDeque<RaRequest> = VecDeque::new();
        let mut rep_q: VecDeque<RaReply> = VecDeque::new();
        let mut unique_req_ids: HashSet<Uuid> = HashSet::new();
        let mut unique_rep_ids: HashSet<Uuid> = HashSet::new();
        let mut active_reqs: HashMap<NodeId, Uuid> = HashMap::new();

        for id in all_four() {
            let rid = Uuid::new_v4();
            active_reqs.insert(id, rid);
            let (_, acts) = nodes.get_mut(&id).unwrap().begin(seat, rid).unwrap();
            for a in acts {
                if let Action::SendRequest(r) = a {
                    unique_req_ids.insert(r.message_id);
                    req_q.push_back(r);
                }
            }
        }

        let mut in_cs: HashSet<NodeId> = HashSet::new();
        let mut completed_order: Vec<NodeId> = Vec::new();
        let mut guard = 0usize;

        while (!req_q.is_empty() || !rep_q.is_empty() || !in_cs.is_empty()) && guard < 500 {
            guard += 1;
            if let Some(r) = req_q.pop_front() {
                for a in nodes
                    .get_mut(&r.receiver_id)
                    .unwrap()
                    .on_request(&r)
                    .unwrap()
                {
                    if let Action::SendReply { reply, is_replay } = a {
                        assert!(!is_replay);
                        unique_rep_ids.insert(reply.message_id);
                        rep_q.push_back(reply);
                    }
                }
                continue;
            }
            if let Some(rep) = rep_q.pop_front() {
                for a in nodes
                    .get_mut(&rep.receiver_id)
                    .unwrap()
                    .on_reply(&rep)
                    .unwrap()
                {
                    if let Action::NotifyReady {
                        resource,
                        request_id,
                    } = a
                    {
                        nodes
                            .get_mut(&rep.receiver_id)
                            .unwrap()
                            .try_enter(resource, request_id)
                            .unwrap();
                        in_cs.insert(rep.receiver_id);
                        assert!(in_cs.len() <= 1, "Mutual exclusion violation!");
                    }
                }
                continue;
            }
            if let Some(&holder) = in_cs.iter().next() {
                let fin = nodes
                    .get_mut(&holder)
                    .unwrap()
                    .finish(seat, active_reqs[&holder])
                    .unwrap();
                in_cs.remove(&holder);
                completed_order.push(holder);
                for a in fin {
                    if let Action::SendReply { reply, is_replay } = a {
                        assert!(!is_replay);
                        unique_rep_ids.insert(reply.message_id);
                        rep_q.push_back(reply);
                    }
                }
            }
        }

        assert_eq!(completed_order, vec![1, 2, 3, 4]);
        assert_eq!(unique_req_ids.len(), 12, "4 * (N-1) = 12 unique REQUESTs");
        assert_eq!(unique_rep_ids.len(), 12, "4 * (N-1) = 12 unique REPLYs");
        assert_eq!(
            unique_req_ids.len() + unique_rep_ids.len(),
            24,
            "Exact 2*(N-1) = 6 logical messages per CS -> 24 total for 4-way contention"
        );
    }

    /// Seeded deterministic 4-node in-memory oracle with message reordering & duplication!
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
                            let _ = nodes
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
        let members = all_four();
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
        assert_eq!(nodes[&2].resource(&res).unwrap().state, State::Held);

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

        let (_, emitted) = run_two_phase_epoch_consensus(
            &mut nodes,
            &[1, 3, 4],
            2,
            &new_members,
            "N2 crashed while HELD",
        )
        .unwrap();
        for (id, acts) in emitted {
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
                if nodes[&winner].resource(&res).unwrap().state == State::Wanted {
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

    /// Seeded 4-node FD_LEASE oracle testing crash + 2-phase epoch exclusion + 2-phase Dynamic Re-join + contention.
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

        // Phase 1: N4 crashes and is excluded at Epoch 2 via 2-phase consensus
        let m2: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
        nodes.get_mut(&4).unwrap().simulate_crash_ram_loss();
        run_two_phase_epoch_consensus(&mut nodes, &[1, 2, 3], 2, &m2, "N4 dead").unwrap();

        let r1 = Uuid::new_v4();
        let r2 = Uuid::new_v4();
        let (_, a1) = nodes.get_mut(&1).unwrap().begin(res, r1).unwrap();
        let (_, a2) = nodes.get_mut(&2).unwrap().begin(res, r2).unwrap();

        // Phase 2: Before N1/N2 finish, N4 revives and joins via 2-phase consensus + 4-step Dynamic Re-join!
        nodes.get_mut(&4).unwrap().begin_rejoin();
        let nonce4 = nodes[&4].membership().rejoin_nonce;

        let mut req_queue: VecDeque<RaRequest> = VecDeque::new();
        let mut rep_queue: VecDeque<RaReply> = VecDeque::new();
        for a in a1.into_iter().chain(a2) {
            if let Action::SendRequest(r) = a {
                req_queue.push_back(r);
            }
        }

        let m3: BTreeSet<NodeId> = [1, 2, 3, 4].into_iter().collect();
        let (_, join_ep_acts) =
            run_two_phase_epoch_consensus(&mut nodes, &[1, 2, 3], 3, &m3, "N4 rejoined").unwrap();
        for acts in join_ep_acts.into_values() {
            for a in acts {
                if let Action::SendRequest(r) = a {
                    req_queue.push_back(r);
                }
            }
        }

        // All 3 alive peers {1,2,3} respond to JOIN(4, nonce4) -> deliver JOIN_ACKs then catch-up REQUESTs
        let mut join_acks = Vec::new();
        for &peer in &[1u32, 2, 3] {
            let (ack, acts) = nodes
                .get_mut(&peer)
                .unwrap()
                .handle_peer_join(4, nonce4)
                .unwrap();
            join_acks.push(ack);
            for a in acts {
                if let Action::SendRequest(r) = a {
                    req_queue.push_back(r);
                }
            }
        }
        for ack in &join_acks {
            nodes.get_mut(&4).unwrap().on_join_ack(ack).unwrap();
        }
        assert!(nodes[&4].membership().is_synced);
        assert_eq!(
            nodes[&4].membership().epoch_voters,
            [1, 2, 3].into_iter().collect()
        );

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

        for _ in 0..400 {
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
                        let entered = nodes
                            .get_mut(&rep.receiver_id)
                            .unwrap()
                            .try_enter(resource, request_id)
                            .unwrap();
                        in_cs.insert(rep.receiver_id);
                        assert!(in_cs.len() <= 1, "FD_LEASE Mutual Exclusion violation!");
                        assert!(
                            entered.fencing_token > last_fencing,
                            "Fencing token must strictly increase!"
                        );
                        last_fencing = entered.fencing_token;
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

    /// Multi-round randomized FD_LEASE oracle combining:
    /// - packet reordering & packet duplication
    /// - cyclic overlapping multi-seat batches `{A1,A2}`, `{A2,A3}`, `{A3,A1}`
    /// - node crash + 2-phase eviction + 2-phase rejoin + fast crash-restart before eviction
    ///
    /// Asserts ZERO mutual exclusion violations across every seat and every round!
    #[test]
    fn randomized_multi_round_fd_lease_oracle_with_crash_rejoin_and_cyclic_batches() {
        let mut nodes: HashMap<NodeId, RaEngine> = all_four()
            .into_iter()
            .map(|id| {
                (
                    id,
                    RaEngine::new(id, "rand-fd".into(), FaultMode::FdLease, all_four()),
                )
            })
            .collect();

        #[derive(Clone)]
        enum Wire {
            Req(RaRequest),
            Rep(RaReply),
        }

        let mut seed: u64 = 0xD157_C1AE_9876_5432;
        let mut next_rand = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 33) as usize
        };

        let s1 = ResourceId::new(101, 1);
        let s2 = ResourceId::new(101, 2);
        let s3 = ResourceId::new(101, 3);
        let s4 = ResourceId::new(101, 4);

        let cyclic_batches: HashMap<NodeId, Vec<ResourceId>> = [
            (1, vec![s1, s2]),
            (2, vec![s2, s3]),
            (3, vec![s3, s1]),
            (4, vec![s1, s4]),
        ]
        .into_iter()
        .collect();

        let mut current_epoch: u64 = 1;
        let mut total_completed_batches = 0usize;

        for round in 0..4u32 {
            let mut net: VecDeque<Wire> = VecDeque::new();
            let mut active_batches: HashMap<NodeId, (Uuid, Vec<ResourceId>)> = HashMap::new();
            let mut in_cs: HashMap<ResourceId, HashSet<NodeId>> = HashMap::new();
            let mut held_batches: Vec<NodeId> = Vec::new();
            let mut completed_in_round: HashSet<NodeId> = HashSet::new();

            // Submit cyclic overlapping multi-seat batches on all currently synced nodes
            for &id in &all_four() {
                let batch = cyclic_batches[&id].clone();
                let rid = Uuid::new_v4();
                let (_, acts) = nodes
                    .get_mut(&id)
                    .unwrap()
                    .begin_batch(&batch, rid)
                    .unwrap();
                active_batches.insert(id, (rid, batch));
                for a in acts {
                    if let Action::SendRequest(r) = a {
                        net.push_back(Wire::Req(r.clone()));
                        if next_rand() % 3 == 0 {
                            net.push_back(Wire::Req(r));
                        }
                    }
                }
            }

            // Round-specific fault injection!
            let mut fault_injected = false;
            let mut crash_target: Option<NodeId> = None;

            let mut steps = 0usize;
            while steps < 4000 {
                steps += 1;

                // Inject a mid-flight fault once some messages have been delivered
                if !fault_injected && steps == 6 {
                    fault_injected = true;
                    match round {
                        1 => {
                            // Round 1: N4 crashes mid-contention, evicted via 2-phase consensus,
                            // then rejoins via 2-phase consensus in next epoch!
                            let victim = 4;
                            crash_target = Some(victim);
                            nodes.get_mut(&victim).unwrap().simulate_crash_ram_loss();
                            active_batches.remove(&victim);
                            held_batches.retain(|&id| id != victim);
                            for set in in_cs.values_mut() {
                                set.remove(&victim);
                            }

                            current_epoch += 1;
                            let m_evict: BTreeSet<NodeId> = [1, 2, 3].into_iter().collect();
                            let (_, ev_acts) = run_two_phase_epoch_consensus(
                                &mut nodes,
                                &[1, 2, 3],
                                current_epoch,
                                &m_evict,
                                "round1 evict N4",
                            )
                            .unwrap();
                            for acts in ev_acts.into_values() {
                                for a in acts {
                                    if let Action::SendRequest(r) = a {
                                        net.push_back(Wire::Req(r));
                                    }
                                }
                            }
                        }
                        2 => {
                            // Round 2: Fast crash-restart of N3 BEFORE T_suspect (no eviction!)
                            let victim = 3;
                            nodes.get_mut(&victim).unwrap().simulate_crash_ram_loss();
                            active_batches.remove(&victim);
                            held_batches.retain(|&id| id != victim);
                            for set in in_cs.values_mut() {
                                set.remove(&victim);
                            }

                            nodes.get_mut(&victim).unwrap().begin_rejoin();
                            let nonce = nodes[&victim].membership().rejoin_nonce;
                            let mut acks = Vec::new();
                            for &peer in &[1u32, 2, 4] {
                                let (ack, acts) = nodes
                                    .get_mut(&peer)
                                    .unwrap()
                                    .handle_peer_join(victim, nonce)
                                    .unwrap();
                                acks.push(ack);
                                // Also simulate duplicate JOIN retry with SAME nonce (#A3)!
                                let (_, retry_acts) = nodes
                                    .get_mut(&peer)
                                    .unwrap()
                                    .handle_peer_join(victim, nonce)
                                    .unwrap();
                                for a in acts.into_iter().chain(retry_acts) {
                                    if let Action::SendRequest(r) = a {
                                        net.push_back(Wire::Req(r));
                                    }
                                }
                            }
                            for ack in &acks {
                                nodes.get_mut(&victim).unwrap().on_join_ack(ack).unwrap();
                            }
                            assert!(nodes[&victim].membership().is_synced);

                            // Rejoined N3 immediately contends on its cyclic batch too!
                            let rid = Uuid::new_v4();
                            let batch = cyclic_batches[&victim].clone();
                            let (_, acts) = nodes
                                .get_mut(&victim)
                                .unwrap()
                                .begin_batch(&batch, rid)
                                .unwrap();
                            active_batches.insert(victim, (rid, batch));
                            for a in acts {
                                if let Action::SendRequest(r) = a {
                                    net.push_back(Wire::Req(r));
                                }
                            }
                        }
                        _ => {}
                    }
                }

                // Try entering CS on any ready node whose batch has all REPLYs
                let candidate_ids: Vec<NodeId> = active_batches.keys().copied().collect();
                for id in candidate_ids {
                    if held_batches.contains(&id) {
                        continue;
                    }
                    let (rid, ref batch) = active_batches[&id];
                    if nodes
                        .get_mut(&id)
                        .unwrap()
                        .try_enter_batch(batch, rid)
                        .is_ok()
                    {
                        held_batches.push(id);
                        for &r in batch {
                            let entry = in_cs.entry(r).or_default();
                            entry.insert(id);
                            assert!(
                                entry.len() <= 1,
                                "VIOLATION in round {round} on {:?}: {:?}",
                                r,
                                entry
                            );
                        }
                    }
                }

                // Exit a random HELD batch
                if !held_batches.is_empty() && (net.is_empty() || next_rand() % 3 == 0) {
                    let h_idx = next_rand() % held_batches.len();
                    let holder = held_batches.remove(h_idx);
                    let (rid, batch) = active_batches.remove(&holder).unwrap();
                    let fin = nodes.get_mut(&holder).unwrap().finish_batch(&batch, rid);
                    for &r in &batch {
                        in_cs.get_mut(&r).unwrap().remove(&holder);
                    }
                    completed_in_round.insert(holder);
                    total_completed_batches += 1;
                    for a in fin {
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
                        if Some(r.receiver_id) == crash_target {
                            continue;
                        }
                        if let Ok(acts) = nodes.get_mut(&r.receiver_id).unwrap().on_request(&r) {
                            for a in acts {
                                if let Action::SendReply { reply, .. } = a {
                                    net.push_back(Wire::Rep(reply.clone()));
                                    if next_rand() % 4 == 0 {
                                        net.push_back(Wire::Rep(reply));
                                    }
                                }
                            }
                        }
                    }
                    Wire::Rep(rep) => {
                        if Some(rep.receiver_id) == crash_target {
                            continue;
                        }
                        let _ = nodes.get_mut(&rep.receiver_id).unwrap().on_reply(&rep);
                    }
                }
            }

            // Every non-crashed participant MUST complete its cyclic batch (zero deadlock!)
            let expected_done: usize = if crash_target.is_some() { 3 } else { 4 };
            assert_eq!(
                completed_in_round.len(),
                expected_done,
                "All surviving cyclic batch waiters must finish in round {round}!"
            );

            // If N4 was evicted in round 1, rejoin it cleanly via 2-phase consensus before round 2
            if let Some(victim) = crash_target {
                nodes.get_mut(&victim).unwrap().begin_rejoin();
                let nonce = nodes[&victim].membership().rejoin_nonce;
                current_epoch += 1;
                let m_all: BTreeSet<NodeId> = all_four().into_iter().collect();
                run_two_phase_epoch_consensus(
                    &mut nodes,
                    &[1, 2, 3],
                    current_epoch,
                    &m_all,
                    "rejoin victim",
                )
                .unwrap();
                for &peer in &[1u32, 2, 3] {
                    let (ack, _) = nodes
                        .get_mut(&peer)
                        .unwrap()
                        .handle_peer_join(victim, nonce)
                        .unwrap();
                    nodes.get_mut(&victim).unwrap().on_join_ack(&ack).unwrap();
                }
                assert!(nodes[&victim].membership().is_synced);
            }
        }

        assert_eq!(total_completed_batches, 4 + 3 + 4 + 4);
    }

    #[test]
    fn batch_ra_disjoint_groups_enter_concurrently_and_overlapping_groups_serialize() {
        let g1 = [ResourceId::new(101, 1), ResourceId::new(101, 2)];
        let g2 = [ResourceId::new(101, 2), ResourceId::new(101, 3)];
        let g3 = [ResourceId::new(101, 9), ResourceId::new(101, 10)];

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

        assert!(nodes.get_mut(&1).unwrap().try_enter_batch(&g1, id1).is_ok());
        assert!(nodes.get_mut(&3).unwrap().try_enter_batch(&g3, id3).is_ok());
        assert_eq!(
            nodes
                .get_mut(&2)
                .unwrap()
                .try_enter_batch(&g2, id2)
                .unwrap_err(),
            RaError::NotReadyToEnter
        );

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

        let m2: BTreeSet<NodeId> = [1, 3, 4].into_iter().collect();
        assert_eq!(
            strict_nodes
                .get_mut(&1)
                .unwrap()
                .apply_epoch_change(2, m2.clone(), m2, "ignored in STRICT_RA")
                .unwrap_err(),
            RaError::InvalidMode
        );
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
                .handle_peer_join(2, None)
                .unwrap_err(),
            RaError::InvalidMode
        );
    }

    #[test]
    fn batch_ra_full_room_40_seats_succeeds_atomically() {
        let members: BTreeSet<NodeId> = all_four().into_iter().collect();
        let mut nodes: BTreeMap<NodeId, RaEngine> = all_four()
            .into_iter()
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
        assert_eq!(req_actions.len(), 40 * 4);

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

        let entered = nodes
            .get_mut(&1)
            .unwrap()
            .try_enter_batch(&all_40, req_id)
            .unwrap();
        assert_eq!(entered.entered_epoch, 1);
        assert!(entered.fencing_token > 0);
        assert_eq!(entered.actions.len(), 40);
        assert!(nodes[&1].is_holding_all(&all_40, req_id));

        let fin_acts = nodes.get_mut(&1).unwrap().finish_batch(&all_40, req_id);
        assert_eq!(fin_acts.len(), 40);
        for res in &all_40 {
            assert_eq!(nodes[&1].resource(res).unwrap().state, State::Released);
        }
    }

    #[test]
    fn strict_ra_revived_after_crash_stays_unsynced_and_peers_stay_hung() {
        let res = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n2 = RaEngine::new(2, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n3 = RaEngine::new(3, "run-strict-hang".into(), FaultMode::StrictRa, all_four());
        let mut n4 = RaEngine::new(4, "run-strict-hang".into(), FaultMode::StrictRa, all_four());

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

        n1.simulate_crash_ram_loss();
        assert!(!n1.membership().is_synced);
        assert_eq!(n1.clock(), 0);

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

    #[test]
    fn in_flight_pre_crash_request_racing_with_catchup_message_id_does_not_deadlock() {
        let seat = ResourceId::new(101, 5);
        let mut n1 = RaEngine::new(1, "run-race".into(), FaultMode::FdLease, all_four());
        let mut n4 = RaEngine::new(4, "run-race".into(), FaultMode::FdLease, all_four());

        let req1 = Uuid::new_v4();
        let (_, acts1) = n1.begin(seat, req1).unwrap();
        let req_m_old = acts1
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r),
                _ => None,
            })
            .unwrap();

        // N4 fast-crashes & restarts BEFORE req_m_old arrives at N4
        n4.simulate_crash_ram_loss();
        n4.begin_rejoin();
        let nonce = n4.membership().rejoin_nonce;
        let (ack1, catchup_acts) = n1.handle_peer_join(4, nonce).unwrap();
        let req_m_new = catchup_acts
            .into_iter()
            .find_map(|a| match a {
                Action::SendRequest(r) if r.receiver_id == 4 => Some(r),
                _ => None,
            })
            .unwrap();
        assert_ne!(req_m_old.message_id, req_m_new.message_id);

        // N4 finishes syncing
        n4.on_join_ack(&ack1).unwrap();
        let mut ack2 = ack1.clone();
        ack2.sender_id = 2;
        n4.on_join_ack(&ack2).unwrap();
        let mut ack3 = ack1.clone();
        ack3.sender_id = 3;
        n4.on_join_ack(&ack3).unwrap();
        assert!(n4.membership().is_synced);

        // Race: stale in-flight M_old arrives at revived N4 BEFORE catch-up M_new!
        let old_reply = n4
            .on_request(&req_m_old)
            .unwrap()
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply { reply, .. } => Some(reply),
                _ => None,
            })
            .unwrap();
        assert_eq!(old_reply.in_reply_to, req_m_old.message_id);
        // N1 rejects reply to M_old
        assert!(n1.on_reply(&old_reply).unwrap().is_empty());

        // Now catch-up M_new arrives at N4 -> N4 issues matching REPLY(in_reply_to = M_new)!
        let new_reply = n4
            .on_request(&req_m_new)
            .unwrap()
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply {
                    reply,
                    is_replay: false,
                } => Some(reply),
                _ => None,
            })
            .unwrap();
        assert_eq!(new_reply.in_reply_to, req_m_new.message_id);

        // Retry of M_new replays exact new_reply with is_replay = true!
        let replayed = n4
            .on_request(&req_m_new)
            .unwrap()
            .into_iter()
            .find_map(|a| match a {
                Action::SendReply {
                    reply,
                    is_replay: true,
                } => Some(reply),
                _ => None,
            })
            .unwrap();
        assert_eq!(replayed, new_reply);

        // N1 accepts new_reply cleanly (NO deadlock)!
        let on_rep = n1.on_reply(&new_reply).unwrap();
        assert_eq!(on_rep.len(), 1);
        assert!(n1
            .resource(&seat)
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .received
            .contains(&4));
    }
}

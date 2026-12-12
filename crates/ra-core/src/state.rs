use serde_json::Value;
use shared::{EventKind, NodeId, RaReply, RaRequest, RaStateLabel, ResourceId};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Released,
    Wanted,
    Held,
}

impl From<State> for RaStateLabel {
    fn from(s: State) -> Self {
        match s {
            State::Released => RaStateLabel::Released,
            State::Wanted => RaStateLabel::Wanted,
            State::Held => RaStateLabel::Held,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ActiveRequest {
    pub id: Uuid,
    pub ts: u64,
    /// Epoch in which this request was originally created (for validating in-flight replies
    /// from continuously-alive peers across epoch transitions).
    pub origin_epoch: u64,
    /// Latest epoch in which this request is active.
    pub epoch: u64,
    pub message_ids: HashMap<NodeId, Uuid>,
    /// Distinct peers that still owe us a REPLY (never a raw integer counter).
    pub pending: HashSet<NodeId>,
    pub received: HashSet<NodeId>,
    /// True if this seat encountered competing peer REQUESTs (trùng ghế) vs clean Fast-Path.
    pub contention_detected: bool,
}

#[derive(Debug, Clone)]
pub struct DeferredRequest {
    pub sender: NodeId,
    pub request_id: Uuid,
    pub request_ts: u64,
    pub message_id: Uuid,
    pub epoch: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ResourceState {
    pub state: Option<State>,
    pub active: Option<ActiveRequest>,
    pub deferred: HashMap<Uuid, DeferredRequest>,
}

impl ResourceState {
    pub fn current_state(&self) -> State {
        self.state.unwrap_or(State::Released)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DecisionKey {
    pub run_id: String,
    pub sender_id: NodeId,
    pub request_id: Uuid,
    pub resource: ResourceId,
}

#[derive(Debug, Clone)]
pub enum DecisionEntry {
    Deferred(DeferredRequest),
    /// Exact original RaReply stored so duplicate REQUEST retries replay identically.
    Granted(RaReply),
}

#[derive(Debug, Clone)]
pub enum Action {
    SendRequest(RaRequest),
    /// `is_replay == true` when served from DecisionCache so transport does not emit a
    /// duplicate `EventKind::ReplySent` telemetry event.
    SendReply {
        reply: RaReply,
        is_replay: bool,
    },
    SendRejoinRequired {
        to: NodeId,
        current_epoch: u64,
        clock: u64,
        active_members: Vec<NodeId>,
    },
    NotifyReady {
        resource: ResourceId,
        request_id: Uuid,
    },
    EmitEvent {
        kind: EventKind,
        resource: Option<ResourceId>,
        request_id: Option<Uuid>,
        peer_id: Option<NodeId>,
        message_id: Option<Uuid>,
        clock: u64,
        epoch: u64,
        data: Value,
    },
}

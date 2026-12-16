use serde_json::Value;
use shared::{EventKind, NodeId, RaReply, RaRequest, RaStateLabel, ResourceId};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum State {
    #[default]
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
    pub message_ids: HashMap<NodeId, Uuid>,
    /// Distinct peers that still owe us a REPLY (never a raw integer counter).
    pub pending: HashSet<NodeId>,
    pub received: HashSet<NodeId>,
    /// True if this seat encountered competing peer REQUESTs vs clean Fast-Path.
    pub contention_detected: bool,
}

#[derive(Debug, Clone)]
pub struct DeferredRequest {
    pub sender: NodeId,
    pub request_id: Uuid,
    pub request_ts: u64,
    pub message_id: Uuid,
    /// Additional distinct `message_id`s received for the same `(sender, request_id)` when a
    /// catch-up REQUEST after fast crash-restart races with an older in-flight REQUEST.
    pub extra_message_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct ResourceState {
    pub state: State,
    pub active: Option<ActiveRequest>,
    /// Keyed by `(sender, request_id)` so two different peers with the same UUID never collide.
    pub deferred: HashMap<(NodeId, Uuid), DeferredRequest>,
}

impl ResourceState {
    pub fn current_state(&self) -> State {
        self.state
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
    Deferred,
    /// Exact original RaReply stored so duplicate REQUEST retries replay identically.
    Granted(RaReply),
}

/// Atomic result of entering CS for a single seat or multi-seat batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnterCsBatchResult {
    pub entered_epoch: u64,
    pub fencing_token: i64,
    pub actions: Vec<Action>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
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

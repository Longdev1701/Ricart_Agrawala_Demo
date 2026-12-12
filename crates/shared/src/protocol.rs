use crate::models::{CsMode, FaultKind, FaultMode, NodeId, ResourceId, TicketDto};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

pub const PROTOCOL_VERSION: u32 = 1;
pub const INTERNAL_TOKEN_HEADER: &str = "x-internal-token";

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("unauthorized internal token")]
    Unauthorized,
    #[error("run_id mismatch: expected {expected}, got {got}")]
    RunIdMismatch { expected: String, got: String },
    #[error("invalid sender_id {0}")]
    InvalidSender(NodeId),
    #[error("receiver_id mismatch: expected {expected}, got {got}")]
    ReceiverMismatch { expected: NodeId, got: NodeId },
}

pub fn validate_internal_envelope(
    provided_token: Option<&str>,
    expected_token: &str,
    msg_run_id: &str,
    expected_run_id: &str,
    sender_id: NodeId,
    receiver_id: NodeId,
    self_id: NodeId,
) -> Result<(), ProtocolError> {
    if expected_token.trim().is_empty() || provided_token != Some(expected_token) {
        return Err(ProtocolError::Unauthorized);
    }
    if msg_run_id.trim().is_empty() || msg_run_id != expected_run_id {
        return Err(ProtocolError::RunIdMismatch {
            expected: expected_run_id.to_string(),
            got: msg_run_id.to_string(),
        });
    }
    if !(1..=4).contains(&sender_id) || sender_id == self_id {
        return Err(ProtocolError::InvalidSender(sender_id));
    }
    if receiver_id != self_id {
        return Err(ProtocolError::ReceiverMismatch {
            expected: self_id,
            got: receiver_id,
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaRequest {
    pub version: u32,
    pub run_id: String,
    pub epoch: u64,
    pub message_id: Uuid,
    #[serde(rename = "type")]
    pub msg_type: String, // "REQUEST"
    pub sender_id: NodeId,
    pub receiver_id: NodeId,
    pub resource: ResourceId,
    pub request_id: Uuid,
    pub request_ts: u64,
    pub clock: u64, // Always equals request_ts across all 3 peers & retries
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaReply {
    pub version: u32,
    pub run_id: String,
    pub epoch: u64,
    pub message_id: Uuid,
    pub in_reply_to: Uuid,
    #[serde(rename = "type")]
    pub msg_type: String, // "REPLY"
    pub sender_id: NodeId,
    pub receiver_id: NodeId,
    pub resource: ResourceId,
    pub request_id: Uuid,
    #[serde(default)]
    pub request_ts: u64,
    pub clock: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FdHeartbeat {
    pub run_id: String,
    pub sender_id: NodeId,
    pub receiver_id: NodeId,
    pub epoch: u64,
    pub clock: u64,
    pub active_members: Vec<NodeId>,
    pub held_resources: Vec<ResourceId>,
    /// Quorum proof: distinct voters (>= 3) that committed `epoch` (prevents 2-vote split-brain).
    #[serde(default)]
    pub epoch_voters: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochPropose {
    pub run_id: String,
    pub proposer_id: NodeId,
    pub receiver_id: NodeId,
    pub proposed_epoch: u64,
    pub proposed_members: Vec<NodeId>,
    pub suspected_peer: NodeId,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochProposeAck {
    pub accepted: bool,
    pub voter_id: NodeId,
    pub current_epoch: u64,
}

/// Phase-2 commit message sent ONLY after proposer collects >= MAJORITY_QUORUM (3/4) votes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochCommit {
    pub run_id: String,
    pub proposer_id: NodeId,
    pub receiver_id: NodeId,
    pub committed_epoch: u64,
    pub committed_members: Vec<NodeId>,
    pub voters: Vec<NodeId>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FdJoin {
    pub run_id: String,
    pub joining_node: NodeId,
    pub receiver_id: NodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FdJoinAck {
    pub run_id: String,
    pub sender_id: NodeId,
    pub receiver_id: NodeId,
    pub epoch: u64,
    pub clock: u64,
    pub active_members: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RejoinRequired {
    pub run_id: String,
    pub sender_id: NodeId,
    #[serde(default)]
    pub receiver_id: NodeId,
    pub current_epoch: u64,
    pub clock: u64,
    pub active_members: Vec<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EventKind {
    NodeStarted,
    Heartbeat,
    RequestCreated,
    RequestSent,
    RequestReceived,
    ReplyDeferred,
    ReplySent,
    ReplyReceived,
    EnterCs,
    ExitCs,
    BookingSuccess,
    BookingRejected,
    BookingError,
    WaitTimeout,
    TelemetryDropped,
    PeerSuspected,
    EpochChanged,
    LeaseExpired,
    FencingRejected,
    NodeJoining,
    NodeRejoined,
    RejoinRequired,
    FaultInjected,
    DemoSessionReset,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub event_id: Uuid,
    pub run_id: String,
    pub node_id: NodeId,
    pub node_seq: u64,
    pub epoch: u64,
    pub clock: u64,
    /// Monotonic milliseconds since node startup (used for wait_ms/cs_ms, never cross-node wall clock).
    pub mono_ms: u64,
    pub kind: EventKind,
    pub peer_id: Option<NodeId>,
    pub request_id: Option<Uuid>,
    pub message_id: Option<Uuid>,
    pub resource: Option<ResourceId>,
    pub local_time: DateTime<Utc>,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EventIngestPayload {
    Single(TelemetryEvent),
    Batch(Vec<TelemetryEvent>),
}

// ================= STORAGE GATEWAY CONTRACTS (Laptop 5 :8090 -> PG 127.0.0.1) =================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageBookRequest {
    pub run_id: String,
    pub node_id: NodeId,
    pub request_id: Uuid,
    pub showtime_id: i64,
    #[serde(default)]
    pub seat_id: i64,
    /// Optional atomic seat group; if empty, Storage Gateway uses `[seat_id]`.
    #[serde(default)]
    pub seat_ids: Vec<i64>,
    pub customer_name: String,
    pub fault_mode: FaultMode,
    pub epoch: u64,
    pub request_ts: u64,
    pub fencing_token: i64,
}

impl StorageBookRequest {
    pub fn resolved_seat_ids(&self) -> Vec<i64> {
        let mut ids: Vec<i64> = if !self.seat_ids.is_empty() {
            self.seat_ids.clone()
        } else if self.seat_id > 0 {
            vec![self.seat_id]
        } else {
            Vec::new()
        };
        if ids.iter().any(|&s| s <= 0) {
            return Vec::new();
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageBookResponse {
    pub outcome: String, // "SUCCESS" | "SEAT_TAKEN" | "FENCING_REJECTED" | "ERROR"
    pub ticket: Option<TicketDto>,
    #[serde(default)]
    pub tickets: Vec<TicketDto>,
    /// Exact seat labels already taken when atomic group booking is rejected.
    #[serde(default)]
    pub taken_seats: Vec<String>,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageSandboxRequest {
    pub attempt_id: Uuid,
    pub run_id: String,
    pub mode: String, // "RA_ON" | "RA_OFF"
    pub showtime_id: i64,
    pub seat_id: i64,
    pub node_id: NodeId,
    pub read_delay_ms: u64,
    pub use_read_barrier: bool,
    pub expected_participants: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageSandboxResponse {
    pub attempt_id: Uuid,
    pub outcome: String, // "SUCCESS" | "REJECTED" | "ERROR"
    #[serde(default)]
    pub double_booked: bool,
    #[serde(default)]
    pub success_count: i64,
}

// ================= 2-TIER DEMO CONTROL & TEST MODE CONTRACTS =================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DemoResetRequest {
    pub new_run_id: String,
    pub fault_mode: FaultMode,
    #[serde(default = "default_suspect_ms")]
    pub suspect_timeout_ms: u64,
    #[serde(default = "default_lease_ms")]
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub artificial_delay_ms: u64,
    #[serde(default = "default_cs_mode")]
    pub cs_mode: CsMode,
    #[serde(default)]
    pub cs_hold_ms: u64,
    pub clear_showtime_id: Option<i64>,
}

fn default_suspect_ms() -> u64 {
    3000
}
fn default_lease_ms() -> u64 {
    5000
}
fn default_cs_mode() -> CsMode {
    CsMode::Auto
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CsConfigRequest {
    pub target_node_id: Option<NodeId>,
    pub cs_mode: CsMode,
    #[serde(default)]
    pub cs_hold_ms: u64,
    #[serde(default = "default_lease_ms")]
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub release_held: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeFaultRequest {
    pub fault: FaultKind,
    #[serde(default)]
    pub delay_ms: u64,
    #[serde(default)]
    pub drop_rate: f32,
    #[serde(default)]
    pub blocked_peers: Vec<NodeId>,
    #[serde(default)]
    pub trigger_rejoin: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestToggleRequest {
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestPrepareRequest {
    pub run_id: Option<String>,
    pub fault_mode: Option<FaultMode>,
    #[serde(alias = "synthetic_delay_ms")]
    pub delay_ms: Option<u64>,
    pub cs_hold_ms: Option<u64>,
    pub lease_ttl_ms: Option<u64>,
    pub barrier_hold_outbound: Option<bool>,
    pub sandbox_mode: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestStartBookingSpec {
    pub client_request_id: Option<Uuid>,
    pub showtime_id: i64,
    pub seat_id: i64,
    pub customer_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestStartRequest {
    pub run_id: Option<String>,
    pub action: String, // "SUBMIT_BOOKING" | "RELEASE_BARRIER"
    pub booking: Option<TestStartBookingSpec>,
    pub showtime_id: Option<i64>,
    pub seat_id: Option<i64>,
    pub customer_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TestSandboxRequest {
    pub run_id: Option<String>,
    pub attempt_id: Option<Uuid>,
    pub mode: String, // "RA_ON" | "RA_OFF"
    pub showtime_id: i64,
    pub seat_id: i64,
    #[serde(default = "default_read_delay")]
    pub read_delay_ms: u64,
    #[serde(default)]
    pub use_read_barrier: bool,
    pub expected_participants: Option<usize>,
}

fn default_read_delay() -> u64 {
    120
}

// ================= DYNAMIC WEB-BASED LAN CLUSTER CONNECT CONTRACTS =================

/// Sent by Booking Web UI to its own local Node (`POST /api/cluster/connect`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConnectRequest {
    pub node_id: NodeId,
    pub monitor_url: String,
    #[serde(default)]
    pub node_label: Option<String>,
    #[serde(default)]
    pub advertise_host: Option<String>,
    #[serde(default)]
    pub force: bool,
}

/// Sent by a Booking Node to Laptop 5 Monitor (`POST /internal/cluster/register`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRegisterRequest {
    pub node_id: NodeId,
    pub port: u16,
    #[serde(default)]
    pub node_label: Option<String>,
    #[serde(default)]
    pub advertise_host: Option<String>,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRegisterResponse {
    pub ok: bool,
    pub run_id: String,
    pub fault_mode: FaultMode,
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub lease_ttl_ms: u64,
    pub registered_url: String,
    #[serde(default)]
    pub node_label: String,
    #[serde(default)]
    pub peers_version: u64,
    pub peers: std::collections::BTreeMap<NodeId, String>,
}

/// Pushed by Laptop 5 Monitor to all registered Nodes (`POST /internal/cluster/sync-peers`)
/// whenever a laptop connects so all 4 Nodes immediately form a live P2P Full-Mesh.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSyncPeersRequest {
    pub run_id: String,
    pub fault_mode: FaultMode,
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub lease_ttl_ms: u64,
    #[serde(default)]
    pub peers_version: u64,
    pub peers: std::collections::BTreeMap<NodeId, String>,
}

/// Returned by Laptop 5 Monitor (`GET /api/cluster/info`) so Laptop 5 Dashboard displays
/// its own LAN IP prominently and authoritative cluster mode/CS config.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitorInfoDto {
    pub bind_addr: String,
    pub lan_urls: Vec<String>,
    pub run_id: String,
    pub fault_mode: FaultMode,
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub lease_ttl_ms: u64,
    pub registered_nodes: std::collections::BTreeMap<NodeId, String>,
    #[serde(default)]
    pub node_labels: std::collections::BTreeMap<NodeId, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_shared_contract_fixtures() {
        let raw = include_str!("../../../tests/fixtures/ra_contract_fixtures.json");
        let v: Value = serde_json::from_str(raw).expect("valid fixture json");
        let req: RaRequest =
            serde_json::from_value(v["ra_request"].clone()).expect("valid RaRequest");
        let rep: RaReply = serde_json::from_value(v["ra_reply"].clone()).expect("valid RaReply");
        let reset: DemoResetRequest =
            serde_json::from_value(v["demo_reset"].clone()).expect("valid DemoResetRequest");
        let cs_cfg: CsConfigRequest =
            serde_json::from_value(v["cs_config"].clone()).expect("valid CsConfigRequest");

        assert_eq!(req.clock, req.request_ts);
        assert_eq!(rep.in_reply_to, req.message_id);
        assert_eq!(reset.fault_mode, FaultMode::FdLease);
        assert_eq!(cs_cfg.cs_mode, CsMode::ManualHold);
    }

    #[test]
    fn fencing_token_is_strictly_ordered_even_on_ts_tie() {
        let t1 = crate::models::compute_fencing_token(1, 5, 1);
        let t2 = crate::models::compute_fencing_token(1, 5, 2);
        let t3 = crate::models::compute_fencing_token(1, 6, 1);
        let t4 = crate::models::compute_fencing_token(2, 1, 1);
        assert!(t1 < t2);
        assert!(t2 < t3);
        assert!(t3 < t4);
    }
}

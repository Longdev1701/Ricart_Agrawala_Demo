use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

pub type NodeId = u32;

pub const CLUSTER_SIZE: usize = 4;
pub const MAJORITY_QUORUM: usize = 3; // floor(4/2) + 1

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ResourceId {
    pub showtime_id: i64,
    pub seat_id: i64,
}

impl ResourceId {
    pub fn new(showtime_id: i64, seat_id: i64) -> Self {
        Self {
            showtime_id,
            seat_id,
        }
    }

    pub fn key_string(&self) -> String {
        format!("{}:{}", self.showtime_id, self.seat_id)
    }
}

/// Strictly monotonic 64-bit fencing token following Total Order (epoch, request_ts, node_id).
/// Never collides even when two nodes tie on request_ts inside the same epoch.
pub fn compute_fencing_token(epoch: u64, request_ts: u64, node_id: NodeId) -> i64 {
    let ep = (epoch & 0x07FF_FFFF) as i64;
    let ts = (request_ts & 0xFFFF_FFFF) as i64;
    let nid = (node_id & 0x0F) as i64;
    (ep << 36) | (ts << 4) | nid
}

/// Deterministic lightweight hash for checking client_request_id idempotency (409 Conflict).
pub fn compute_booking_payload_hash(showtime_id: i64, seat_id: i64, customer_name: &str) -> String {
    let norm = customer_name.trim().to_lowercase();
    let input = format!("{}:{}:{}", showtime_id, seat_id, norm);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in input.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{:016x}", h)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FaultMode {
    RaOff,
    StrictRa,
    FdLease,
}

impl FaultMode {
    pub fn from_env_str(s: &str) -> Self {
        match s.trim().to_uppercase().as_str() {
            "RA_OFF" | "OFF" | "SANDBOX" => Self::RaOff,
            "FD_LEASE" | "FD" => Self::FdLease,
            _ => Self::StrictRa,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CsMode {
    Auto,
    ManualHold,
}

impl CsMode {
    pub fn from_env_str(s: &str) -> Self {
        match s.trim().to_uppercase().as_str() {
            "MANUAL_HOLD" | "MANUAL" => Self::ManualHold,
            _ => Self::Auto,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FaultKind {
    None,
    Dead,
    LagTimeout,
    PacketLoss,
    Partition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RaStateLabel {
    Released,
    Wanted,
    Held,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    Queued,
    Waiting,
    Blocked,
    PartitionBlocked,
    Syncing,
    Processing,
    Success,
    SeatTaken,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MovieDto {
    pub id: i64,
    pub title: String,
    pub genre: Option<String>,
    pub duration_minutes: i32,
    pub poster_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShowtimeDto {
    pub id: i64,
    pub movie_id: i64,
    pub movie_title: String,
    pub room_id: i64,
    pub room_name: String,
    pub starts_at: DateTime<Utc>,
    pub price_vnd: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeatDto {
    pub seat_id: i64,
    pub room_id: i64,
    pub label: String,
    pub status: String, // "AVAILABLE" | "SOLD"
    pub ticket: Option<TicketDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TicketDto {
    pub ticket_id: Uuid,
    pub request_id: Uuid,
    pub showtime_id: i64,
    pub seat_id: i64,
    pub seat_label: String,
    pub booked_by_node: NodeId,
    pub customer_name: String,
    pub price_vnd: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HolderOverlay {
    pub node_id: NodeId,
    pub request_ts: u64,
    pub request_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaiterOverlay {
    pub node_id: NodeId,
    pub request_ts: u64,
    pub request_id: Uuid,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RaSeatOverlay {
    pub held_by: Option<HolderOverlay>,
    pub wanted_by: Vec<WaiterOverlay>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveSeatDto {
    pub seat_id: i64,
    pub label: String,
    pub db_status: String, // "AVAILABLE" | "SOLD"
    pub ra_overlay: RaSeatOverlay,
    pub ticket: Option<TicketDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveSeatMapResponse {
    pub showtime_id: i64,
    pub run_id: String,
    pub seats: Vec<LiveSeatDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBookingRequest {
    pub showtime_id: i64,
    pub seat_id: i64,
    pub customer_name: String,
    pub client_request_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBookingAccepted {
    pub request_id: Uuid,
    pub status: JobStatus,
    pub resource: ResourceId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookingJobRecord {
    pub request_id: Uuid,
    #[serde(skip_serializing)]
    pub payload_hash: String,
    pub resource: ResourceId,
    pub customer_name: String,
    pub status: JobStatus,
    pub epoch: u64,
    pub request_ts: Option<u64>,
    pub replies_received: usize,
    pub replies_expected: usize,
    pub received_peers: Vec<NodeId>,
    pub pending_peers: Vec<NodeId>,
    pub fencing_token: Option<i64>,
    pub lease_remaining_ms: Option<u64>,
    pub ticket: Option<TicketDto>,
    pub error_code: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalLogEntry {
    pub seq: u64,
    pub mono_ms: u64,
    pub clock: u64,
    pub kind: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerHealthDto {
    pub peer_id: NodeId,
    pub url: String,
    pub reachable: bool,
    pub rtt_ms: Option<u64>,
    pub run_id_match: bool,
    pub suspected: bool,
    pub in_active_members: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceStatusDto {
    pub resource: ResourceId,
    pub state: RaStateLabel,
    pub active_request_id: Option<Uuid>,
    pub request_ts: Option<u64>,
    pub pending_peers: Vec<NodeId>,
    pub deferred_peers: Vec<NodeId>,
    pub lease_remaining_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHealthDto {
    pub node_id: NodeId,
    #[serde(default)]
    pub node_label: String,
    pub run_id: String,
    pub epoch: u64,
    pub fault_mode: FaultMode,
    pub active_fault: FaultKind,
    pub is_synced: bool,
    pub storage_reachable: bool,
    pub peer_health: HashMap<NodeId, bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStatusDto {
    pub node_id: NodeId,
    #[serde(default)]
    pub node_label: String,
    pub bind_addr: String,
    #[serde(default)]
    pub registered_url: Option<String>,
    pub monitor_url: String,
    pub cluster_connected: bool,
    pub run_id: String,
    pub clock: u64,
    pub epoch: u64,
    pub is_synced: bool,
    pub fault_mode: FaultMode,
    pub active_fault: FaultKind,
    pub cs_mode: CsMode,
    pub cs_hold_ms: u64,
    pub lease_ttl_ms: u64,
    pub demo_fault_controls: bool,
    pub active_members: Vec<NodeId>,
    pub replies_expected: usize,
    pub peer_health: Vec<PeerHealthDto>,
    pub resources: Vec<ResourceStatusDto>,
    pub local_ra_logs: Vec<LocalLogEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConnectivityDto {
    pub node_id: NodeId,
    #[serde(default)]
    pub node_label: String,
    pub url: String,
    pub monitor_reachable: bool,
    pub rtt_ms: Option<u64>,
    pub run_id: Option<String>,
    pub run_id_match: bool,
    pub storage_reachable: bool,
    pub epoch: Option<u64>,
    pub fault_mode: Option<FaultMode>,
    pub active_fault: Option<FaultKind>,
    pub last_heartbeat_ms_ago: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectivityReportDto {
    pub checked_at: DateTime<Utc>,
    pub expected_run_id: String,
    pub db_ready: bool,
    pub ingest_enabled: bool,
    pub nodes: Vec<NodeConnectivityDto>,
    pub mesh_matrix: HashMap<NodeId, HashMap<NodeId, bool>>,
    pub mesh_ok_links: usize,
    pub mesh_total_links: usize,
}

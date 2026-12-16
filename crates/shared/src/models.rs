use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

pub type NodeId = u32;

pub const CLUSTER_SIZE: usize = 4;
pub const MAX_NODE_ID: NodeId = CLUSTER_SIZE as NodeId;
pub const MAJORITY_QUORUM: usize = (CLUSTER_SIZE / 2) + 1; // floor(4/2) + 1 = 3
pub const MAX_FENCING_EPOCH: u64 = 0x07FF_FFFF;
pub const MAX_LAMPORT_TS: u64 = 0xFFFF_FFFF;

/// Returns true iff `id` is within the valid cluster participant range `1..=CLUSTER_SIZE`.
pub fn is_valid_node_id(id: NodeId) -> bool {
    (1..=MAX_NODE_ID).contains(&id)
}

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

/// Strictly monotonic 64-bit fencing token following Total Order `(epoch, request_ts, node_id)`.
/// Never collides even when two nodes tie on `request_ts` inside the same epoch.
/// Returns `None` if `epoch == 0`, `epoch > MAX_FENCING_EPOCH`, `request_ts == 0`,
/// `request_ts > MAX_LAMPORT_TS`, or `node_id` is outside `1..=CLUSTER_SIZE`
/// (prevents silent wrap-around or negative sign-bit overflow).
pub fn try_compute_fencing_token(epoch: u64, request_ts: u64, node_id: NodeId) -> Option<i64> {
    if epoch == 0 || epoch > MAX_FENCING_EPOCH {
        return None;
    }
    if request_ts == 0 || request_ts > MAX_LAMPORT_TS {
        return None;
    }
    if !is_valid_node_id(node_id) {
        return None;
    }
    let packed: u64 = (epoch << 36) | (request_ts << 4) | u64::from(node_id);
    i64::try_from(packed).ok()
}

/// Resolves and validates single-seat (`seat_id`) or multi-seat (`seat_ids`) booking input
/// into deduplicated, ascending-sorted positive seat IDs.
///
/// Validation rules:
/// - Rejects any negative `seat_id < 0` (returns empty `Vec`), even if `seat_ids` is non-empty.
/// - When `seat_ids` is non-empty: rejects any non-positive entry (`<= 0`), and if `seat_id > 0`
///   is also supplied it must appear in `seat_ids` (rejects contradictory payloads).
/// - When `seat_ids` is empty: uses `[seat_id]` iff `seat_id > 0`.
pub fn resolve_seat_ids(seat_id: i64, seat_ids: &[i64]) -> Vec<i64> {
    if seat_id < 0 {
        return Vec::new();
    }
    let mut ids: Vec<i64> = if !seat_ids.is_empty() {
        if seat_ids.iter().any(|&s| s <= 0) {
            return Vec::new();
        }
        if seat_id > 0 && !seat_ids.contains(&seat_id) {
            return Vec::new();
        }
        seat_ids.to_vec()
    } else if seat_id > 0 {
        vec![seat_id]
    } else {
        return Vec::new();
    };
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Deterministic FNV-1a payload hash for checking `client_request_id` idempotency (409 Conflict)
/// across single-seat or atomic multi-seat group bookings.
pub fn compute_booking_payload_hash_batch(
    showtime_id: i64,
    seat_ids: &[i64],
    customer_name: &str,
) -> String {
    let mut sorted: Vec<i64> = seat_ids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let seats_str = sorted
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let norm = customer_name.trim().to_lowercase();
    let input = format!("{}:{}:{}", showtime_id, seats_str, norm);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in input.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{:016x}", h)
}

/// Derives a deterministic per-seat `request_id` for multi-seat atomic PostgreSQL inserts
/// (preserving the exact `base_request_id` for index 0 so single-seat lookup & idempotency
/// remain 100% compatible with `bookings.request_id UNIQUE`).
pub fn derive_seat_request_id(base_request_id: Uuid, seat_idx: usize, seat_id: i64) -> Uuid {
    if seat_idx == 0 {
        return base_request_id;
    }
    let mut b = *base_request_id.as_bytes();
    let mix = (seat_id as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add((seat_idx as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    let m = mix.to_be_bytes();
    for i in 0..8 {
        b[i] ^= m[i];
        b[i + 8] ^= m[7 - i].rotate_left(3);
    }
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    Uuid::from_bytes(b)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FaultMode {
    RaOff,
    StrictRa,
    FdLease,
}

impl FaultMode {
    pub fn try_from_env_str(s: &str) -> Result<Self, String> {
        match s.trim().to_uppercase().as_str() {
            "RA_OFF" | "OFF" | "SANDBOX" => Ok(Self::RaOff),
            "STRICT_RA" | "STRICT" => Ok(Self::StrictRa),
            "FD_LEASE" | "FD" => Ok(Self::FdLease),
            other => Err(format!(
                "invalid FAULT_MODE '{other}' (expected RA_OFF | STRICT_RA | FD_LEASE)"
            )),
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
    pub fn try_from_env_str(s: &str) -> Result<Self, String> {
        match s.trim().to_uppercase().as_str() {
            "AUTO" => Ok(Self::Auto),
            "MANUAL_HOLD" | "MANUAL" => Ok(Self::ManualHold),
            other => Err(format!(
                "invalid CS_MODE '{other}' (expected AUTO | MANUAL_HOLD)"
            )),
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatActorOverlay {
    pub node_id: NodeId,
    pub request_ts: u64,
    pub request_id: Uuid,
}

pub type HolderOverlay = SeatActorOverlay;
pub type WaiterOverlay = SeatActorOverlay;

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
    #[serde(default)]
    pub seat_id: i64,
    /// Optional atomic group of seats ("đặt 1 cụm ghế" — All-or-Nothing).
    #[serde(default)]
    pub seat_ids: Vec<i64>,
    pub customer_name: String,
    pub client_request_id: Option<Uuid>,
}

impl CreateBookingRequest {
    /// Returns deduplicated, ascending-sorted positive seat IDs for this booking request.
    /// Delegates to [`resolve_seat_ids`], rejecting negative `seat_id`, non-positive `seat_ids`,
    /// or a positive `seat_id` that contradicts a non-empty `seat_ids` list.
    pub fn resolved_seat_ids(&self) -> Vec<i64> {
        resolve_seat_ids(self.seat_id, &self.seat_ids)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateBookingAccepted {
    pub request_id: Uuid,
    pub status: JobStatus,
    pub resource: ResourceId,
    #[serde(default)]
    pub resources: Vec<ResourceId>,
    #[serde(default)]
    pub node_id: NodeId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookingJobRecord {
    pub request_id: Uuid,
    #[serde(default, skip_serializing)]
    pub payload_hash: String,
    pub resource: ResourceId,
    #[serde(default)]
    pub resources: Vec<ResourceId>,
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
    /// All tickets committed atomically when booking a multi-seat group.
    #[serde(default)]
    pub tickets: Vec<TicketDto>,
    /// Exact seat labels already booked when an atomic group is rejected as SEAT_TAKEN.
    #[serde(default)]
    pub taken_seats: Vec<String>,
    /// Seat labels that suffered concurrent DOUBLE_BOOKED collision in RA_OFF mode.
    #[serde(default)]
    pub double_booked_seats: Vec<String>,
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
    #[serde(default)]
    pub received_peers: Vec<NodeId>,
    pub pending_peers: Vec<NodeId>,
    pub deferred_peers: Vec<NodeId>,
    #[serde(default)]
    pub contention_detected: bool,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fencing_token_exact_bounds_sign_bit_and_total_order() {
        let min_tok = try_compute_fencing_token(1, 1, 1).expect("min bound valid");
        assert!(min_tok > 0);

        let max_tok = try_compute_fencing_token(MAX_FENCING_EPOCH, MAX_LAMPORT_TS, MAX_NODE_ID)
            .expect("max bound valid");
        assert!(max_tok > 0);
        assert_eq!((max_tok as u64) & (1u64 << 63), 0, "sign bit must be 0");
        assert_eq!(max_tok, 0x7FFF_FFFF_FFFF_FFF4_i64);

        // Strict total order across (epoch, request_ts, node_id)
        let t1 = try_compute_fencing_token(1, 5, 1).unwrap();
        let t2 = try_compute_fencing_token(1, 5, 2).unwrap();
        let t3 = try_compute_fencing_token(1, 6, 1).unwrap();
        let t4 = try_compute_fencing_token(2, 1, 1).unwrap();
        assert!(t1 < t2);
        assert!(t2 < t3);
        assert!(t3 < t4);
        assert!(t4 < max_tok);

        // Reject zero & overflow values
        assert_eq!(try_compute_fencing_token(0, 1, 1), None);
        assert_eq!(try_compute_fencing_token(MAX_FENCING_EPOCH + 1, 1, 1), None);
        assert_eq!(try_compute_fencing_token(1, 0, 1), None);
        assert_eq!(try_compute_fencing_token(1, MAX_LAMPORT_TS + 1, 1), None);
        assert_eq!(try_compute_fencing_token(1, 1, 0), None);
        assert_eq!(try_compute_fencing_token(1, 1, MAX_NODE_ID + 1), None);
    }

    #[test]
    fn booking_payload_hash_batch_is_canonical_and_sensitive() {
        let h1 = compute_booking_payload_hash_batch(101, &[5, 3, 5], "  Guest N1 ");
        let h2 = compute_booking_payload_hash_batch(101, &[3, 5], "guest n1");
        assert_eq!(h1, h2);
        assert_eq!(h1.len(), 16);

        let h_diff_seat = compute_booking_payload_hash_batch(101, &[3, 6], "guest n1");
        let h_diff_show = compute_booking_payload_hash_batch(102, &[3, 5], "guest n1");
        let h_diff_cust = compute_booking_payload_hash_batch(101, &[3, 5], "guest n2");
        assert_ne!(h1, h_diff_seat);
        assert_ne!(h1, h_diff_show);
        assert_ne!(h1, h_diff_cust);
    }

    #[test]
    fn derive_seat_request_id_preserves_index_zero_and_is_distinct() {
        let base = Uuid::new_v4();
        assert_eq!(derive_seat_request_id(base, 0, 5), base);

        let s1 = derive_seat_request_id(base, 1, 6);
        let s2 = derive_seat_request_id(base, 2, 7);
        let s1_again = derive_seat_request_id(base, 1, 6);
        assert_eq!(s1, s1_again);
        assert_ne!(s1, base);
        assert_ne!(s2, base);
        assert_ne!(s1, s2);
        assert_eq!(s1.get_version_num(), 4);
    }

    #[test]
    fn resolved_seat_ids_handles_single_batch_negative_and_conflicts() {
        assert_eq!(resolve_seat_ids(5, &[]), vec![5]);
        assert_eq!(resolve_seat_ids(0, &[9, 5, 9, 2]), vec![2, 5, 9]);
        assert_eq!(resolve_seat_ids(5, &[9, 5, 2]), vec![2, 5, 9]);

        // Reject invalid / negative / conflicting inputs
        assert!(resolve_seat_ids(0, &[]).is_empty());
        assert!(resolve_seat_ids(-1, &[]).is_empty());
        assert!(resolve_seat_ids(-1, &[5, 6]).is_empty());
        assert!(resolve_seat_ids(0, &[5, 0]).is_empty());
        assert!(resolve_seat_ids(0, &[5, -2]).is_empty());
        assert!(resolve_seat_ids(99, &[5, 6]).is_empty());

        let req = CreateBookingRequest {
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![7, 5, 7],
            customer_name: "Guest N1".into(),
            client_request_id: None,
        };
        assert_eq!(req.resolved_seat_ids(), vec![5, 7]);
    }
}

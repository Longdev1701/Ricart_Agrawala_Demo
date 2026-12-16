use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use monitor::collector;
use monitor::projection::{IngestedEvent, RunSnapshot};
use monitor::state::{check_internal_token, MonitorState, SandboxBarrier};
use node::app::AppState;
use node::failure_detector::spawn_background_loops;
use serde::Deserialize;
use serde_json::{json, Value};
use shared::{
    derive_seat_request_id, is_valid_node_id, try_compute_fencing_token, BookingJobRecord,
    CreateBookingAccepted, CreateBookingRequest, CsConfigRequest, CsMode, EventKind, FaultKind,
    FaultMode, IngestToggleRequest, JobStatus, MonitorConfig, MovieDto, NodeConfig,
    NodeFaultRequest, NodeId, NodeStatusDto, RaStateLabel, ResourceId, SeatDto, ShowtimeDto,
    StorageBookRequest, StorageBookResponse, StorageSandboxRequest, StorageSandboxResponse,
    TestPrepareRequest, TestSandboxRequest, TestStartRequest, TicketDto, INTERNAL_TOKEN_HEADER,
};
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use uuid::Uuid;

const TEST_TOKEN: &str = "e2e-internal-token-secret";

// =========================================================================
// Typed Monitor API Deserialization Helpers
// =========================================================================

#[derive(Debug, Clone, Deserialize)]
struct MetricsResponse {
    run_id: String,
    request_count: usize,
    success: usize,
    seat_taken: usize,
    error: usize,
    #[allow(dead_code)]
    blocked: usize,
    request_msgs: usize,
    reply_msgs: usize,
    retries: usize,
    #[allow(dead_code)]
    p50_wait_ms: u64,
    #[allow(dead_code)]
    p95_wait_ms: u64,
    #[allow(dead_code)]
    p50_cs_ms: u64,
    #[allow(dead_code)]
    p95_cs_ms: u64,
    cs_check: String,
}

#[derive(Debug, Clone, Deserialize)]
struct EventsResponse {
    #[allow(dead_code)]
    run_id: String,
    #[allow(dead_code)]
    after: u64,
    events: Vec<IngestedEvent>,
}

// =========================================================================
// Passive In-Memory Storage Gateway (Exact PostgreSQL Semantics, Zero Lock)
// =========================================================================

#[derive(Debug, Clone)]
struct SandboxAttemptRow {
    attempt_id: Uuid,
    run_id: String,
    mode: String,
    showtime_id: i64,
    seat_id: i64,
    node_id: NodeId,
    outcome: String,
}

struct InMemoryDb {
    movies: Vec<MovieDto>,
    showtimes: BTreeMap<i64, ShowtimeDto>,
    seats: BTreeMap<i64, String>,
    /// Enforces `UNIQUE(showtime_id, seat_id)` — last-resort DB constraint, never coordinates CS.
    bookings_by_seat: HashMap<(i64, i64), TicketDto>,
    /// Enforces `bookings.request_id UNIQUE` & idempotency lookup.
    bookings_by_req_id: HashMap<Uuid, TicketDto>,
    /// Standalone monotonic `resource_fencing(showtime_id, seat_id) -> last_fencing_token`.
    resource_fencing: HashMap<(i64, i64), i64>,
    /// Lock-free `sandbox_attempts` table (NO `UNIQUE(showtime_id, seat_id)`).
    sandbox_attempts: Vec<SandboxAttemptRow>,
    /// Injectable deterministic rollback counter per resource (TC15).
    inject_rollback_once: HashMap<ResourceId, usize>,
    /// Chronological trace of every real storage booking attempt `(resource, node_id, epoch, fencing_token)`.
    book_call_log: Vec<(ResourceId, NodeId, u64, i64)>,
}

impl InMemoryDb {
    fn new_seeded() -> Self {
        let now = Utc::now();
        let movies = vec![
            MovieDto {
                id: 1,
                title: "Interstellar".into(),
                genre: Some("Sci-Fi".into()),
                duration_minutes: 169,
                poster_url: None,
            },
            MovieDto {
                id: 2,
                title: "Inception".into(),
                genre: Some("Action".into()),
                duration_minutes: 148,
                poster_url: None,
            },
            MovieDto {
                id: 3,
                title: "Dune: Part Two".into(),
                genre: Some("Sci-Fi".into()),
                duration_minutes: 166,
                poster_url: None,
            },
        ];

        let mut showtimes = BTreeMap::new();
        for (id, movie_id, title, price) in [
            (101, 1, "Interstellar", 85_000),
            (102, 2, "Inception", 85_000),
            (103, 3, "Dune: Part Two", 95_000),
        ] {
            showtimes.insert(
                id,
                ShowtimeDto {
                    id,
                    movie_id,
                    movie_title: title.into(),
                    room_id: 1,
                    room_name: "Room 1".into(),
                    starts_at: now,
                    price_vnd: price,
                },
            );
        }

        let mut seats = BTreeMap::new();
        let rows = ['A', 'B', 'C', 'D', 'E'];
        for (r_idx, row_char) in rows.iter().enumerate() {
            for col in 1..=8i64 {
                let seat_id = (r_idx as i64) * 8 + col;
                seats.insert(seat_id, format!("{row_char}{col:02}"));
            }
        }

        Self {
            movies,
            showtimes,
            seats,
            bookings_by_seat: HashMap::new(),
            bookings_by_req_id: HashMap::new(),
            resource_fencing: HashMap::new(),
            sandbox_attempts: Vec::new(),
            inject_rollback_once: HashMap::new(),
            book_call_log: Vec::new(),
        }
    }
}

struct PassiveStorageState {
    monitor: Arc<MonitorState>,
    db: StdMutex<InMemoryDb>,
}

impl PassiveStorageState {
    fn new(monitor: Arc<MonitorState>) -> Arc<Self> {
        Arc::new(Self {
            monitor,
            db: StdMutex::new(InMemoryDb::new_seeded()),
        })
    }

    fn inject_deterministic_rollback(&self, resource: ResourceId, count: usize) {
        let mut db = self.db.lock().unwrap();
        db.inject_rollback_once.insert(resource, count);
    }

    fn booking_count(&self) -> usize {
        self.db.lock().unwrap().bookings_by_seat.len()
    }

    fn get_booking(&self, showtime_id: i64, seat_id: i64) -> Option<TicketDto> {
        self.db
            .lock()
            .unwrap()
            .bookings_by_seat
            .get(&(showtime_id, seat_id))
            .cloned()
    }

    fn book_call_nodes_for(&self, resource: ResourceId) -> Vec<NodeId> {
        self.db
            .lock()
            .unwrap()
            .book_call_log
            .iter()
            .filter(|(r, _, _, _)| *r == resource)
            .map(|(_, nid, _, _)| *nid)
            .collect()
    }

    fn sandbox_rows_for(
        &self,
        run_id: &str,
        mode: &str,
        showtime_id: i64,
        seat_id: i64,
    ) -> Vec<SandboxAttemptRow> {
        self.db
            .lock()
            .unwrap()
            .sandbox_attempts
            .iter()
            .filter(|r| {
                r.run_id == run_id
                    && r.mode == mode
                    && r.showtime_id == showtime_id
                    && r.seat_id == seat_id
            })
            .cloned()
            .collect()
    }
}

fn book_err(code: impl Into<String>) -> StorageBookResponse {
    StorageBookResponse {
        outcome: "ERROR".into(),
        ticket: None,
        tickets: Vec::new(),
        taken_seats: Vec::new(),
        error_code: Some(code.into()),
    }
}

async fn storage_health(State(st): State<Arc<PassiveStorageState>>) -> impl IntoResponse {
    let run_id = st.monitor.expected_run_id.read().await.clone();
    let ingest_enabled = st.monitor.ingest_enabled.load(Ordering::Relaxed);
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "run_id": run_id,
            "db_ready": true,
            "ingest_enabled": ingest_enabled,
        })),
    )
}

async fn storage_movies(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    let movies = st.db.lock().unwrap().movies.clone();
    (StatusCode::OK, Json(json!(movies))).into_response()
}

#[derive(Deserialize)]
struct ShowtimeQuery {
    movie_id: Option<i64>,
}

async fn storage_showtimes(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
    Query(q): Query<ShowtimeQuery>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    let list: Vec<ShowtimeDto> = st
        .db
        .lock()
        .unwrap()
        .showtimes
        .values()
        .filter(|s| q.movie_id.is_none_or(|mid| s.movie_id == mid))
        .cloned()
        .collect();
    (StatusCode::OK, Json(json!(list))).into_response()
}

async fn storage_seats(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
    Path(showtime_id): Path<i64>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    let db = st.db.lock().unwrap();
    if !db.showtimes.contains_key(&showtime_id) {
        return (StatusCode::OK, Json(json!(Vec::<SeatDto>::new()))).into_response();
    }
    let seats: Vec<SeatDto> = db
        .seats
        .iter()
        .map(|(&seat_id, label)| {
            let ticket = db.bookings_by_seat.get(&(showtime_id, seat_id)).cloned();
            SeatDto {
                seat_id,
                room_id: 1,
                label: label.clone(),
                status: if ticket.is_some() {
                    "SOLD".into()
                } else {
                    "AVAILABLE".into()
                },
                ticket,
            }
        })
        .collect();
    (StatusCode::OK, Json(json!(seats))).into_response()
}

#[derive(Deserialize)]
struct LookupQuery {
    request_id: Uuid,
}

async fn storage_lookup_booking(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
    Query(q): Query<LookupQuery>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    let found = st
        .db
        .lock()
        .unwrap()
        .bookings_by_req_id
        .get(&q.request_id)
        .cloned();
    (StatusCode::OK, Json(json!(found))).into_response()
}

/// Passive booking endpoint with exact PostgreSQL `storage_api::internal_book` semantics:
/// - NO coordination queue or lock across awaits.
/// - Validates token, run_id, node_id, fencing token formula.
/// - Injectable deterministic rollback (`503 DB_ROLLED_BACK_READ_ERR`) for TC15.
/// - Idempotency check BEFORE fencing.
/// - Standalone atomic monotonic `resource_fencing` check/advance (survives `SEAT_TAKEN`).
/// - Atomic all-or-nothing `UNIQUE(showtime_id, seat_id)` check + insert.
async fn storage_book(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
    Json(req): Json<StorageBookRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    if st.monitor.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(book_err("DEMO_RESET_IN_PROGRESS")),
        )
            .into_response();
    }

    let expected_run_id = st.monitor.expected_run_id.read().await.clone();
    if req.run_id != expected_run_id {
        return (StatusCode::CONFLICT, Json(book_err("RUN_ID_MISMATCH"))).into_response();
    }
    if !is_valid_node_id(req.node_id) {
        return (StatusCode::BAD_REQUEST, Json(book_err("INVALID_NODE_ID"))).into_response();
    }
    let seat_ids = req.resolved_seat_ids();
    if req.showtime_id <= 0
        || seat_ids.is_empty()
        || seat_ids.len() > 100
        || req.customer_name.trim().is_empty()
    {
        return (StatusCode::BAD_REQUEST, Json(book_err("INVALID_RESOURCE"))).into_response();
    }

    let server_fault_mode = *st.monitor.current_fault_mode.read().await;
    if server_fault_mode == FaultMode::RaOff || req.fault_mode == FaultMode::RaOff {
        return (
            StatusCode::BAD_REQUEST,
            Json(book_err("RA_OFF_USE_SANDBOX_ENDPOINT")),
        )
            .into_response();
    }
    let enforce_fencing =
        server_fault_mode == FaultMode::FdLease || req.fault_mode == FaultMode::FdLease;
    if enforce_fencing {
        let expected_token = try_compute_fencing_token(req.epoch, req.request_ts, req.node_id);
        if expected_token != Some(req.fencing_token) {
            return (
                StatusCode::BAD_REQUEST,
                Json(book_err("INVALID_FENCING_TOKEN")),
            )
                .into_response();
        }
    }

    let derived_req_ids: Vec<Uuid> = seat_ids
        .iter()
        .enumerate()
        .map(|(idx, &sid)| derive_seat_request_id(req.request_id, idx, sid))
        .collect();

    let mut db = st.db.lock().unwrap();

    // TC15 injectable deterministic pre-commit rollback
    for &sid in &seat_ids {
        let res = ResourceId::new(req.showtime_id, sid);
        if let Some(remaining) = db.inject_rollback_once.get_mut(&res) {
            if *remaining > 0 {
                *remaining -= 1;
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(book_err("DB_ROLLED_BACK_READ_ERR")),
                )
                    .into_response();
            }
        }
    }

    db.book_call_log.push((
        ResourceId::new(req.showtime_id, seat_ids[0]),
        req.node_id,
        req.epoch,
        req.fencing_token,
    ));

    // Step 1: Idempotency check BEFORE resource_fencing
    let mut existing: Vec<TicketDto> = derived_req_ids
        .iter()
        .filter_map(|rid| db.bookings_by_req_id.get(rid).cloned())
        .collect();
    if !existing.is_empty() {
        existing.sort_by(|a, b| a.seat_label.cmp(&b.seat_label));
        let mut existing_sids: Vec<i64> = existing.iter().map(|t| t.seat_id).collect();
        existing_sids.sort_unstable();
        existing_sids.dedup();
        if !existing.iter().all(|t| t.showtime_id == req.showtime_id) || existing_sids != seat_ids {
            return (
                StatusCode::CONFLICT,
                Json(book_err("IDEMPOTENCY_PAYLOAD_MISMATCH")),
            )
                .into_response();
        }
        let first = existing.first().cloned();
        return (
            StatusCode::OK,
            Json(StorageBookResponse {
                outcome: "SUCCESS".into(),
                ticket: first,
                tickets: existing,
                taken_seats: Vec::new(),
                error_code: None,
            }),
        )
            .into_response();
    }

    // Step 2: Validate showtime & seats exist
    let Some(price_vnd) = db.showtimes.get(&req.showtime_id).map(|s| s.price_vnd) else {
        return (StatusCode::OK, Json(book_err("INVALID_SHOWTIME_OR_SEAT"))).into_response();
    };
    let mut seat_labels = HashMap::new();
    for &sid in &seat_ids {
        let Some(label) = db.seats.get(&sid).cloned() else {
            return (StatusCode::OK, Json(book_err("INVALID_SHOWTIME_OR_SEAT"))).into_response();
        };
        seat_labels.insert(sid, label);
    }

    // Step 3: Atomic monotonic resource_fencing (persists independently of SEAT_TAKEN)
    if enforce_fencing {
        for &sid in &seat_ids {
            let key = (req.showtime_id, sid);
            if let Some(&last_tok) = db.resource_fencing.get(&key) {
                if req.fencing_token <= last_tok {
                    return (
                        StatusCode::OK,
                        Json(StorageBookResponse {
                            outcome: "FENCING_REJECTED".into(),
                            ticket: None,
                            tickets: Vec::new(),
                            taken_seats: Vec::new(),
                            error_code: Some("STALE_FENCING_TOKEN".into()),
                        }),
                    )
                        .into_response();
                }
            }
            db.resource_fencing.insert(key, req.fencing_token);
        }
    }

    // Step 4: Atomic all-or-nothing UNIQUE(showtime_id, seat_id) check
    let mut taken_seats: Vec<String> = seat_ids
        .iter()
        .filter(|&&sid| db.bookings_by_seat.contains_key(&(req.showtime_id, sid)))
        .map(|sid| seat_labels[sid].clone())
        .collect();
    taken_seats.sort();
    if !taken_seats.is_empty() {
        return (
            StatusCode::OK,
            Json(StorageBookResponse {
                outcome: "SEAT_TAKEN".into(),
                ticket: None,
                tickets: Vec::new(),
                taken_seats,
                error_code: Some("SEAT_TAKEN".into()),
            }),
        )
            .into_response();
    }

    // Step 5: Insert & Commit all seats atomically
    let now = Utc::now();
    let customer_trimmed = req.customer_name.trim().to_string();
    let mut tickets = Vec::with_capacity(seat_ids.len());
    for (idx, &sid) in seat_ids.iter().enumerate() {
        let seat_req_id = derived_req_ids[idx];
        let ticket = TicketDto {
            ticket_id: Uuid::new_v4(),
            request_id: seat_req_id,
            showtime_id: req.showtime_id,
            seat_id: sid,
            seat_label: seat_labels[&sid].clone(),
            booked_by_node: req.node_id,
            customer_name: customer_trimmed.clone(),
            price_vnd,
            created_at: now,
        };
        db.bookings_by_seat
            .insert((req.showtime_id, sid), ticket.clone());
        db.bookings_by_req_id.insert(seat_req_id, ticket.clone());
        tickets.push(ticket);
    }
    tickets.sort_by(|a, b| a.seat_label.cmp(&b.seat_label));
    let first = tickets.first().cloned();

    (
        StatusCode::OK,
        Json(StorageBookResponse {
            outcome: "SUCCESS".into(),
            ticket: first,
            tickets,
            taken_seats: Vec::new(),
            error_code: None,
        }),
    )
        .into_response()
}

/// Lock-free sandbox endpoint (TC17 vs TC18) using the real `monitor::state::SandboxBarrier`
/// and NO `UNIQUE(showtime_id, seat_id)` constraint — proving Laptop 5 has zero hidden lock.
async fn storage_sandbox_book(
    State(st): State<Arc<PassiveStorageState>>,
    headers: HeaderMap,
    Json(req): Json<StorageSandboxRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &st.monitor.config.internal_token) {
        return e.into_response();
    }
    if st.monitor.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }
    if req.mode != "RA_ON" && req.mode != "RA_OFF" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_SANDBOX_MODE" })),
        )
            .into_response();
    }
    if !is_valid_node_id(req.node_id) || req.showtime_id <= 0 || req.seat_id <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "INVALID_SANDBOX_INPUT" })),
        )
            .into_response();
    }
    if req.mode == "RA_ON" && req.use_read_barrier {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "READ_BARRIER_FORBIDDEN_IN_RA_ON" })),
        )
            .into_response();
    }

    let expected_run_id = st.monitor.expected_run_id.read().await.clone();
    if req.run_id.trim().is_empty() || req.run_id != expected_run_id {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        )
            .into_response();
    }

    // Lock-free read BEFORE barrier/sleep
    let existing = {
        let db = st.db.lock().unwrap();
        if !db.showtimes.contains_key(&req.showtime_id) || !db.seats.contains_key(&req.seat_id) {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "INVALID_SHOWTIME_OR_SEAT" })),
            )
                .into_response();
        }
        if let Some(prev) = db
            .sandbox_attempts
            .iter()
            .find(|r| r.attempt_id == req.attempt_id)
        {
            let total_success = db
                .sandbox_attempts
                .iter()
                .filter(|r| {
                    r.run_id == req.run_id
                        && r.mode == req.mode
                        && r.showtime_id == req.showtime_id
                        && r.seat_id == req.seat_id
                        && r.outcome == "SUCCESS"
                })
                .count() as i64;
            return (
                StatusCode::OK,
                Json(StorageSandboxResponse {
                    attempt_id: req.attempt_id,
                    double_booked: prev.outcome == "SUCCESS" && total_success > 1,
                    outcome: prev.outcome.clone(),
                    success_count: total_success,
                }),
            )
                .into_response();
        }
        db.sandbox_attempts
            .iter()
            .filter(|r| {
                r.run_id == req.run_id
                    && r.mode == req.mode
                    && r.showtime_id == req.showtime_id
                    && r.seat_id == req.seat_id
                    && r.outcome == "SUCCESS"
            })
            .count() as i64
    };

    // Real cancel-safe SandboxBarrier for RA_OFF TC17
    if req.mode == "RA_OFF" && req.use_read_barrier {
        let count = req.expected_participants.unwrap_or(4).clamp(1, 4);
        if count >= 2 {
            let key = (req.run_id.clone(), req.showtime_id, req.seat_id);
            let barrier = {
                let mut map = st.monitor.sandbox_barriers.lock().await;
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new(SandboxBarrier::new(count)))
                    .clone()
            };
            let _ = barrier.wait_with_timeout(Duration::from_secs(3)).await;
            let mut map = st.monitor.sandbox_barriers.lock().await;
            if let Some(cur) = map.get(&key) {
                if Arc::ptr_eq(cur, &barrier) {
                    map.remove(&key);
                }
            }
        } else if req.read_delay_ms > 0 {
            sleep(Duration::from_millis(req.read_delay_ms.min(10_000))).await;
        }
    } else if req.read_delay_ms > 0 {
        sleep(Duration::from_millis(req.read_delay_ms.min(10_000))).await;
    }

    if st.monitor.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }
    let expected_after = st.monitor.expected_run_id.read().await.clone();
    if req.run_id != expected_after {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        )
            .into_response();
    }

    let intended_outcome = if existing == 0 { "SUCCESS" } else { "REJECTED" };
    let (final_outcome, success_count) = {
        let mut db = st.db.lock().unwrap();
        let outcome = if let Some(prev) = db
            .sandbox_attempts
            .iter()
            .find(|r| r.attempt_id == req.attempt_id)
        {
            prev.outcome.clone()
        } else {
            db.sandbox_attempts.push(SandboxAttemptRow {
                attempt_id: req.attempt_id,
                run_id: req.run_id.clone(),
                mode: req.mode.clone(),
                showtime_id: req.showtime_id,
                seat_id: req.seat_id,
                node_id: req.node_id,
                outcome: intended_outcome.to_string(),
            });
            intended_outcome.to_string()
        };
        let total = if outcome == "SUCCESS" {
            db.sandbox_attempts
                .iter()
                .filter(|r| {
                    r.run_id == req.run_id
                        && r.mode == req.mode
                        && r.showtime_id == req.showtime_id
                        && r.seat_id == req.seat_id
                        && r.outcome == "SUCCESS"
                })
                .count() as i64
        } else {
            existing
        };
        (outcome, total)
    };

    (
        StatusCode::OK,
        Json(StorageSandboxResponse {
            attempt_id: req.attempt_id,
            double_booked: final_outcome == "SUCCESS" && success_count > 1,
            outcome: final_outcome,
            success_count,
        }),
    )
        .into_response()
}

// =========================================================================
// 5-Server Real HTTP Test Cluster Harness (4 Booking Nodes + 1 Monitor/Storage)
// =========================================================================

struct ClusterOptions {
    run_id: String,
    fault_mode: FaultMode,
    cs_mode: CsMode,
    cs_hold_ms: u64,
    suspect_timeout_ms: u64,
    lease_ttl_ms: u64,
    spawn_fd_loops: bool,
}

impl ClusterOptions {
    fn strict_ra(run_id: &str) -> Self {
        Self {
            run_id: run_id.into(),
            fault_mode: FaultMode::StrictRa,
            cs_mode: CsMode::Auto,
            cs_hold_ms: 0,
            suspect_timeout_ms: 3000,
            lease_ttl_ms: 5000,
            spawn_fd_loops: false,
        }
    }

    fn fd_lease(run_id: &str, suspect_timeout_ms: u64, lease_ttl_ms: u64, cs_hold_ms: u64) -> Self {
        Self {
            run_id: run_id.into(),
            fault_mode: FaultMode::FdLease,
            cs_mode: CsMode::Auto,
            cs_hold_ms,
            suspect_timeout_ms,
            lease_ttl_ms,
            spawn_fd_loops: true,
        }
    }
}

struct TestCluster {
    run_id: String,
    monitor_url: String,
    monitor_state: Arc<MonitorState>,
    storage: Arc<PassiveStorageState>,
    node_urls: BTreeMap<NodeId, String>,
    node_states: BTreeMap<NodeId, Arc<AppState>>,
    server_handles: Vec<JoinHandle<()>>,
    telemetry_dir: PathBuf,
    client: reqwest::Client,
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        for st in self.node_states.values() {
            st.shutting_down.store(true, Ordering::SeqCst);
        }
        for h in &self.server_handles {
            h.abort();
        }
        let _ = std::fs::remove_dir_all(&self.telemetry_dir);
    }
}

impl TestCluster {
    async fn start(opts: ClusterOptions) -> Self {
        let telemetry_dir =
            std::env::temp_dir().join(format!("ra-e2e-{}-{}", opts.run_id, Uuid::new_v4()));
        std::fs::create_dir_all(&telemetry_dir).expect("create temp telemetry dir");

        // 1. Bind all 4 node TCP listeners upfront so the full-mesh peers map points to live ports
        let mut node_listeners = BTreeMap::new();
        let mut node_urls = BTreeMap::new();
        for id in 1..=4u32 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind node listener");
            let addr = listener.local_addr().expect("node local_addr");
            node_urls.insert(id, format!("http://{addr}"));
            node_listeners.insert(id, listener);
        }

        // 2. Bind the 5th server (Real Monitor Collector + Passive Storage Gateway)
        let monitor_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind monitor listener");
        let monitor_addr = monitor_listener.local_addr().expect("monitor local_addr");
        let monitor_url = format!("http://{monitor_addr}");

        let mon_cfg = MonitorConfig {
            bind_addr: monitor_addr.to_string(),
            run_id: opts.run_id.clone(),
            peers: node_urls.clone(),
            internal_token: TEST_TOKEN.into(),
            database_url: "postgres://cinema_app:cinema@127.0.0.1:5432/cinema".into(),
            db_max_connections: 1,
            demo_reset_enabled: true,
            test_mode: true,
            static_dir: None,
            telemetry_dir: telemetry_dir.to_string_lossy().to_string(),
        };
        let lazy_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy(&mon_cfg.database_url)
            .expect("lazy pool");
        let monitor_state = MonitorState::new(mon_cfg, lazy_pool);
        *monitor_state.current_fault_mode.write().await = opts.fault_mode;
        *monitor_state.current_cs_mode.write().await = opts.cs_mode;
        monitor_state
            .current_cs_hold_ms
            .store(opts.cs_hold_ms, Ordering::Relaxed);
        monitor_state
            .current_lease_ttl_ms
            .store(opts.lease_ttl_ms, Ordering::Relaxed);

        let storage = PassiveStorageState::new(Arc::clone(&monitor_state));

        let monitor_routes = Router::new()
            .route("/internal/events", post(collector::ingest_events))
            .route(
                "/internal/monitor/ingest-toggle",
                post(collector::toggle_ingest),
            )
            .route("/api/snapshot", get(collector::get_snapshot))
            .route("/api/events", get(collector::get_events))
            .route("/api/metrics", get(collector::get_metrics))
            .with_state(Arc::clone(&monitor_state));

        let storage_routes = Router::new()
            .route("/health", get(storage_health))
            .route("/internal/storage/movies", get(storage_movies))
            .route("/internal/storage/showtimes", get(storage_showtimes))
            .route("/internal/storage/showtimes/:id/seats", get(storage_seats))
            .route(
                "/internal/storage/bookings",
                post(storage_book).get(storage_lookup_booking),
            )
            .route("/internal/storage/sandbox-book", post(storage_sandbox_book))
            .with_state(Arc::clone(&storage));

        let combined_router = monitor_routes.merge(storage_routes);
        let mut server_handles = Vec::with_capacity(5);
        server_handles.push(tokio::spawn(async move {
            let _ = axum::serve(
                monitor_listener,
                combined_router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        }));

        // 3. Spin up all 4 real Node Axum TCP servers with full-mesh peers
        let mut node_states = BTreeMap::new();
        for id in 1..=4u32 {
            let mut peers = node_urls.clone();
            peers.remove(&id);
            let cfg = NodeConfig {
                node_id: id,
                bind_addr: node_urls[&id].clone(),
                run_id: opts.run_id.clone(),
                peers,
                monitor_url: monitor_url.clone(),
                internal_token: TEST_TOKEN.into(),
                fault_mode: opts.fault_mode,
                suspect_timeout_ms: opts.suspect_timeout_ms,
                lease_ttl_ms: opts.lease_ttl_ms,
                cs_mode: opts.cs_mode,
                cs_hold_ms: opts.cs_hold_ms,
                demo_fault_controls: true,
                test_mode: true,
                static_dir: None,
                auto_connected: true,
            };
            let state = AppState::new(cfg);
            if opts.spawn_fd_loops {
                spawn_background_loops(Arc::clone(&state));
            }
            let router = node::build_router(Arc::clone(&state));
            let listener = node_listeners.remove(&id).expect("listener present");
            server_handles.push(tokio::spawn(async move {
                let _ = axum::serve(
                    listener,
                    router.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await;
            }));
            node_states.insert(id, state);
        }

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .expect("test http client");

        Self {
            run_id: opts.run_id,
            monitor_url,
            monitor_state,
            storage,
            node_urls,
            node_states,
            server_handles,
            telemetry_dir,
            client,
        }
    }

    async fn shutdown(self) {
        for st in self.node_states.values() {
            st.shutting_down.store(true, Ordering::SeqCst);
        }
        for h in &self.server_handles {
            h.abort();
        }
        self.monitor_state.flush_jsonl().await;
        let dir = self.telemetry_dir.clone();
        drop(self);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn url(&self, node_id: NodeId) -> &str {
        self.node_urls[&node_id].as_str()
    }

    async fn submit_booking(
        &self,
        node_id: NodeId,
        showtime_id: i64,
        seat_id: i64,
    ) -> CreateBookingAccepted {
        let resp = self
            .client
            .post(format!("{}/api/bookings", self.url(node_id)))
            .json(&CreateBookingRequest {
                showtime_id,
                seat_id,
                seat_ids: Vec::new(),
                customer_name: format!("Guest N{node_id}"),
                client_request_id: Some(Uuid::new_v4()),
            })
            .send()
            .await
            .expect("POST /api/bookings");
        assert_eq!(
            resp.status(),
            StatusCode::ACCEPTED,
            "expected 202 Accepted from N{node_id}"
        );
        resp.json().await.expect("CreateBookingAccepted json")
    }

    async fn get_job(&self, node_id: NodeId, request_id: Uuid) -> BookingJobRecord {
        let resp = self
            .client
            .get(format!(
                "{}/api/booking-requests/{request_id}",
                self.url(node_id)
            ))
            .send()
            .await
            .expect("GET /api/booking-requests");
        assert_eq!(resp.status(), StatusCode::OK);
        resp.json().await.expect("BookingJobRecord json")
    }

    async fn poll_job_terminal(
        &self,
        node_id: NodeId,
        request_id: Uuid,
        timeout: Duration,
    ) -> BookingJobRecord {
        let deadline = Instant::now() + timeout;
        loop {
            let job = self.get_job(node_id, request_id).await;
            if matches!(
                job.status,
                JobStatus::Success
                    | JobStatus::SeatTaken
                    | JobStatus::Failed
                    | JobStatus::PartitionBlocked
                    | JobStatus::Syncing
            ) {
                return job;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for N{node_id} job {request_id} (last status={:?}, replies={}/{}, pending={:?})",
                job.status,
                job.replies_received,
                job.replies_expected,
                job.pending_peers
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn get_node_status(&self, node_id: NodeId) -> NodeStatusDto {
        let resp = self
            .client
            .get(format!("{}/api/node/status", self.url(node_id)))
            .send()
            .await
            .expect("GET /api/node/status");
        assert_eq!(resp.status(), StatusCode::OK);
        resp.json().await.expect("NodeStatusDto json")
    }

    async fn set_fault(&self, node_id: NodeId, req: NodeFaultRequest) -> Value {
        let resp = self
            .client
            .post(format!("{}/api/node/fault", self.url(node_id)))
            .json(&req)
            .send()
            .await
            .expect("POST /api/node/fault");
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "POST /api/node/fault failed on N{node_id}"
        );
        resp.json().await.expect("fault response json")
    }

    async fn set_cs_config(
        &self,
        node_id: NodeId,
        cs_mode: CsMode,
        cs_hold_ms: u64,
        lease_ttl_ms: u64,
    ) {
        let resp = self
            .client
            .post(format!("{}/api/node/cs/config", self.url(node_id)))
            .json(&CsConfigRequest {
                target_node_id: Some(node_id),
                cs_mode,
                cs_hold_ms,
                lease_ttl_ms,
                release_held: false,
            })
            .send()
            .await
            .expect("POST /api/node/cs/config");
        assert_eq!(resp.status(), StatusCode::OK);
    }

    async fn get_metrics(&self) -> MetricsResponse {
        let resp = self
            .client
            .get(format!(
                "{}/api/metrics?run_id={}",
                self.monitor_url, self.run_id
            ))
            .send()
            .await
            .expect("GET /api/metrics");
        assert_eq!(resp.status(), StatusCode::OK);
        resp.json().await.expect("MetricsResponse json")
    }

    async fn get_snapshot(&self) -> RunSnapshot {
        let resp = self
            .client
            .get(format!(
                "{}/api/snapshot?run_id={}",
                self.monitor_url, self.run_id
            ))
            .send()
            .await
            .expect("GET /api/snapshot");
        assert_eq!(resp.status(), StatusCode::OK);
        resp.json().await.expect("RunSnapshot json")
    }

    async fn get_all_events(&self) -> Vec<IngestedEvent> {
        let mut all = Vec::new();
        let mut after = 0u64;
        loop {
            let resp = self
                .client
                .get(format!(
                    "{}/api/events?run_id={}&after={after}",
                    self.monitor_url, self.run_id
                ))
                .send()
                .await
                .expect("GET /api/events");
            assert_eq!(resp.status(), StatusCode::OK);
            let page: EventsResponse = resp.json().await.expect("EventsResponse json");
            if page.events.is_empty() {
                break;
            }
            after = page.events.last().unwrap().ingest_seq;
            all.extend(page.events);
        }
        all
    }

    async fn wait_for_dag_pass(
        &self,
        expected_outcomes: usize,
        expected_req_msgs: usize,
        expected_rep_msgs: usize,
        timeout: Duration,
    ) -> MetricsResponse {
        let deadline = Instant::now() + timeout;
        loop {
            let m = self.get_metrics().await;
            if m.cs_check == "FAIL" {
                let snap = self.get_snapshot().await;
                panic!(
                    "Causal DAG Verifier reported FAIL for run {}: {} (metrics={:?})",
                    self.run_id, snap.mutex_detail, m
                );
            }
            let total_done = m.success + m.seat_taken + m.error;
            if m.cs_check == "PASS"
                && total_done == expected_outcomes
                && m.request_msgs == expected_req_msgs
                && m.reply_msgs == expected_rep_msgs
            {
                // Brief settle check so any stray late telemetry is also observed
                sleep(Duration::from_millis(80)).await;
                return self.get_metrics().await;
            }
            if Instant::now() >= deadline {
                let snap = self.get_snapshot().await;
                panic!(
                    "Timed out waiting for DAG PASS (expected outcomes={expected_outcomes}, req={expected_req_msgs}, rep={expected_rep_msgs}): got metrics={:?}, snapshot_status={}, detail={}",
                    m, snap.mutex_status, snap.mutex_detail
                );
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    async fn wait_for_node_held(&self, node_id: NodeId, resource: ResourceId, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let st = self.get_node_status(node_id).await;
            if st
                .resources
                .iter()
                .any(|r| r.resource == resource && r.state == RaStateLabel::Held)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for N{node_id} to enter HELD on {:?}",
                resource
            );
            sleep(Duration::from_millis(15)).await;
        }
    }

    async fn wait_for_epoch(
        &self,
        nodes: &[NodeId],
        expected_epoch: u64,
        expected_members: &[NodeId],
        timeout: Duration,
    ) {
        let deadline = Instant::now() + timeout;
        loop {
            let mut all_ok = true;
            for &nid in nodes {
                let st = self.get_node_status(nid).await;
                if st.epoch != expected_epoch
                    || st.active_members != expected_members
                    || !st.is_synced
                {
                    all_ok = false;
                    break;
                }
            }
            if all_ok {
                return;
            }
            if Instant::now() >= deadline {
                let mut diag = Vec::new();
                for &nid in nodes {
                    let st = self.get_node_status(nid).await;
                    diag.push(format!(
                        "N{}: ep={}, synced={}, members={:?}, fault={:?}",
                        nid, st.epoch, st.is_synced, st.active_members, st.active_fault
                    ));
                }
                panic!(
                    "timed out waiting for nodes {:?} to reach epoch {} members {:?}: {}",
                    nodes,
                    expected_epoch,
                    expected_members,
                    diag.join(" | ")
                );
            }
            sleep(Duration::from_millis(50)).await;
        }
    }
}

// =========================================================================
// Test 1: TC01 — Single node booking, exact 6 logical RA msgs & DAG PASS
// =========================================================================

#[tokio::test]
async fn e2e_tc01_single_node_booking_exact_6_logical_msgs_and_dag_pass() {
    let mut opts = ClusterOptions::strict_ra("e2e-tc01");
    // Spawn FD loops even in STRICT_RA to verify Heartbeat stays strictly OFF in STRICT_RA.
    opts.spawn_fd_loops = true;
    let cluster = TestCluster::start(opts).await;

    let acc = cluster.submit_booking(1, 101, 5).await;
    let job = cluster
        .poll_job_terminal(1, acc.request_id, Duration::from_secs(10))
        .await;

    assert_eq!(job.status, JobStatus::Success);
    assert_eq!(job.replies_received, 3);
    assert_eq!(job.replies_expected, 3);
    let ticket = job.ticket.expect("booking ticket must be returned");
    assert_eq!(ticket.showtime_id, 101);
    assert_eq!(ticket.seat_id, 5);
    assert_eq!(ticket.booked_by_node, 1);

    // Storage holds exact 1 ticket and GET /api/bookings?request_id=... returns it
    assert_eq!(cluster.storage.booking_count(), 1);
    let lookup_resp = cluster
        .client
        .get(format!(
            "{}/api/bookings?request_id={}",
            cluster.url(1),
            acc.request_id
        ))
        .send()
        .await
        .expect("lookup booking");
    assert_eq!(lookup_resp.status(), StatusCode::OK);
    let looked_up: TicketDto = lookup_resp.json().await.expect("ticket json");
    assert_eq!(looked_up.ticket_id, ticket.ticket_id);

    // Real Monitor metrics + Causal Happens-Before DAG Verifier
    let m = cluster
        .wait_for_dag_pass(1, 3, 3, Duration::from_secs(8))
        .await;
    assert_eq!(m.run_id, "e2e-tc01");
    assert_eq!(m.request_count, 1);
    assert_eq!(m.success, 1);
    assert_eq!(m.seat_taken, 0);
    assert_eq!(m.error, 0);
    assert_eq!(m.request_msgs, 3);
    assert_eq!(m.reply_msgs, 3);
    assert_eq!(m.retries, 0);
    assert_eq!(m.cs_check, "PASS");

    let snap = cluster.get_snapshot().await;
    assert_eq!(snap.mutex_status, "PASS");

    // Verify STRICT_RA emitted zero Heartbeat events
    let events = cluster.get_all_events().await;
    assert!(
        events.iter().all(|e| e.event.kind != EventKind::Heartbeat),
        "STRICT_RA must never emit Heartbeat events"
    );

    cluster.shutdown().await;
}

// =========================================================================
// Test 2: TC02 — 4 nodes contend same seat -> 1 SUCCESS, 3 SEAT_TAKEN, 24 msgs
// =========================================================================

#[tokio::test]
async fn e2e_tc02_four_nodes_contend_same_seat_1_success_3_seat_taken_24_msgs() {
    let mut opts = ClusterOptions::strict_ra("e2e-tc02");
    opts.cs_hold_ms = 80;
    let cluster = TestCluster::start(opts).await;

    let (a1, a2, a3, a4) = tokio::join!(
        cluster.submit_booking(1, 101, 5),
        cluster.submit_booking(2, 101, 5),
        cluster.submit_booking(3, 101, 5),
        cluster.submit_booking(4, 101, 5),
    );

    let (j1, j2, j3, j4) = tokio::join!(
        cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(12)),
        cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(12)),
        cluster.poll_job_terminal(3, a3.request_id, Duration::from_secs(12)),
        cluster.poll_job_terminal(4, a4.request_id, Duration::from_secs(12)),
    );

    let jobs = [j1, j2, j3, j4];
    let successes = jobs
        .iter()
        .filter(|j| j.status == JobStatus::Success)
        .count();
    let seat_taken = jobs
        .iter()
        .filter(|j| j.status == JobStatus::SeatTaken)
        .count();
    assert_eq!(successes, 1, "exact 1 node must succeed: {:?}", jobs);
    assert_eq!(
        seat_taken, 3,
        "exact 3 nodes must get SEAT_TAKEN: {:?}",
        jobs
    );
    assert_eq!(cluster.storage.booking_count(), 1);

    let winner_ticket = jobs
        .iter()
        .find_map(|j| j.ticket.as_ref())
        .expect("winner must have ticket");
    let stored = cluster
        .storage
        .get_booking(101, 5)
        .expect("stored ticket for 101:5");
    assert_eq!(stored.booked_by_node, winner_ticket.booked_by_node);

    let m = cluster
        .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
        .await;
    assert_eq!(m.request_count, 4);
    assert_eq!(m.success, 1);
    assert_eq!(m.seat_taken, 3);
    assert_eq!(m.error, 0);
    assert_eq!(m.request_msgs, 12);
    assert_eq!(m.reply_msgs, 12);
    assert_eq!(m.cs_check, "PASS");

    cluster.shutdown().await;
}

// =========================================================================
// Test 3: TC03, TC04, TC05 — Parallel different seats & showtimes
// =========================================================================

#[tokio::test]
async fn e2e_tc03_tc04_tc05_parallel_different_seats_and_showtimes() {
    // --- TC03: 4 nodes concurrently book distinct seats (101, 1..=4) -> 4 SUCCESS ---
    {
        let mut opts = ClusterOptions::strict_ra("e2e-tc03");
        opts.cs_hold_ms = 60;
        let cluster = TestCluster::start(opts).await;

        let (a1, a2, a3, a4) = tokio::join!(
            cluster.submit_booking(1, 101, 1),
            cluster.submit_booking(2, 101, 2),
            cluster.submit_booking(3, 101, 3),
            cluster.submit_booking(4, 101, 4),
        );
        let (j1, j2, j3, j4) = tokio::join!(
            cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(3, a3.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(4, a4.request_id, Duration::from_secs(10)),
        );
        for (idx, j) in [j1, j2, j3, j4].iter().enumerate() {
            assert_eq!(j.status, JobStatus::Success, "TC03 node {} failed", idx + 1);
        }
        assert_eq!(cluster.storage.booking_count(), 4);

        let m = cluster
            .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
            .await;
        assert_eq!(m.success, 4);
        assert_eq!(m.seat_taken, 0);
        assert_eq!(m.cs_check, "PASS");
        cluster.shutdown().await;
    }

    // --- TC04: N1/N3 contend on (101, 5) while N2/N4 contend on (101, 6) -> 2 SUCCESS, 2 SEAT_TAKEN ---
    {
        let mut opts = ClusterOptions::strict_ra("e2e-tc04");
        opts.cs_hold_ms = 60;
        let cluster = TestCluster::start(opts).await;

        let (a1, a2, a3, a4) = tokio::join!(
            cluster.submit_booking(1, 101, 5),
            cluster.submit_booking(2, 101, 6),
            cluster.submit_booking(3, 101, 5),
            cluster.submit_booking(4, 101, 6),
        );
        let (j1, j2, j3, j4) = tokio::join!(
            cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(3, a3.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(4, a4.request_id, Duration::from_secs(10)),
        );
        let seat5_ok = [j1.status, j3.status]
            .iter()
            .filter(|&&s| s == JobStatus::Success)
            .count();
        let seat5_taken = [j1.status, j3.status]
            .iter()
            .filter(|&&s| s == JobStatus::SeatTaken)
            .count();
        let seat6_ok = [j2.status, j4.status]
            .iter()
            .filter(|&&s| s == JobStatus::Success)
            .count();
        let seat6_taken = [j2.status, j4.status]
            .iter()
            .filter(|&&s| s == JobStatus::SeatTaken)
            .count();

        assert_eq!((seat5_ok, seat5_taken), (1, 1));
        assert_eq!((seat6_ok, seat6_taken), (1, 1));
        assert_eq!(cluster.storage.booking_count(), 2);

        let m = cluster
            .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
            .await;
        assert_eq!(m.success, 2);
        assert_eq!(m.seat_taken, 2);
        assert_eq!(m.cs_check, "PASS");
        cluster.shutdown().await;
    }

    // --- TC05: N1 (101,5), N2 & N4 contend (102,5), N3 (103,5) -> 3 SUCCESS, 1 SEAT_TAKEN ---
    {
        let mut opts = ClusterOptions::strict_ra("e2e-tc05");
        opts.cs_hold_ms = 60;
        let cluster = TestCluster::start(opts).await;

        let (a1, a2, a3, a4) = tokio::join!(
            cluster.submit_booking(1, 101, 5),
            cluster.submit_booking(2, 102, 5),
            cluster.submit_booking(3, 103, 5),
            cluster.submit_booking(4, 102, 5),
        );
        let (j1, j2, j3, j4) = tokio::join!(
            cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(3, a3.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(4, a4.request_id, Duration::from_secs(10)),
        );

        assert_eq!(j1.status, JobStatus::Success);
        assert_eq!(j3.status, JobStatus::Success);
        let s102_ok = [j2.status, j4.status]
            .iter()
            .filter(|&&s| s == JobStatus::Success)
            .count();
        let s102_taken = [j2.status, j4.status]
            .iter()
            .filter(|&&s| s == JobStatus::SeatTaken)
            .count();
        assert_eq!((s102_ok, s102_taken), (1, 1));
        assert_eq!(cluster.storage.booking_count(), 3);

        let m = cluster
            .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
            .await;
        assert_eq!(m.success, 3);
        assert_eq!(m.seat_taken, 1);
        assert_eq!(m.cs_check, "PASS");
        cluster.shutdown().await;
    }
}

// =========================================================================
// Test 4: TC06 — Equal timestamp tie-break deterministic order N1 -> N2 -> N3 -> N4
// =========================================================================

#[tokio::test]
async fn e2e_tc06_equal_timestamp_tie_break_deterministic_order_n1_to_n4() {
    let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc06")).await;

    // Step 1: Prepare all 4 fresh nodes (clock = 0) with outbound barrier enabled
    for nid in 1..=4u32 {
        let resp = cluster
            .client
            .post(format!("{}/internal/test/prepare", cluster.url(nid)))
            .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
            .json(&TestPrepareRequest {
                run_id: Some(cluster.run_id.clone()),
                fault_mode: Some(FaultMode::StrictRa),
                delay_ms: None,
                cs_hold_ms: Some(30),
                lease_ttl_ms: None,
                barrier_hold_outbound: Some(true),
                sandbox_mode: None,
            })
            .send()
            .await
            .expect("prepare");
        assert_eq!(resp.status(), StatusCode::OK);
    }

    // Step 2: Submit bookings on all 4 nodes via /internal/test/start (held at outbound barrier)
    let mut req_ids = BTreeMap::new();
    for nid in 1..=4u32 {
        let resp = cluster
            .client
            .post(format!("{}/internal/test/start", cluster.url(nid)))
            .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
            .json(&TestStartRequest {
                run_id: Some(cluster.run_id.clone()),
                action: "SUBMIT_BOOKING".into(),
                booking: None,
                showtime_id: Some(101),
                seat_id: Some(5),
                customer_name: Some(format!("Guest N{nid}")),
            })
            .send()
            .await
            .expect("start submit");
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let acc: CreateBookingAccepted = resp.json().await.expect("accepted json");
        req_ids.insert(nid, acc.request_id);
    }

    // Step 3: Wait until ALL 4 nodes have atomically entered WANTED with request_ts == 1
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut all_ready = true;
        for (&nid, &rid) in &req_ids {
            let job = cluster.get_job(nid, rid).await;
            if job.status != JobStatus::Waiting || job.request_ts != Some(1) {
                all_ready = false;
                break;
            }
        }
        if all_ready {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for all 4 nodes to reach WANTED with request_ts=1"
        );
        sleep(Duration::from_millis(15)).await;
    }

    // Step 4: Release outbound barriers simultaneously across all 4 nodes
    let release_futs = (1..=4u32).map(|nid| {
        let client = cluster.client.clone();
        let url = format!("{}/internal/test/start", cluster.url(nid));
        let rid = cluster.run_id.clone();
        async move {
            let resp = client
                .post(url)
                .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
                .json(&TestStartRequest {
                    run_id: Some(rid),
                    action: "RELEASE_BARRIER".into(),
                    booking: None,
                    showtime_id: None,
                    seat_id: None,
                    customer_name: None,
                })
                .send()
                .await
                .expect("release barrier");
            assert_eq!(resp.status(), StatusCode::OK);
        }
    });
    futures_util::future::join_all(release_futs).await;

    // Step 5: Poll all 4 jobs until terminal
    let j1 = cluster
        .poll_job_terminal(1, req_ids[&1], Duration::from_secs(12))
        .await;
    let j2 = cluster
        .poll_job_terminal(2, req_ids[&2], Duration::from_secs(12))
        .await;
    let j3 = cluster
        .poll_job_terminal(3, req_ids[&3], Duration::from_secs(12))
        .await;
    let j4 = cluster
        .poll_job_terminal(4, req_ids[&4], Duration::from_secs(12))
        .await;

    // All 4 requests MUST have request_ts == 1; Node 1 wins SUCCESS, N2..N4 get SEAT_TAKEN
    assert_eq!(j1.request_ts, Some(1));
    assert_eq!(j2.request_ts, Some(1));
    assert_eq!(j3.request_ts, Some(1));
    assert_eq!(j4.request_ts, Some(1));
    assert_eq!(j1.status, JobStatus::Success);
    assert_eq!(j2.status, JobStatus::SeatTaken);
    assert_eq!(j3.status, JobStatus::SeatTaken);
    assert_eq!(j4.status, JobStatus::SeatTaken);

    // Exact CS entry order observed at Storage Gateway MUST be deterministic [1, 2, 3, 4]
    let order = cluster.storage.book_call_nodes_for(ResourceId::new(101, 5));
    assert_eq!(
        order,
        vec![1, 2, 3, 4],
        "equal-timestamp tie-break must enter CS strictly in order N1 -> N2 -> N3 -> N4"
    );

    let m = cluster
        .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
        .await;
    assert_eq!(m.success, 1);
    assert_eq!(m.seat_taken, 3);
    assert_eq!(m.cs_check, "PASS");

    cluster.shutdown().await;
}

// =========================================================================
// Test 5: TC07, TC08, TC12 — Defer while HELD, delayed peer, already-sold seat
// =========================================================================

#[tokio::test]
async fn e2e_tc07_tc08_tc12_defer_while_held_delayed_peer_and_already_sold_seat() {
    // --- TC07 + TC12: N1 holds (101,5), defers N2 -> N1 SUCCESS, N2 SEAT_TAKEN; then N3 books sold seat (6 msgs) ---
    {
        let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc07-tc12")).await;
        cluster.set_cs_config(1, CsMode::Auto, 400, 5000).await;

        let a1 = cluster.submit_booking(1, 101, 5).await;
        cluster
            .wait_for_node_held(1, ResourceId::new(101, 5), Duration::from_secs(5))
            .await;

        // Submit N2 while N1 is actively HELD inside CS
        let a2 = cluster.submit_booking(2, 101, 5).await;

        let (j1, j2) = tokio::join!(
            cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
        );
        assert_eq!(j1.status, JobStatus::Success);
        assert_eq!(j2.status, JobStatus::SeatTaken);

        let m_tc07 = cluster
            .wait_for_dag_pass(2, 6, 6, Duration::from_secs(8))
            .await;
        assert_eq!(m_tc07.success, 1);
        assert_eq!(m_tc07.seat_taken, 1);
        assert_eq!(m_tc07.cs_check, "PASS");

        // Confirm Monitor recorded N1 deferring N2 while HELD
        let events = cluster.get_all_events().await;
        assert!(
            events.iter().any(|ie| {
                ie.event.kind == EventKind::ReplyDeferred
                    && ie.event.node_id == 1
                    && ie.event.peer_id == Some(2)
                    && ie.event.resource == Some(ResourceId::new(101, 5))
            }),
            "expected N1 to emit ReplyDeferred for N2 while HELD"
        );

        // TC12: Book already-sold seat (101, 5) from N3 -> must still run full 6-msg RA round
        cluster.set_cs_config(1, CsMode::Auto, 0, 5000).await;
        let a3 = cluster.submit_booking(3, 101, 5).await;
        let j3 = cluster
            .poll_job_terminal(3, a3.request_id, Duration::from_secs(10))
            .await;
        assert_eq!(j3.status, JobStatus::SeatTaken);
        assert_eq!(j3.replies_received, 3);
        assert_eq!(j3.replies_expected, 3);

        let m_tc12 = cluster
            .wait_for_dag_pass(3, 9, 9, Duration::from_secs(8))
            .await;
        assert_eq!(m_tc12.success, 1);
        assert_eq!(m_tc12.seat_taken, 2);
        assert_eq!(m_tc12.request_msgs, 9);
        assert_eq!(m_tc12.reply_msgs, 9);
        assert_eq!(m_tc12.cs_check, "PASS");

        cluster.shutdown().await;
    }

    // --- TC08: N4 injects LAG_TIMEOUT (350ms) -> N1 waits for delayed REPLY and succeeds ---
    {
        let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc08")).await;
        cluster
            .set_fault(
                4,
                NodeFaultRequest {
                    fault: FaultKind::LagTimeout,
                    delay_ms: 350,
                    drop_rate: 0.0,
                    blocked_peers: Vec::new(),
                    trigger_rejoin: false,
                },
            )
            .await;

        let started = Instant::now();
        let a1 = cluster.submit_booking(1, 101, 5).await;
        let j1 = cluster
            .poll_job_terminal(1, a1.request_id, Duration::from_secs(10))
            .await;
        let elapsed = started.elapsed();

        assert_eq!(j1.status, JobStatus::Success);
        assert_eq!(j1.replies_received, 3);
        assert!(
            elapsed >= Duration::from_millis(300),
            "N1 should wait for delayed N4 REPLY (elapsed={:?})",
            elapsed
        );

        let m = cluster
            .wait_for_dag_pass(1, 3, 3, Duration::from_secs(8))
            .await;
        assert_eq!(m.request_msgs, 3);
        assert_eq!(m.reply_msgs, 3);
        assert_eq!(m.cs_check, "PASS");

        cluster.shutdown().await;
    }
}

// =========================================================================
// Test 6: TC09 & TC16 — STRICT_RA dead node blocks at 2/3 & revive stays unsynced
// =========================================================================

#[tokio::test]
async fn e2e_tc09_tc16_strict_ra_dead_node_blocks_and_revive_stays_unsynced() {
    let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc09-tc16")).await;

    // TC09: N4 goes DEAD -> N1 books (101, 5) -> reaches 2/3 REPLY, NEVER enters CS
    cluster
        .set_fault(
            4,
            NodeFaultRequest {
                fault: FaultKind::Dead,
                delay_ms: 0,
                drop_rate: 0.0,
                blocked_peers: Vec::new(),
                trigger_rejoin: false,
            },
        )
        .await;

    let a1 = cluster.submit_booking(1, 101, 5).await;

    // Wait until N2 and N3 have replied (2/3) while N4 remains pending
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let j = cluster.get_job(1, a1.request_id).await;
        if j.replies_received == 2 && j.pending_peers == vec![4] {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected N1 to reach 2/3 replies waiting on N4; got {:?}",
            j
        );
        sleep(Duration::from_millis(20)).await;
    }

    // Hold to prove N1 retries against dead N4 without ever entering CS
    sleep(Duration::from_millis(600)).await;
    let j_after = cluster.get_job(1, a1.request_id).await;
    assert!(
        matches!(j_after.status, JobStatus::Waiting | JobStatus::Blocked),
        "STRICT_RA must remain Waiting/Blocked on missing REPLY, got {:?}",
        j_after.status
    );
    assert_eq!(j_after.replies_received, 2);
    assert_eq!(j_after.replies_expected, 3);
    assert_eq!(j_after.pending_peers, vec![4]);
    assert_eq!(
        cluster.storage.booking_count(),
        0,
        "storage must stay empty while CS is blocked"
    );

    // TC16: N4 disables DEAD in STRICT_RA -> MUST stay is_synced=false & reject bookings with 503 NODE_SYNCING_REJOIN
    let revive_body = cluster
        .set_fault(
            4,
            NodeFaultRequest {
                fault: FaultKind::None,
                delay_ms: 0,
                drop_rate: 0.0,
                blocked_peers: Vec::new(),
                trigger_rejoin: true,
            },
        )
        .await;
    assert_eq!(revive_body["is_synced"], false);
    assert_eq!(revive_body["rejoin_hung_strict_ra"], true);

    let st4 = cluster.get_node_status(4).await;
    assert!(
        !st4.is_synced,
        "STRICT_RA node revived after crash must remain is_synced == false"
    );

    let reject_resp = cluster
        .client
        .post(format!("{}/api/bookings", cluster.url(4)))
        .json(&CreateBookingRequest {
            showtime_id: 101,
            seat_id: 6,
            seat_ids: Vec::new(),
            customer_name: "Guest N4".into(),
            client_request_id: Some(Uuid::new_v4()),
        })
        .send()
        .await
        .expect("POST /api/bookings on unsynced N4");
    assert_eq!(reject_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let reject_json: Value = reject_resp.json().await.expect("error json");
    assert_eq!(reject_json["error"], "NODE_SYNCING_REJOIN");

    // N1 still cannot enter CS because unsynced N4 refuses RA in STRICT_RA
    sleep(Duration::from_millis(400)).await;
    assert_eq!(cluster.storage.booking_count(), 0);
    let snap = cluster.get_snapshot().await;
    assert_eq!(snap.booking_success, 0);

    cluster.shutdown().await;
}

// =========================================================================
// Test 7: TC11 — Monitor ingest OFF -> bookings succeed, DAG INCONCLUSIVE
// =========================================================================

#[tokio::test]
async fn e2e_tc11_monitor_ingest_off_bookings_succeed_and_dag_inconclusive() {
    let mut opts = ClusterOptions::strict_ra("e2e-tc11");
    opts.cs_hold_ms = 50;
    let cluster = TestCluster::start(opts).await;

    // Disable Monitor telemetry ingest (Storage Gateway stays up!)
    let off_resp = cluster
        .client
        .post(format!(
            "{}/internal/monitor/ingest-toggle",
            cluster.monitor_url
        ))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&IngestToggleRequest { enabled: false })
        .send()
        .await
        .expect("toggle ingest off");
    assert_eq!(off_resp.status(), StatusCode::OK);
    let off_body: Value = off_resp.json().await.expect("toggle body");
    assert_eq!(off_body["ingest_enabled"], false);

    // N1 & N2 contend on (101, 5) while Monitor ingest is OFF -> RA & Storage still succeed!
    let (a1, a2) = tokio::join!(
        cluster.submit_booking(1, 101, 5),
        cluster.submit_booking(2, 101, 5),
    );
    let (j1, j2) = tokio::join!(
        cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
        cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
    );
    let successes = [j1.status, j2.status]
        .iter()
        .filter(|&&s| s == JobStatus::Success)
        .count();
    let taken = [j1.status, j2.status]
        .iter()
        .filter(|&&s| s == JobStatus::SeatTaken)
        .count();
    assert_eq!((successes, taken), (1, 1));
    assert_eq!(cluster.storage.booking_count(), 1);

    // Wait briefly so nodes attempt telemetry delivery while ingest is OFF
    sleep(Duration::from_millis(150)).await;

    // Turn Monitor ingest back ON
    let on_resp = cluster
        .client
        .post(format!(
            "{}/internal/monitor/ingest-toggle",
            cluster.monitor_url
        ))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&IngestToggleRequest { enabled: true })
        .send()
        .await
        .expect("toggle ingest on");
    assert_eq!(on_resp.status(), StatusCode::OK);

    // Run another booking after re-enabling ingest to confirm Monitor NEVER returns a false PASS
    let a3 = cluster.submit_booking(3, 101, 6).await;
    let j3 = cluster
        .poll_job_terminal(3, a3.request_id, Duration::from_secs(10))
        .await;
    assert_eq!(j3.status, JobStatus::Success);
    sleep(Duration::from_millis(200)).await;

    let snap = cluster.get_snapshot().await;
    let m = cluster.get_metrics().await;
    assert_eq!(
        snap.mutex_status, "INCONCLUSIVE",
        "snapshot must report INCONCLUSIVE after ingest gap, got {} ({})",
        snap.mutex_status, snap.mutex_detail
    );
    assert_eq!(
        m.cs_check, "INCONCLUSIVE",
        "metrics must report INCONCLUSIVE after ingest gap, got {}",
        m.cs_check
    );

    cluster.shutdown().await;
}

// =========================================================================
// Test 8: TC15 — Deterministic DB rollback releases CS & next waiter succeeds
// =========================================================================

#[tokio::test]
async fn e2e_tc15_deterministic_db_rollback_releases_cs_and_next_waiter_succeeds() {
    let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc15")).await;

    // Inject deterministic 503 DB_ROLLED_BACK_READ_ERR on the 1st write attempt for (101, 5)
    cluster
        .storage
        .inject_deterministic_rollback(ResourceId::new(101, 5), 1);
    // Hold N1 in CS briefly so N2 arrives and gets deferred before N1 hits storage
    cluster.set_cs_config(1, CsMode::Auto, 250, 5000).await;

    let a1 = cluster.submit_booking(1, 101, 5).await;
    cluster
        .wait_for_node_held(1, ResourceId::new(101, 5), Duration::from_secs(5))
        .await;

    let a2 = cluster.submit_booking(2, 101, 5).await;

    let (j1, j2) = tokio::join!(
        cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(10)),
        cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(10)),
    );

    assert_eq!(j1.status, JobStatus::Failed);
    assert_eq!(j1.error_code.as_deref(), Some("DB_ROLLED_BACK_READ_ERR"));
    assert_eq!(
        j2.status,
        JobStatus::Success,
        "waiting N2 must receive deferred REPLY and succeed after N1 deterministic rollback"
    );
    let stored = cluster
        .storage
        .get_booking(101, 5)
        .expect("N2 booking must be stored");
    assert_eq!(stored.booked_by_node, 2);
    assert_eq!(cluster.storage.booking_count(), 1);

    let m = cluster
        .wait_for_dag_pass(2, 6, 6, Duration::from_secs(8))
        .await;
    assert_eq!(m.error, 1);
    assert_eq!(m.success, 1);
    assert_eq!(m.request_msgs, 6);
    assert_eq!(m.reply_msgs, 6);
    assert_eq!(m.cs_check, "PASS");

    cluster.shutdown().await;
}

// =========================================================================
// Test 9: TC17 & TC18 — Sandbox RA_OFF double booking vs RA_ON safety
// =========================================================================

#[tokio::test]
async fn e2e_tc17_tc18_sandbox_ra_off_double_booking_vs_ra_on_safety() {
    // --- TC17: RA_OFF with read barrier -> all 4 SUCCESS (double_booked=true, success_count=4) ---
    {
        let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc17")).await;

        let futs = (1..=4u32).map(|nid| {
            let client = cluster.client.clone();
            let url = format!("{}/internal/test/sandbox-book", cluster.url(nid));
            let rid = cluster.run_id.clone();
            async move {
                let resp = client
                    .post(url)
                    .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
                    .json(&TestSandboxRequest {
                        run_id: Some(rid),
                        attempt_id: Some(Uuid::new_v4()),
                        mode: "RA_OFF".into(),
                        showtime_id: 101,
                        seat_id: 5,
                        read_delay_ms: 50,
                        use_read_barrier: true,
                        expected_participants: Some(4),
                    })
                    .send()
                    .await
                    .expect("sandbox RA_OFF");
                assert_eq!(resp.status(), StatusCode::OK);
                resp.json::<StorageSandboxResponse>()
                    .await
                    .expect("sandbox resp")
            }
        });
        let resps = futures_util::future::join_all(futs).await;

        assert_eq!(resps.len(), 4);
        assert!(
            resps.iter().all(|r| r.outcome == "SUCCESS"),
            "all 4 nodes must double-book in RA_OFF sandbox: {:?}",
            resps
        );
        assert!(
            resps.iter().any(|r| r.double_booked && r.success_count == 4),
            "at least final concurrent writer must report double_booked=true and success_count=4: {:?}",
            resps
        );

        let rows = cluster
            .storage
            .sandbox_rows_for("e2e-tc17", "RA_OFF", 101, 5);
        let success_rows: Vec<_> = rows.iter().filter(|r| r.outcome == "SUCCESS").collect();
        let distinct_nodes: HashSet<NodeId> = success_rows.iter().map(|r| r.node_id).collect();
        assert_eq!(success_rows.len(), 4);
        assert_eq!(distinct_nodes.len(), 4);
        // Sandbox must never touch real bookings table or send RA messages
        assert_eq!(cluster.storage.booking_count(), 0);
        sleep(Duration::from_millis(120)).await;
        let m = cluster.get_metrics().await;
        assert_eq!(m.request_msgs, 0);
        assert_eq!(m.reply_msgs, 0);

        cluster.shutdown().await;
    }

    // --- TC18: RA_ON on fresh seat -> exact 1 SUCCESS, 3 REJECTED, double_booked == false ---
    {
        let cluster = TestCluster::start(ClusterOptions::strict_ra("e2e-tc18")).await;

        // Guard invariant: RA_ON must reject use_read_barrier=true with 400
        let bad_resp = cluster
            .client
            .post(format!("{}/internal/test/sandbox-book", cluster.url(1)))
            .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
            .json(&TestSandboxRequest {
                run_id: Some(cluster.run_id.clone()),
                attempt_id: Some(Uuid::new_v4()),
                mode: "RA_ON".into(),
                showtime_id: 101,
                seat_id: 6,
                read_delay_ms: 40,
                use_read_barrier: true,
                expected_participants: Some(4),
            })
            .send()
            .await
            .expect("bad RA_ON barrier");
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

        let futs = (1..=4u32).map(|nid| {
            let client = cluster.client.clone();
            let url = format!("{}/internal/test/sandbox-book", cluster.url(nid));
            let rid = cluster.run_id.clone();
            async move {
                let resp = client
                    .post(url)
                    .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
                    .json(&TestSandboxRequest {
                        run_id: Some(rid),
                        attempt_id: Some(Uuid::new_v4()),
                        mode: "RA_ON".into(),
                        showtime_id: 101,
                        seat_id: 6,
                        read_delay_ms: 60,
                        use_read_barrier: false,
                        expected_participants: None,
                    })
                    .send()
                    .await
                    .expect("sandbox RA_ON");
                assert_eq!(resp.status(), StatusCode::OK);
                resp.json::<StorageSandboxResponse>()
                    .await
                    .expect("sandbox resp")
            }
        });
        let resps = futures_util::future::join_all(futs).await;

        let success_cnt = resps.iter().filter(|r| r.outcome == "SUCCESS").count();
        let rejected_cnt = resps.iter().filter(|r| r.outcome == "REJECTED").count();
        assert_eq!(success_cnt, 1, "exact 1 SUCCESS in RA_ON: {:?}", resps);
        assert_eq!(rejected_cnt, 3, "exact 3 REJECTED in RA_ON: {:?}", resps);
        assert!(
            resps
                .iter()
                .all(|r| !r.double_booked && r.success_count == 1),
            "RA_ON must report double_booked=false and success_count=1: {:?}",
            resps
        );

        let rows = cluster
            .storage
            .sandbox_rows_for("e2e-tc18", "RA_ON", 101, 6);
        assert_eq!(rows.iter().filter(|r| r.outcome == "SUCCESS").count(), 1);
        assert_eq!(rows.iter().filter(|r| r.outcome == "REJECTED").count(), 3);

        let m = cluster
            .wait_for_dag_pass(4, 12, 12, Duration::from_secs(10))
            .await;
        assert_eq!(m.request_msgs, 12);
        assert_eq!(m.reply_msgs, 12);
        assert_eq!(m.cs_check, "PASS");

        cluster.shutdown().await;
    }
}

// =========================================================================
// Test 10: TC20, TC21, TC22, TC25 — FD_LEASE crash, 2-phase epoch, lease, fencing & rejoin
// =========================================================================

#[tokio::test]
async fn e2e_tc20_tc21_tc22_tc25_fd_lease_crash_epoch_lease_fencing_and_rejoin() {
    // Heartbeat loop ticks every 1s; suspect_timeout_ms=2200 gives >2x headroom against
    // false suspects while completing real Heartbeat FD + 2-phase consensus in ~3-4s.
    // --- Part 1: TC20 (Crash while RELEASED) + TC22 (Crash while WANTED deferring peer) + TC25 (Dynamic Re-join) ---
    {
        let cluster =
            TestCluster::start(ClusterOptions::fd_lease("e2e-tc20-22-25", 2200, 1500, 0)).await;

        // Allow 1 healthy Heartbeat round to establish baseline liveness at Epoch 1
        sleep(Duration::from_millis(1150)).await;
        cluster
            .wait_for_epoch(&[1, 2, 3, 4], 1, &[1, 2, 3, 4], Duration::from_secs(3))
            .await;

        // Setup TC22 (Scenario C): N2 holds (101, 4), N4 becomes WANTED on (101, 4),
        // then N1 submits (101, 4) with higher clock so WANTED N4 defers N1.
        cluster.set_cs_config(2, CsMode::Auto, 550, 1500).await;
        let a2_hold = cluster.submit_booking(2, 101, 4).await;
        cluster
            .wait_for_node_held(2, ResourceId::new(101, 4), Duration::from_secs(5))
            .await;

        let a4_wanted = cluster.submit_booking(4, 101, 4).await;
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let j4 = cluster.get_job(4, a4_wanted.request_id).await;
            if j4.status == JobStatus::Waiting && j4.replies_received == 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "N4 did not enter WANTED with 2/3 replies: {:?}",
                j4
            );
            sleep(Duration::from_millis(15)).await;
        }

        // N1 requests (101, 4) after receiving N4's REQUEST -> N1 has higher ts -> N4 defers N1
        let a1_wait = cluster.submit_booking(1, 101, 4).await;
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let st4 = cluster.get_node_status(4).await;
            if st4
                .resources
                .iter()
                .any(|r| r.resource == ResourceId::new(101, 4) && r.deferred_peers.contains(&1))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "N4 did not defer N1 on (101, 4); status={:?}",
                st4.resources
            );
            sleep(Duration::from_millis(15)).await;
        }

        // N4 crashes (DEAD) while WANTED deferring N1 (TC22) AND RELEASED on (101, 5) (TC20)
        cluster
            .set_fault(
                4,
                NodeFaultRequest {
                    fault: FaultKind::Dead,
                    delay_ms: 0,
                    drop_rate: 0.0,
                    blocked_peers: Vec::new(),
                    trigger_rejoin: false,
                },
            )
            .await;

        // TC20: N3 submits (101, 5) while N4 is dead
        let a3_book = cluster.submit_booking(3, 101, 5).await;

        // Surviving {1, 2, 3} detect N4 via real Heartbeat FD -> 2-phase consensus -> Epoch 2!
        cluster
            .wait_for_epoch(&[1, 2, 3], 2, &[1, 2, 3], Duration::from_secs(12))
            .await;

        let (j2_hold, j1_wait, j3_book) = tokio::join!(
            cluster.poll_job_terminal(2, a2_hold.request_id, Duration::from_secs(12)),
            cluster.poll_job_terminal(1, a1_wait.request_id, Duration::from_secs(12)),
            cluster.poll_job_terminal(3, a3_book.request_id, Duration::from_secs(12)),
        );
        assert_eq!(j2_hold.status, JobStatus::Success);
        assert_eq!(
            j1_wait.status,
            JobStatus::SeatTaken,
            "N1 must unblock after Epoch 2 evicts dead WANTED N4 and see (101,4) taken"
        );
        assert_eq!(j1_wait.epoch, 2);
        assert_eq!(
            j3_book.status,
            JobStatus::Success,
            "N3 must enter CS with 2/2 REPLY in Epoch 2 and book (101,5)"
        );
        assert_eq!(j3_book.epoch, 2);
        assert_eq!(j3_book.replies_received, 2);
        assert_eq!(j3_book.replies_expected, 2);
        assert_eq!(
            cluster.storage.get_booking(101, 5).unwrap().booked_by_node,
            3
        );

        // --- Scenario E (TC25): Dynamic Re-join while peer N1 is actively WANTED ---
        cluster.set_cs_config(2, CsMode::Auto, 600, 1500).await;
        let a2_act = cluster.submit_booking(2, 101, 10).await;
        cluster
            .wait_for_node_held(2, ResourceId::new(101, 10), Duration::from_secs(5))
            .await;

        // N1 becomes WANTED on (101, 10) while N2 holds CS
        let a1_act = cluster.submit_booking(1, 101, 10).await;
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let j1 = cluster.get_job(1, a1_act.request_id).await;
            if j1.status == JobStatus::Waiting {
                break;
            }
            assert!(Instant::now() < deadline, "N1 did not enter Waiting");
            sleep(Duration::from_millis(15)).await;
        }

        // Revive N4 right while N1 is actively WANTED and N2 is HELD!
        cluster
            .set_fault(
                4,
                NodeFaultRequest {
                    fault: FaultKind::None,
                    delay_ms: 0,
                    drop_rate: 0.0,
                    blocked_peers: Vec::new(),
                    trigger_rejoin: true,
                },
            )
            .await;

        // Real 2-Phase Join Consensus + 4-Step JOIN/JOIN_ACK -> Epoch 3 [1, 2, 3, 4], is_synced=true!
        cluster
            .wait_for_epoch(&[1, 2, 3, 4], 3, &[1, 2, 3, 4], Duration::from_secs(12))
            .await;

        let (j2_act, j1_act) = tokio::join!(
            cluster.poll_job_terminal(2, a2_act.request_id, Duration::from_secs(10)),
            cluster.poll_job_terminal(1, a1_act.request_id, Duration::from_secs(10)),
        );
        assert_eq!(j2_act.status, JobStatus::Success);
        assert_eq!(j1_act.status, JobStatus::SeatTaken);

        let st4 = cluster.get_node_status(4).await;
        assert!(st4.is_synced);
        assert_eq!(st4.epoch, 3);
        assert_eq!(st4.active_members, vec![1, 2, 3, 4]);
        assert!(
            st4.clock > 0,
            "rejoined N4 must synchronize Lamport clock from live peers"
        );

        // Rejoined N4 now books (101, 6) cleanly with full 3/3 REPLY in Epoch 3
        cluster.set_cs_config(2, CsMode::Auto, 0, 1500).await;
        let a4_rejoined = cluster.submit_booking(4, 101, 6).await;
        let j4_rejoined = cluster
            .poll_job_terminal(4, a4_rejoined.request_id, Duration::from_secs(10))
            .await;
        assert_eq!(j4_rejoined.status, JobStatus::Success);
        assert_eq!(j4_rejoined.epoch, 3);
        assert_eq!(j4_rejoined.replies_received, 3);
        assert_eq!(j4_rejoined.replies_expected, 3);
        assert_eq!(
            cluster.storage.get_booking(101, 6).unwrap().booked_by_node,
            4
        );

        cluster.shutdown().await;
    }

    // --- Part 2: TC21 (Scenario B) — Crash holder while HELD -> Lease TTL -> Epoch 2 -> Stale Fencing Rejected ---
    {
        let cluster = TestCluster::start(ClusterOptions::fd_lease("e2e-tc21", 2200, 1200, 0)).await;

        // Put N2 in ManualHold so N2 stays HELD inside CS without committing before crashing
        cluster.set_cs_config(2, CsMode::ManualHold, 0, 1200).await;

        let a2 = cluster.submit_booking(2, 101, 5).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        let (stale_ep1_ts, stale_ep1_token) = loop {
            let j2 = cluster.get_job(2, a2.request_id).await;
            if j2.status == JobStatus::Processing {
                let ts = j2.request_ts.expect("N2 request_ts");
                let tok = j2.fencing_token.expect("N2 fencing_token");
                assert_eq!(j2.epoch, 1);
                assert_eq!(
                    tok,
                    try_compute_fencing_token(1, ts, 2).expect("valid ep1 token")
                );
                break (ts, tok);
            }
            assert!(
                Instant::now() < deadline,
                "N2 did not enter Processing/HELD"
            );
            sleep(Duration::from_millis(15)).await;
        };

        // N1 requests (101, 5) while N2 is HELD -> N2 defers N1
        let a1 = cluster.submit_booking(1, 101, 5).await;
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let st2 = cluster.get_node_status(2).await;
            if st2
                .resources
                .iter()
                .any(|r| r.resource == ResourceId::new(101, 5) && r.deferred_peers.contains(&1))
            {
                break;
            }
            assert!(Instant::now() < deadline, "N2 did not defer N1 while HELD");
            sleep(Duration::from_millis(15)).await;
        }

        // Crash N2 immediately while HELD (before 1200ms Lease TTL expires)
        let crash_at = Instant::now();
        cluster
            .set_fault(
                2,
                NodeFaultRequest {
                    fault: FaultKind::Dead,
                    delay_ms: 0,
                    drop_rate: 0.0,
                    blocked_peers: Vec::new(),
                    trigger_rejoin: false,
                },
            )
            .await;

        // Surviving {1, 3, 4} MUST wait past suspect + lease TTL, advance to Epoch 2, and let N1 commit
        let j1 = cluster
            .poll_job_terminal(1, a1.request_id, Duration::from_secs(15))
            .await;
        let recovered_after = crash_at.elapsed();
        assert!(
            recovered_after >= Duration::from_millis(1200),
            "surviving cluster must wait past Lease TTL before reclaiming CS (elapsed={:?})",
            recovered_after
        );
        assert_eq!(j1.status, JobStatus::Success);
        assert_eq!(j1.epoch, 2);
        assert_eq!(j1.replies_received, 2);
        assert_eq!(j1.replies_expected, 2);

        let ep2_token = j1.fencing_token.expect("N1 epoch-2 fencing token");
        assert!(
            ep2_token > stale_ep1_token,
            "Epoch 2 fencing token ({ep2_token}) must strictly exceed Epoch 1 token ({stale_ep1_token})"
        );
        cluster
            .wait_for_epoch(&[1, 3, 4], 2, &[1, 3, 4], Duration::from_secs(5))
            .await;
        assert_eq!(
            cluster.storage.get_booking(101, 5).unwrap().booked_by_node,
            1
        );

        // Zombie write from crashed Epoch-1 N2 MUST be rejected by storage resource_fencing
        let zombie_resp = cluster
            .client
            .post(format!("{}/internal/storage/bookings", cluster.monitor_url))
            .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
            .json(&StorageBookRequest {
                run_id: cluster.run_id.clone(),
                node_id: 2,
                request_id: Uuid::new_v4(),
                showtime_id: 101,
                seat_id: 5,
                seat_ids: vec![5],
                customer_name: "Zombie N2".into(),
                fault_mode: FaultMode::FdLease,
                epoch: 1,
                request_ts: stale_ep1_ts,
                fencing_token: stale_ep1_token,
            })
            .send()
            .await
            .expect("zombie storage write");
        assert_eq!(zombie_resp.status(), StatusCode::OK);
        let zombie_body: StorageBookResponse = zombie_resp.json().await.expect("zombie json");
        assert_eq!(zombie_body.outcome, "FENCING_REJECTED");
        assert_eq!(
            zombie_body.error_code.as_deref(),
            Some("STALE_FENCING_TOKEN")
        );
        assert_eq!(cluster.storage.booking_count(), 1);

        // Verify Monitor DAG does NOT falsely report FAIL for a crashed-while-HELD FD_LEASE session
        sleep(Duration::from_millis(200)).await;
        let m = cluster.get_metrics().await;
        assert_ne!(
            m.cs_check, "FAIL",
            "FD_LEASE lease-reclaim trace must never report false FAIL"
        );

        cluster.shutdown().await;
    }
}

// =========================================================================
// Test 11: TC23 (Packet Loss retries metric) & TC24 (Partition 3-1 quorum)
// =========================================================================

#[tokio::test]
async fn e2e_tc23_tc24_packet_loss_retries_metric_and_partition_3_1_quorum() {
    // --- TC23: N4 injects PACKET_LOSS (drop_rate=0.5) -> succeeds via Outbox retry + DecisionCache ---
    {
        let mut opts = ClusterOptions::strict_ra("e2e-tc23");
        opts.cs_hold_ms = 40;
        let cluster = TestCluster::start(opts).await;

        cluster
            .set_fault(
                4,
                NodeFaultRequest {
                    fault: FaultKind::PacketLoss,
                    delay_ms: 0,
                    drop_rate: 0.5,
                    blocked_peers: Vec::new(),
                    trigger_rejoin: false,
                },
            )
            .await;

        // N1 & N2 contend on (101, 7) AND N4 books 6 distinct seats (101, 11..=16) so N4 transmits
        // 20 packets through drop_rate=0.5 (P(0 drops) = 2^-20 < 1e-6), exercising both REQUEST
        // and REPLY outbox retries + DecisionCache exact replay deterministically.
        let (a1, a2, b1, b2, b3, b4, b5, b6) = tokio::join!(
            cluster.submit_booking(1, 101, 7),
            cluster.submit_booking(2, 101, 7),
            cluster.submit_booking(4, 101, 11),
            cluster.submit_booking(4, 101, 12),
            cluster.submit_booking(4, 101, 13),
            cluster.submit_booking(4, 101, 14),
            cluster.submit_booking(4, 101, 15),
            cluster.submit_booking(4, 101, 16),
        );

        let (j1, j2, r1, r2, r3, r4, r5, r6) = tokio::join!(
            cluster.poll_job_terminal(1, a1.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(2, a2.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b1.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b2.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b3.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b4.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b5.request_id, Duration::from_secs(25)),
            cluster.poll_job_terminal(4, b6.request_id, Duration::from_secs(25)),
        );

        let seat7_ok = [j1.status, j2.status]
            .iter()
            .filter(|&&s| s == JobStatus::Success)
            .count();
        let seat7_taken = [j1.status, j2.status]
            .iter()
            .filter(|&&s| s == JobStatus::SeatTaken)
            .count();
        assert_eq!((seat7_ok, seat7_taken), (1, 1));
        for (idx, jr) in [r1, r2, r3, r4, r5, r6].iter().enumerate() {
            assert_eq!(jr.status, JobStatus::Success, "N4 seat {} failed", 11 + idx);
        }
        assert_eq!(cluster.storage.booking_count(), 7);

        // Exact logical counts (8 bookings * 3 = 24 REQ + 24 REP) while physical retries > 0!
        let m = cluster
            .wait_for_dag_pass(8, 24, 24, Duration::from_secs(12))
            .await;
        assert_eq!(m.request_msgs, 24);
        assert_eq!(m.reply_msgs, 24);
        assert!(
            m.retries > 0,
            "Monitor metrics.retries must be > 0 under 50% packet loss, got 0"
        );
        assert_eq!(m.cs_check, "PASS");

        cluster.shutdown().await;
    }

    // --- TC24: Partition 3-1 ({1,2,3} vs {4}) -> majority books (101,8) with 2/2; minority N4 returns 503 PARTITION_BLOCKED_MINORITY ---
    {
        let cluster = TestCluster::start(ClusterOptions::fd_lease("e2e-tc24", 2200, 1200, 0)).await;

        // Baseline healthy round at Epoch 1
        sleep(Duration::from_millis(1150)).await;
        cluster
            .wait_for_epoch(&[1, 2, 3, 4], 1, &[1, 2, 3, 4], Duration::from_secs(3))
            .await;

        // Partition N4 completely from {1, 2, 3}
        cluster
            .set_fault(
                4,
                NodeFaultRequest {
                    fault: FaultKind::Partition,
                    delay_ms: 0,
                    drop_rate: 0.0,
                    blocked_peers: vec![1, 2, 3],
                    trigger_rejoin: false,
                },
            )
            .await;

        // Majority {1, 2, 3} detect N4 unreachable via Heartbeat FD and advance to Epoch 2
        cluster
            .wait_for_epoch(&[1, 2, 3], 2, &[1, 2, 3], Duration::from_secs(12))
            .await;

        // Wait until minority N4 has suspected all 3 peers (live quorum lost)
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let st4 = cluster.get_node_status(4).await;
            if st4.peer_health.len() == 3 && st4.peer_health.iter().all(|p| p.suspected) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "minority N4 did not suspect all 3 peers: {:?}",
                st4.peer_health
            );
            sleep(Duration::from_millis(50)).await;
        }

        // Minority N4 MUST refuse booking with 503 PARTITION_BLOCKED_MINORITY (zero Split-Brain!)
        let minority_resp = cluster
            .client
            .post(format!("{}/api/bookings", cluster.url(4)))
            .json(&CreateBookingRequest {
                showtime_id: 101,
                seat_id: 8,
                seat_ids: Vec::new(),
                customer_name: "Minority N4".into(),
                client_request_id: Some(Uuid::new_v4()),
            })
            .send()
            .await
            .expect("POST /api/bookings on minority N4");
        assert_eq!(minority_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let err_body: Value = minority_resp.json().await.expect("minority error json");
        assert_eq!(err_body["error"], "PARTITION_BLOCKED_MINORITY");

        // Majority {1, 2, 3} book (101, 8) cleanly with 2/2 REPLY in Epoch 2
        let a1 = cluster.submit_booking(1, 101, 8).await;
        let j1 = cluster
            .poll_job_terminal(1, a1.request_id, Duration::from_secs(10))
            .await;
        assert_eq!(j1.status, JobStatus::Success);
        assert_eq!(j1.epoch, 2);
        assert_eq!(j1.replies_received, 2);
        assert_eq!(j1.replies_expected, 2);
        assert_eq!(j1.received_peers, vec![2, 3]);

        // Storage contains ONLY majority N1's ticket for (101, 8) — zero Split-Brain
        assert_eq!(cluster.storage.booking_count(), 1);
        assert_eq!(
            cluster.storage.get_booking(101, 8).unwrap().booked_by_node,
            1
        );

        sleep(Duration::from_millis(150)).await;
        let m = cluster.get_metrics().await;
        assert_eq!(m.success, 1);
        assert_ne!(m.cs_check, "FAIL");

        cluster.shutdown().await;
    }
}

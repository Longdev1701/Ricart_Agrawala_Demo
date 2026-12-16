use crate::state::{check_internal_token, lock_or_recover, MonitorState, SandboxBarrier};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use shared::{
    derive_seat_request_id, is_valid_node_id, try_compute_fencing_token, FaultMode, LiveSeatDto,
    LiveSeatMapResponse, MovieDto, NodeId, RaSeatOverlay, ResourceId, SeatDto, ShowtimeDto,
    StorageBookRequest, StorageBookResponse, StorageSandboxRequest, StorageSandboxResponse,
    TicketDto,
};
use sqlx::{Executor, Postgres, Row};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tracing::error;
use uuid::Uuid;

fn row_to_ticket(r: &sqlx::postgres::PgRow) -> TicketDto {
    TicketDto {
        ticket_id: r.get("id"),
        request_id: r.get("request_id"),
        showtime_id: r.get("showtime_id"),
        seat_id: r.get("seat_id"),
        seat_label: r.get("label"),
        booked_by_node: r.get::<i32, _>("node_id") as NodeId,
        customer_name: r.get("customer_name"),
        price_vnd: r.get("price_vnd"),
        created_at: r.get("created_at"),
    }
}

async fn fetch_tickets_by_request_ids<'e, E>(
    executor: E,
    req_ids: &[Uuid],
) -> Result<Vec<TicketDto>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(
        "SELECT b.id, b.request_id, b.showtime_id, b.seat_id, s.label, b.node_id, b.customer_name, b.price_vnd, b.created_at
         FROM bookings b JOIN seats s ON s.id = b.seat_id
         WHERE b.request_id = ANY($1)
         ORDER BY s.label",
    )
    .bind(req_ids)
    .fetch_all(executor)
    .await?;
    Ok(rows.iter().map(row_to_ticket).collect())
}

fn check_idempotent_tickets(
    tickets: Vec<TicketDto>,
    expected_showtime_id: i64,
    expected_seat_ids: &[i64],
) -> axum::response::Response {
    let mut existing_seat_ids: Vec<i64> = tickets.iter().map(|t| t.seat_id).collect();
    existing_seat_ids.sort_unstable();
    existing_seat_ids.dedup();
    let showtime_matches = tickets
        .iter()
        .all(|t| t.showtime_id == expected_showtime_id);
    if !showtime_matches || existing_seat_ids != expected_seat_ids {
        return (
            StatusCode::CONFLICT,
            Json(book_err_resp("IDEMPOTENCY_PAYLOAD_MISMATCH")),
        )
            .into_response();
    }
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

pub async fn query_movies(pool: &sqlx::PgPool) -> Result<Vec<MovieDto>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT id, title, genre, duration_minutes, poster_url FROM movies ORDER BY id",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| MovieDto {
            id: r.get("id"),
            title: r.get("title"),
            genre: r.get("genre"),
            duration_minutes: r.get("duration_minutes"),
            poster_url: r.get("poster_url"),
        })
        .collect())
}

pub async fn query_showtimes(
    pool: &sqlx::PgPool,
    movie_id: Option<i64>,
) -> Result<Vec<ShowtimeDto>, sqlx::Error> {
    let rows = if let Some(mid) = movie_id {
        sqlx::query(
            "SELECT s.id, s.movie_id, m.title AS movie_title, s.room_id, rm.name AS room_name, s.starts_at, s.price_vnd
             FROM showtimes s
             JOIN movies m ON m.id = s.movie_id
             JOIN rooms rm ON rm.id = s.room_id
             WHERE s.movie_id = $1
             ORDER BY s.id",
        )
        .bind(mid)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query(
            "SELECT s.id, s.movie_id, m.title AS movie_title, s.room_id, rm.name AS room_name, s.starts_at, s.price_vnd
             FROM showtimes s
             JOIN movies m ON m.id = s.movie_id
             JOIN rooms rm ON rm.id = s.room_id
             ORDER BY s.id",
        )
        .fetch_all(pool)
        .await?
    };

    Ok(rows
        .into_iter()
        .map(|r| ShowtimeDto {
            id: r.get("id"),
            movie_id: r.get("movie_id"),
            movie_title: r.get("movie_title"),
            room_id: r.get("room_id"),
            room_name: r.get("room_name"),
            starts_at: r.get("starts_at"),
            price_vnd: r.get("price_vnd"),
        })
        .collect())
}

/// Queries seats for a showtime along with `sh.price_vnd` in a single SQL round-trip (#C4).
pub async fn query_seats(
    pool: &sqlx::PgPool,
    showtime_id: i64,
) -> Result<(Vec<SeatDto>, i64), sqlx::Error> {
    let rows = sqlx::query(
        "SELECT st.id AS seat_id, st.room_id, st.label, sh.price_vnd AS showtime_price_vnd,
                b.id AS ticket_id, b.request_id, b.node_id, b.customer_name, b.price_vnd, b.created_at
         FROM showtimes sh
         JOIN seats st ON st.room_id = sh.room_id
         LEFT JOIN bookings b ON b.showtime_id = sh.id AND b.seat_id = st.id
         WHERE sh.id = $1
         ORDER BY st.label",
    )
    .bind(showtime_id)
    .fetch_all(pool)
    .await?;

    let showtime_price: i64 = rows
        .first()
        .map(|r| r.get::<i64, _>("showtime_price_vnd"))
        .unwrap_or(0);

    let seats = rows
        .into_iter()
        .map(|r| {
            let ticket_id: Option<Uuid> = r.get("ticket_id");
            let label: String = r.get("label");
            let seat_id: i64 = r.get("seat_id");
            let ticket = ticket_id.map(|tid| TicketDto {
                ticket_id: tid,
                request_id: r.get("request_id"),
                showtime_id,
                seat_id,
                seat_label: label.clone(),
                booked_by_node: r.get::<i32, _>("node_id") as NodeId,
                customer_name: r.get("customer_name"),
                price_vnd: r.get("price_vnd"),
                created_at: r.get("created_at"),
            });
            SeatDto {
                seat_id,
                room_id: r.get("room_id"),
                label,
                status: if ticket.is_some() {
                    "SOLD".into()
                } else {
                    "AVAILABLE".into()
                },
                ticket,
            }
        })
        .collect();

    Ok((seats, showtime_price))
}

struct SandboxSeatSummary {
    nodes: Vec<i32>,
    first_attempt_id: Uuid,
    first_created_at: DateTime<Utc>,
}

#[allow(clippy::too_many_arguments)]
fn build_sandbox_ticket(
    attempt_id: Uuid,
    showtime_id: i64,
    seat_id: i64,
    seat_label: String,
    booked_by_node: NodeId,
    nodes: &[i32],
    price_vnd: i64,
    created_at: DateTime<Utc>,
) -> TicketDto {
    let customer_name = if nodes.len() > 1 {
        format!(
            "TRÙNG x{} ({})",
            nodes.len(),
            nodes
                .iter()
                .map(|n| format!("N{n}"))
                .collect::<Vec<_>>()
                .join(",")
        )
    } else {
        format!("Guest N{booked_by_node}")
    };
    TicketDto {
        ticket_id: attempt_id,
        request_id: attempt_id,
        showtime_id,
        seat_id,
        seat_label,
        booked_by_node,
        customer_name,
        price_vnd,
        created_at,
    }
}

/// Shared helper merging `sandbox_attempts` for `run_id` into `seats` ONLY for seats without a
/// real `bookings` ticket (`seat.ticket.is_none()`), preventing sandbox data from ever corrupting
/// committed real tickets (#C4).
async fn merge_sandbox_attempts_into_seats(
    pool: &sqlx::PgPool,
    run_id: &str,
    showtime_id: i64,
    showtime_price: i64,
    seats: &mut [SeatDto],
) {
    let sandbox_rows = sqlx::query(
        "SELECT seat_id, mode,
                array_agg(node_id ORDER BY created_at) AS nodes,
                (array_agg(attempt_id ORDER BY created_at))[1] AS first_attempt_id,
                MIN(created_at) AS first_created_at
         FROM sandbox_attempts
         WHERE run_id = $1 AND showtime_id = $2 AND outcome = 'SUCCESS'
         GROUP BY seat_id, mode",
    )
    .bind(run_id)
    .bind(showtime_id)
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    if sandbox_rows.is_empty() {
        return;
    }

    let mut sandbox_map: HashMap<i64, SandboxSeatSummary> = HashMap::new();
    for r in sandbox_rows {
        let sid: i64 = r.get("seat_id");
        let nodes: Vec<i32> = r.get("nodes");
        if nodes.is_empty() {
            continue;
        }
        let first_attempt_id: Uuid = r.get("first_attempt_id");
        let first_created_at: DateTime<Utc> = r.get("first_created_at");
        let replace = match sandbox_map.get(&sid) {
            Some(prev) => nodes.len() > prev.nodes.len(),
            None => true,
        };
        if replace {
            sandbox_map.insert(
                sid,
                SandboxSeatSummary {
                    nodes,
                    first_attempt_id,
                    first_created_at,
                },
            );
        }
    }

    for seat in seats {
        if seat.ticket.is_some() {
            continue;
        }
        if let Some(sb) = sandbox_map.get(&seat.seat_id) {
            seat.status = if sb.nodes.len() > 1 {
                "DOUBLE_BOOKED".into()
            } else {
                "SOLD".into()
            };
            seat.ticket = Some(build_sandbox_ticket(
                sb.first_attempt_id,
                showtime_id,
                seat.seat_id,
                seat.label.clone(),
                sb.nodes[0] as NodeId,
                &sb.nodes,
                showtime_price,
                sb.first_created_at,
            ));
        }
    }
}

// ================= INTERNAL STORAGE GATEWAY ENDPOINTS (FOR LAPTOPS 1..4) =================

pub async fn internal_movies(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    match query_movies(&state.pool).await {
        Ok(m) => (StatusCode::OK, Json(json!(m))).into_response(),
        Err(e) => {
            error!("internal_movies db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
pub struct ShowtimeQuery {
    pub movie_id: Option<i64>,
}

pub async fn internal_showtimes(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Query(q): Query<ShowtimeQuery>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    match query_showtimes(&state.pool, q.movie_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => {
            error!("internal_showtimes db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
}

pub async fn internal_seats(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Path(showtime_id): Path<i64>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let (mut seats, showtime_price) = match query_seats(&state.pool, showtime_id).await {
        Ok(s) => s,
        Err(e) => {
            error!("internal_seats db error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response();
        }
    };

    let current_run_id = state.expected_run_id.read().await.clone();
    merge_sandbox_attempts_into_seats(
        &state.pool,
        &current_run_id,
        showtime_id,
        showtime_price,
        &mut seats,
    )
    .await;

    (StatusCode::OK, Json(json!(seats))).into_response()
}

#[derive(Deserialize)]
pub struct BookingLookupQuery {
    pub request_id: Uuid,
}

pub async fn internal_lookup_booking(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Query(q): Query<BookingLookupQuery>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    match fetch_tickets_by_request_ids(&state.pool, &[q.request_id]).await {
        Ok(tickets) => (StatusCode::OK, Json(json!(tickets.into_iter().next()))).into_response(),
        Err(e) => {
            error!("internal_lookup_booking db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
}

fn book_err_resp(error_code: impl Into<String>) -> StorageBookResponse {
    StorageBookResponse {
        outcome: "ERROR".into(),
        ticket: None,
        tickets: Vec::new(),
        taken_seats: Vec::new(),
        error_code: Some(error_code.into()),
    }
}

/// Stateless atomic all-or-nothing booking write called ONLY by a Node that has already won
/// Ricart-Agrawala CS (HELD) for every seat in the group.
/// NEVER uses SELECT FOR UPDATE, SQL advisory locks, or coordination queues!
/// Hardened for #C1, #C2, #C3, #30, #32, #33, #42, #62 + atomic multi-seat group booking.
pub async fn internal_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageBookRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if state.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(book_err_resp("DEMO_RESET_IN_PROGRESS")),
        )
            .into_response();
    }

    let expected_run_id = state.expected_run_id.read().await.clone();
    if req.run_id != expected_run_id {
        return (StatusCode::CONFLICT, Json(book_err_resp("RUN_ID_MISMATCH"))).into_response();
    }
    if !is_valid_node_id(req.node_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(book_err_resp("INVALID_NODE_ID")),
        )
            .into_response();
    }
    let seat_ids = req.resolved_seat_ids();
    if req.showtime_id <= 0
        || seat_ids.is_empty()
        || seat_ids.len() > 100
        || req.customer_name.trim().is_empty()
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(book_err_resp("INVALID_RESOURCE")),
        )
            .into_response();
    }

    // #C1: Reject RA_OFF on real booking endpoint & verify exact FD_LEASE fencing token formula!
    let server_fault_mode = *state.current_fault_mode.read().await;
    if server_fault_mode == FaultMode::RaOff || req.fault_mode == FaultMode::RaOff {
        return (
            StatusCode::BAD_REQUEST,
            Json(book_err_resp("RA_OFF_USE_SANDBOX_ENDPOINT")),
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
                Json(book_err_resp("INVALID_FENCING_TOKEN")),
            )
                .into_response();
        }
    }

    let derived_req_ids: Vec<Uuid> = seat_ids
        .iter()
        .enumerate()
        .map(|(idx, &sid)| derive_seat_request_id(req.request_id, idx, sid))
        .collect();

    // Step 1: Idempotency check BEFORE resource_fencing + payload mismatch verification (409)!
    match fetch_tickets_by_request_ids(&state.pool, &derived_req_ids).await {
        Ok(tickets) if !tickets.is_empty() => {
            return check_idempotent_tickets(tickets, req.showtime_id, &seat_ids);
        }
        Ok(_) => {}
        Err(e) => {
            error!("internal_book idempotency read error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(book_err_resp("DB_ROLLED_BACK_READ_ERR")),
            )
                .into_response();
        }
    }

    // Step 2: Verify ALL seats belong to showtime's room BEFORE touching resource_fencing!
    let meta_rows = match sqlx::query(
        "SELECT sh.room_id, sh.price_vnd, st.id AS seat_id, st.label
         FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = ANY($2)
         ORDER BY st.id",
    )
    .bind(req.showtime_id)
    .bind(&seat_ids)
    .fetch_all(&state.pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            error!("internal_book meta read error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(book_err_resp("DB_ROLLED_BACK_READ_ERR")),
            )
                .into_response();
        }
    };
    if meta_rows.len() != seat_ids.len() {
        return (
            StatusCode::OK,
            Json(book_err_resp("INVALID_SHOWTIME_OR_SEAT")),
        )
            .into_response();
    }
    let seat_meta: HashMap<i64, (i64, i64, String)> = meta_rows
        .into_iter()
        .map(|r| {
            let sid: i64 = r.get("seat_id");
            (sid, (r.get("room_id"), r.get("price_vnd"), r.get("label")))
        })
        .collect();

    // Step 3 (#C2): Standalone auto-committed resource_fencing advancement BEFORE opening booking tx
    // so `last_fencing_token` advances monotonically and NEVER rolls back if seat #2 hits SEAT_TAKEN!
    if enforce_fencing {
        for &sid in &seat_ids {
            let fenced = sqlx::query(
                "INSERT INTO resource_fencing (showtime_id, seat_id, last_fencing_token, updated_by_node)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (showtime_id, seat_id) DO UPDATE
                   SET last_fencing_token = EXCLUDED.last_fencing_token,
                       updated_by_node = EXCLUDED.updated_by_node,
                       updated_at = now()
                 WHERE resource_fencing.last_fencing_token < EXCLUDED.last_fencing_token
                 RETURNING last_fencing_token",
            )
            .bind(req.showtime_id)
            .bind(sid)
            .bind(req.fencing_token)
            .bind(req.node_id as i32)
            .fetch_optional(&state.pool)
            .await;

            match fenced {
                Ok(Some(_)) => {}
                Ok(None) => {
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
                Err(e) => {
                    error!("internal_book fencing sql error: {e}");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(book_err_resp("DB_ROLLED_BACK_FENCING_ERR")),
                    )
                        .into_response();
                }
            }
        }
    }

    // Step 4: Open atomic booking transaction (only after fencing succeeded)
    let mut tx = match state.pool.begin().await {
        Ok(t) => t,
        Err(e) => {
            error!("internal_book begin error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(book_err_resp("DB_BEGIN_ERR")),
            )
                .into_response();
        }
    };

    if let Err(e) = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '5s'")
        .execute(&mut *tx)
        .await
    {
        error!("internal_book set_local idle timeout error: {e}");
        let _ = tx.rollback().await;
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(book_err_resp("DB_BEGIN_ERR")),
        )
            .into_response();
    }
    if let Err(e) = sqlx::query("SET LOCAL statement_timeout = '4s'")
        .execute(&mut *tx)
        .await
    {
        error!("internal_book set_local statement timeout error: {e}");
        let _ = tx.rollback().await;
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(book_err_resp("DB_BEGIN_ERR")),
        )
            .into_response();
    }

    // Atomic All-or-Nothing Group Check: if ANY seat is already taken, rollback entire group (0 seats booked).
    match sqlx::query_scalar::<_, String>(
        "SELECT st.label
         FROM bookings b JOIN seats st ON st.id = b.seat_id
         WHERE b.showtime_id = $1 AND b.seat_id = ANY($2)
         ORDER BY st.label",
    )
    .bind(req.showtime_id)
    .bind(&seat_ids)
    .fetch_all(&mut *tx)
    .await
    {
        Ok(taken_seats) if !taken_seats.is_empty() => {
            let own_existing = fetch_tickets_by_request_ids(&mut *tx, &derived_req_ids)
                .await
                .unwrap_or_default();
            let _ = tx.rollback().await;
            if !own_existing.is_empty() {
                return check_idempotent_tickets(own_existing, req.showtime_id, &seat_ids);
            }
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
        Ok(_) => {}
        Err(e) => {
            error!("internal_book seat check error: {e}");
            let _ = tx.rollback().await;
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(book_err_resp("DB_ROLLED_BACK_READ_ERR")),
            )
                .into_response();
        }
    }

    // Step 5: INSERT ALL seats in ONE atomic transaction & COMMIT (#C3: explicit rollback vs uncertain commit!)
    let mut tickets = Vec::with_capacity(seat_ids.len());
    let customer_trimmed = req.customer_name.trim().to_string();

    for (idx, &sid) in seat_ids.iter().enumerate() {
        let (room_id, price_vnd, seat_label) = seat_meta[&sid].clone();
        let booking_id = Uuid::new_v4();
        let seat_req_id = derived_req_ids[idx];

        let ins = sqlx::query(
            "INSERT INTO bookings (id, request_id, showtime_id, seat_id, room_id, node_id, customer_name, price_vnd)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             RETURNING created_at",
        )
        .bind(booking_id)
        .bind(seat_req_id)
        .bind(req.showtime_id)
        .bind(sid)
        .bind(room_id)
        .bind(req.node_id as i32)
        .bind(&customer_trimmed)
        .bind(price_vnd)
        .fetch_one(&mut *tx)
        .await;

        match ins {
            Ok(row) => {
                let created_at = row.get("created_at");
                tickets.push(TicketDto {
                    ticket_id: booking_id,
                    request_id: seat_req_id,
                    showtime_id: req.showtime_id,
                    seat_id: sid,
                    seat_label,
                    booked_by_node: req.node_id,
                    customer_name: customer_trimmed.clone(),
                    price_vnd,
                    created_at,
                });
            }
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                let constraint = db_err.constraint().unwrap_or("").to_string();
                let _ = tx.rollback().await;
                if constraint.contains("request_id") {
                    if let Ok(existing_tickets) =
                        fetch_tickets_by_request_ids(&state.pool, &derived_req_ids).await
                    {
                        if !existing_tickets.is_empty() {
                            return check_idempotent_tickets(
                                existing_tickets,
                                req.showtime_id,
                                &seat_ids,
                            );
                        }
                    }
                }
                let taken_seats = sqlx::query_scalar::<_, String>(
                    "SELECT st.label
                     FROM bookings b JOIN seats st ON st.id = b.seat_id
                     WHERE b.showtime_id = $1 AND b.seat_id = ANY($2)
                     ORDER BY st.label",
                )
                .bind(req.showtime_id)
                .bind(&seat_ids)
                .fetch_all(&state.pool)
                .await
                .unwrap_or_default();
                return (
                    StatusCode::OK,
                    Json(StorageBookResponse {
                        outcome: "SEAT_TAKEN".into(),
                        ticket: None,
                        tickets: Vec::new(),
                        taken_seats,
                        error_code: Some("UNIQUE_VIOLATION_SEAT_TAKEN".into()),
                    }),
                )
                    .into_response();
            }
            Err(e) => {
                error!("internal_book insert error: {e}");
                let _ = tx.rollback().await;
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(book_err_resp("DB_ROLLED_BACK_INSERT_ERR")),
                )
                    .into_response();
            }
        }
    }

    if let Err(e) = tx.commit().await {
        // #C3: Return DB_COMMIT_UNCERTAIN ONLY when tx.commit().await fails!
        error!("internal_book commit uncertain error: {e}");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(book_err_resp("DB_COMMIT_UNCERTAIN")),
        )
            .into_response();
    }

    tickets.sort_by(|a, b| a.seat_label.cmp(&b.seat_label));
    for ticket in &tickets {
        state.broadcast_ws(&json!({
            "type": "seat_updated",
            "run_id": req.run_id,
            "showtime_id": req.showtime_id,
            "seat_id": ticket.seat_id,
            "db_status": "SOLD",
            "ticket": ticket
        }));
    }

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

/// Sandbox endpoint (TC17 vs TC18): writes to `sandbox_attempts` (NO UNIQUE(showtime_id, seat_id))
/// proving Laptop 5 is a passive storage gateway that does NOT coordinate CS!
/// Hardened for #C4, #D3, #34, #43, #44, #62.
pub async fn internal_sandbox_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageSandboxRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_internal_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if state.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }
    let server_mode = *state.current_fault_mode.read().await;
    if !state.config.test_mode
        && !state.config.demo_reset_enabled
        && server_mode != FaultMode::RaOff
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": "SANDBOX_MODE_DISABLED" })),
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

    // #C4: Validate run_id BOTH before AND after barrier/sleep!
    let expected_run_id = state.expected_run_id.read().await.clone();
    if req.run_id.trim().is_empty() || req.run_id != expected_run_id {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        )
            .into_response();
    }

    // Verify seat belongs to showtime room AND fetch seat_label + price_vnd in one query (#D3)
    let seat_meta = sqlx::query(
        "SELECT st.label, sh.price_vnd
         FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = $2",
    )
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .fetch_optional(&state.pool)
    .await;
    let (seat_label, price_vnd): (String, i64) = match seat_meta {
        Ok(Some(row)) => (row.get("label"), row.get("price_vnd")),
        Ok(None) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "INVALID_SHOWTIME_OR_SEAT" })),
            )
                .into_response();
        }
        Err(e) => {
            error!("internal_sandbox_book seat verify error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response();
        }
    };

    // #C4: Handle duplicate attempt_id idempotently before waiting on barrier/sleep.
    if let Ok(Some(prev_outcome)) = sqlx::query_scalar::<_, String>(
        "SELECT outcome FROM sandbox_attempts WHERE attempt_id = $1",
    )
    .bind(req.attempt_id)
    .fetch_optional(&state.pool)
    .await
    {
        let total_mode_success: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sandbox_attempts
             WHERE run_id = $1 AND mode = $2 AND showtime_id = $3 AND seat_id = $4 AND outcome = 'SUCCESS'",
        )
        .bind(&req.run_id)
        .bind(&req.mode)
        .bind(req.showtime_id)
        .bind(req.seat_id)
        .fetch_one(&state.pool)
        .await
        .unwrap_or(0);
        return (
            StatusCode::OK,
            Json(StorageSandboxResponse {
                attempt_id: req.attempt_id,
                double_booked: prev_outcome == "SUCCESS" && total_mode_success > 1,
                outcome: prev_outcome,
                success_count: total_mode_success,
            }),
        )
            .into_response();
    }

    let existing: i64 = match sqlx::query_scalar(
        "SELECT COUNT(*) FROM sandbox_attempts
         WHERE run_id = $1 AND mode = $2 AND showtime_id = $3 AND seat_id = $4 AND outcome = 'SUCCESS'",
    )
    .bind(&req.run_id)
    .bind(&req.mode)
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .fetch_one(&state.pool)
    .await
    {
        Ok(c) => c,
        Err(e) => {
            error!("internal_sandbox_book count error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_READ_ERR" })),
            )
                .into_response();
        }
    };

    // #C4: Cancel-safe SandboxBarrier keyed by (run_id, showtime_id, seat_id), cap participants 1..=4,
    // remove ONLY when Arc::ptr_eq matches, and still honor read_delay_ms when count <= 1.
    if req.mode == "RA_OFF" && req.use_read_barrier {
        let count = req.expected_participants.unwrap_or(4).clamp(1, 4);
        if count >= 2 {
            let key = (req.run_id.clone(), req.showtime_id, req.seat_id);
            let barrier = {
                let mut map = state.sandbox_barriers.lock().await;
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new(SandboxBarrier::new(count)))
                    .clone()
            };
            let _ = barrier.wait_with_timeout(Duration::from_secs(3)).await;
            let mut map = state.sandbox_barriers.lock().await;
            if let Some(cur) = map.get(&key) {
                if Arc::ptr_eq(cur, &barrier) {
                    map.remove(&key);
                }
            }
        } else if req.read_delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(req.read_delay_ms.min(10_000))).await;
        }
    } else if req.read_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(req.read_delay_ms.min(10_000))).await;
    }

    // #C4: Re-check reset_in_progress & run_id AFTER barrier/sleep so a demo reset mid-delay
    // never lets stale rows pollute PostgreSQL after TRUNCATE!
    if state.reset_in_progress.load(Ordering::SeqCst) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DEMO_RESET_IN_PROGRESS" })),
        )
            .into_response();
    }
    let expected_after = state.expected_run_id.read().await.clone();
    if req.run_id != expected_after {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "RUN_ID_MISMATCH" })),
        )
            .into_response();
    }

    let intended_outcome = if existing == 0 { "SUCCESS" } else { "REJECTED" };
    let inserted_created_at: Option<DateTime<Utc>> = match sqlx::query_scalar(
        "INSERT INTO sandbox_attempts (attempt_id, run_id, mode, showtime_id, seat_id, node_id, outcome)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (attempt_id) DO NOTHING
         RETURNING created_at",
    )
    .bind(req.attempt_id)
    .bind(&req.run_id)
    .bind(&req.mode)
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .bind(req.node_id as i32)
    .bind(intended_outcome)
    .fetch_optional(&state.pool)
    .await
    {
        Ok(ts) => ts,
        Err(e) => {
            error!("internal_sandbox_book insert error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_INSERT_ERR" })),
            )
                .into_response();
        }
    };

    let (final_outcome, created_at, newly_inserted) = match inserted_created_at {
        Some(ts) => (intended_outcome.to_string(), ts, true),
        None => {
            // Concurrent duplicate attempt_id won the race -> return its persisted outcome idempotently
            match sqlx::query(
                "SELECT outcome, created_at FROM sandbox_attempts WHERE attempt_id = $1",
            )
            .bind(req.attempt_id)
            .fetch_optional(&state.pool)
            .await
            {
                Ok(Some(row)) => (row.get("outcome"), row.get("created_at"), false),
                Ok(None) => (intended_outcome.to_string(), Utc::now(), false),
                Err(e) => {
                    error!("internal_sandbox_book idempotent reload error: {e}");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({ "error": "DB_READ_ERR" })),
                    )
                        .into_response();
                }
            }
        }
    };

    let total_mode_success: i64 = if final_outcome == "SUCCESS" {
        let success_nodes: Vec<i32> = sqlx::query_scalar::<_, Option<Vec<i32>>>(
            "SELECT array_agg(node_id ORDER BY created_at)
             FROM sandbox_attempts
             WHERE run_id = $1 AND mode = $2 AND showtime_id = $3 AND seat_id = $4 AND outcome = 'SUCCESS'",
        )
        .bind(&req.run_id)
        .bind(&req.mode)
        .bind(req.showtime_id)
        .bind(req.seat_id)
        .fetch_one(&state.pool)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| vec![req.node_id as i32]);

        let count = success_nodes.len().max(1) as i64;
        if newly_inserted {
            let ws_db_status = if count > 1 { "DOUBLE_BOOKED" } else { "SOLD" };
            // #D3: Include valid TicketDto in WS seat_updated so Monitor UI immediately renders N1..N4!
            let ws_ticket = build_sandbox_ticket(
                req.attempt_id,
                req.showtime_id,
                req.seat_id,
                seat_label,
                req.node_id,
                &success_nodes,
                price_vnd,
                created_at,
            );
            state.broadcast_ws(&json!({
                "type": "seat_updated",
                "run_id": req.run_id,
                "showtime_id": req.showtime_id,
                "seat_id": req.seat_id,
                "db_status": ws_db_status,
                "sandbox_mode": req.mode,
                "node_id": req.node_id,
                "success_count": count,
                "ticket": ws_ticket,
            }));
        }
        count
    } else {
        // #C4: Report true success_count instead of 0 when REJECTED!
        existing
    };

    (
        StatusCode::OK,
        Json(StorageSandboxResponse {
            attempt_id: req.attempt_id,
            double_booked: final_outcome == "SUCCESS" && total_mode_success > 1,
            outcome: final_outcome,
            success_count: total_mode_success,
        }),
    )
        .into_response()
}

// ================= DASHBOARD PUBLIC READ ENDPOINTS (LAPTOP 5 UI) =================

pub async fn public_movies(State(state): State<Arc<MonitorState>>) -> impl IntoResponse {
    match query_movies(&state.pool).await {
        Ok(m) => (StatusCode::OK, Json(json!(m))).into_response(),
        Err(e) => {
            error!("public_movies db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
}

pub async fn public_showtimes(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<ShowtimeQuery>,
) -> impl IntoResponse {
    match query_showtimes(&state.pool, q.movie_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => {
            error!("public_showtimes db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
}

#[derive(Deserialize)]
pub struct LiveSeatsQuery {
    pub run_id: Option<String>,
}

pub async fn public_live_seats(
    State(state): State<Arc<MonitorState>>,
    Path(showtime_id): Path<i64>,
    Query(q): Query<LiveSeatsQuery>,
) -> impl IntoResponse {
    let current_run_id = state.expected_run_id.read().await.clone();
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => current_run_id.clone(),
    };

    let (mut db_seats, showtime_price) = match query_seats(&state.pool, showtime_id).await {
        Ok(s) => s,
        Err(e) => {
            error!("public_live_seats db error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response();
        }
    };

    // Merge sandbox_attempts ONLY for rows matching current_run_id and ONLY when seat.ticket.is_none() (#C4)
    if run_id == current_run_id {
        merge_sandbox_attempts_into_seats(
            &state.pool,
            &current_run_id,
            showtime_id,
            showtime_price,
            &mut db_seats,
        )
        .await;
    }

    let overlays: BTreeMap<ResourceId, RaSeatOverlay> = {
        let runs = lock_or_recover(&state.runs);
        runs.get(&run_id)
            .map(|p| p.overlays.clone())
            .unwrap_or_default()
    };

    let live_seats: Vec<LiveSeatDto> = db_seats
        .into_iter()
        .map(|s| {
            let res = ResourceId::new(showtime_id, s.seat_id);
            let ra_overlay = overlays.get(&res).cloned().unwrap_or_default();
            LiveSeatDto {
                seat_id: s.seat_id,
                label: s.label,
                db_status: s.status,
                ra_overlay,
                ticket: s.ticket,
            }
        })
        .collect();

    (
        StatusCode::OK,
        Json(LiveSeatMapResponse {
            showtime_id,
            run_id,
            seats: live_seats,
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::ResetInProgressGuard;
    use axum::http::HeaderValue;
    use shared::{MonitorConfig, INTERNAL_TOKEN_HEADER};
    use sqlx::postgres::PgPoolOptions;

    fn mk_state(mode: FaultMode) -> Arc<MonitorState> {
        let tmp_dir = std::env::temp_dir().join(format!("monitor-storage-{}", Uuid::new_v4()));
        let cfg = MonitorConfig {
            bind_addr: "127.0.0.1:0".into(),
            run_id: "run-s1".into(),
            peers: BTreeMap::new(),
            internal_token: "tok-s1".into(),
            database_url: "postgres://cinema_app:cinema@127.0.0.1:5432/cinema".into(),
            db_max_connections: 1,
            demo_reset_enabled: true,
            test_mode: true,
            static_dir: None,
            telemetry_dir: tmp_dir.to_string_lossy().to_string(),
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy(&cfg.database_url)
            .expect("lazy pool");
        let st = MonitorState::new(cfg, pool);
        // Set mode synchronously via try_write (no contention in freshly built state)
        *st.current_fault_mode.try_write().unwrap() = mode;
        st
    }

    fn auth_headers() -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(INTERNAL_TOKEN_HEADER, HeaderValue::from_static("tok-s1"));
        h
    }

    #[tokio::test]
    async fn storage_book_rejects_ra_off_forged_fencing_and_reset_in_progress() {
        // 1. #C1: RA_OFF must be rejected with 400 RA_OFF_USE_SANDBOX_ENDPOINT
        let st_ra_off = mk_state(FaultMode::RaOff);
        let req_ra_off = StorageBookRequest {
            run_id: "run-s1".into(),
            node_id: 1,
            request_id: Uuid::new_v4(),
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![5],
            customer_name: "Guest N1".into(),
            fault_mode: FaultMode::StrictRa,
            epoch: 1,
            request_ts: 1,
            fencing_token: 0,
        };
        let resp = internal_book(
            State(Arc::clone(&st_ra_off)),
            auth_headers(),
            Json(req_ra_off),
        )
        .await
        .into_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 2. #C1: FD_LEASE rejects mismatched/forged fencing_token with 400 INVALID_FENCING_TOKEN
        let st_fd = mk_state(FaultMode::FdLease);
        let valid_tok = try_compute_fencing_token(2, 7, 3).unwrap();
        let req_forged = StorageBookRequest {
            run_id: "run-s1".into(),
            node_id: 3,
            request_id: Uuid::new_v4(),
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![5],
            customer_name: "Guest N3".into(),
            fault_mode: FaultMode::FdLease,
            epoch: 2,
            request_ts: 7,
            fencing_token: valid_tok + 1, // forged token != try_compute_fencing_token(2, 7, 3)!
        };
        let resp_forged =
            internal_book(State(Arc::clone(&st_fd)), auth_headers(), Json(req_forged))
                .await
                .into_response();
        assert_eq!(resp_forged.status(), StatusCode::BAD_REQUEST);

        // 3. #C7: reset_in_progress blocks both internal_book and internal_sandbox_book with 503
        {
            let _guard = ResetInProgressGuard::acquire(&st_fd.reset_in_progress);
            let req_valid_tok = StorageBookRequest {
                run_id: "run-s1".into(),
                node_id: 3,
                request_id: Uuid::new_v4(),
                showtime_id: 101,
                seat_id: 5,
                seat_ids: vec![5],
                customer_name: "Guest N3".into(),
                fault_mode: FaultMode::FdLease,
                epoch: 2,
                request_ts: 7,
                fencing_token: valid_tok,
            };
            let r_book = internal_book(
                State(Arc::clone(&st_fd)),
                auth_headers(),
                Json(req_valid_tok),
            )
            .await
            .into_response();
            assert_eq!(r_book.status(), StatusCode::SERVICE_UNAVAILABLE);

            let sb_req = StorageSandboxRequest {
                attempt_id: Uuid::new_v4(),
                run_id: "run-s1".into(),
                mode: "RA_OFF".into(),
                showtime_id: 101,
                seat_id: 5,
                node_id: 1,
                read_delay_ms: 0,
                use_read_barrier: false,
                expected_participants: None,
            };
            let r_sb =
                internal_sandbox_book(State(Arc::clone(&st_fd)), auth_headers(), Json(sb_req))
                    .await
                    .into_response();
            assert_eq!(r_sb.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        assert!(!st_fd.reset_in_progress.load(Ordering::SeqCst));

        // 4. #C4: internal_sandbox_book rejects stale run_id before touching DB
        let sb_stale = StorageSandboxRequest {
            attempt_id: Uuid::new_v4(),
            run_id: "stale-old-run".into(),
            mode: "RA_OFF".into(),
            showtime_id: 101,
            seat_id: 5,
            node_id: 1,
            read_delay_ms: 0,
            use_read_barrier: false,
            expected_participants: None,
        };
        let r_stale = internal_sandbox_book(State(st_fd), auth_headers(), Json(sb_stale))
            .await
            .into_response();
        assert_eq!(r_stale.status(), StatusCode::CONFLICT);

        // 5. #D3: build_sandbox_ticket populates real node_id & double-booked customer label
        let now = Utc::now();
        let aid = Uuid::new_v4();
        let t_single = build_sandbox_ticket(aid, 101, 5, "A05".into(), 2, &[2], 95_000, now);
        assert_eq!(t_single.booked_by_node, 2);
        assert_eq!(t_single.seat_label, "A05");
        assert_eq!(t_single.price_vnd, 95_000);
        assert_eq!(t_single.customer_name, "Guest N2");

        let t_double = build_sandbox_ticket(aid, 101, 5, "A05".into(), 3, &[1, 3], 95_000, now);
        assert_eq!(t_double.booked_by_node, 3);
        assert_eq!(t_double.customer_name, "TRÙNG x2 (N1,N3)");
    }
}

use crate::state::{lock_or_recover, MonitorState};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use shared::{
    FaultMode, LiveSeatDto, LiveSeatMapResponse, MovieDto, NodeId, ResourceId, SeatDto,
    ShowtimeDto, StorageBookRequest, StorageBookResponse, StorageSandboxRequest,
    StorageSandboxResponse, TicketDto, INTERNAL_TOKEN_HEADER,
};
use sqlx::Row;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Barrier;
use tracing::error;
use uuid::Uuid;

fn check_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if !expected.trim().is_empty()
        && headers
            .get(INTERNAL_TOKEN_HEADER)
            .and_then(|v| v.to_str().ok())
            == Some(expected)
    {
        Ok(())
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "UNAUTHORIZED_INTERNAL_TOKEN" })),
        ))
    }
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

pub async fn query_seats(
    pool: &sqlx::PgPool,
    showtime_id: i64,
) -> Result<Vec<SeatDto>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT st.id AS seat_id, st.room_id, st.label,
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

    Ok(rows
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
        .collect())
}

// ================= INTERNAL STORAGE GATEWAY ENDPOINTS (FOR LAPTOPS 1..4) =================

pub async fn internal_movies(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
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
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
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
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    match query_seats(&state.pool, showtime_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => {
            error!("internal_seats db error: {e}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "DB_UNAVAILABLE" })),
            )
                .into_response()
        }
    }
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
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    let row = sqlx::query(
        "SELECT b.id, b.request_id, b.showtime_id, b.seat_id, s.label, b.node_id, b.customer_name, b.price_vnd, b.created_at
         FROM bookings b JOIN seats s ON s.id = b.seat_id
         WHERE b.request_id = $1",
    )
    .bind(q.request_id)
    .fetch_optional(&state.pool)
    .await;

    match row {
        Ok(Some(r)) => {
            let t = TicketDto {
                ticket_id: r.get("id"),
                request_id: r.get("request_id"),
                showtime_id: r.get("showtime_id"),
                seat_id: r.get("seat_id"),
                seat_label: r.get("label"),
                booked_by_node: r.get::<i32, _>("node_id") as NodeId,
                customer_name: r.get("customer_name"),
                price_vnd: r.get("price_vnd"),
                created_at: r.get("created_at"),
            };
            (StatusCode::OK, Json(json!(Some(t)))).into_response()
        }
        Ok(None) => (StatusCode::OK, Json(json!(None::<TicketDto>))).into_response(),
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

/// Stateless booking write called ONLY by a Node that has already won Ricart–Agrawala CS (HELD).
/// NEVER uses SELECT FOR UPDATE, SQL advisory locks, or coordination queues!
/// Hardened for #30, #32, #33, #42, #62.
pub async fn internal_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageBookRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }

    // Bug #30: Validate run_id, node_id, resource bounds & server-side fault_mode fencing!
    let expected_run_id = state.expected_run_id.read().await.clone();
    if req.run_id != expected_run_id {
        return (
            StatusCode::CONFLICT,
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("RUN_ID_MISMATCH".into()),
            }),
        )
            .into_response();
    }
    if !(1..=4).contains(&req.node_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("INVALID_NODE_ID".into()),
            }),
        )
            .into_response();
    }
    if req.showtime_id <= 0 || req.seat_id <= 0 || req.customer_name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("INVALID_RESOURCE".into()),
            }),
        )
            .into_response();
    }

    let server_fault_mode = *state.current_fault_mode.read().await;
    let enforce_fencing =
        server_fault_mode == FaultMode::FdLease || req.fault_mode == FaultMode::FdLease;
    if enforce_fencing && req.fencing_token <= 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("INVALID_FENCING_TOKEN".into()),
            }),
        )
            .into_response();
    }

    let mut tx = match state.pool.begin().await {
        Ok(t) => t,
        Err(e) => {
            error!("internal_book begin error: {e}");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("DB_BEGIN_ERR".into()),
                }),
            )
                .into_response();
        }
    };

    // Spec 06 & Bug #42: Check Result of SET LOCAL instead of swallowing errors!
    if let Err(e) = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '5s'")
        .execute(&mut *tx)
        .await
    {
        error!("internal_book set_local idle timeout error: {e}");
        let _ = tx.rollback().await;
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("DB_BEGIN_ERR".into()),
            }),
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
            Json(StorageBookResponse {
                outcome: "ERROR".into(),
                ticket: None,
                error_code: Some("DB_BEGIN_ERR".into()),
            }),
        )
            .into_response();
    }

    // Step 1 (Bug #32): Idempotency check by request_id MUST happen BEFORE resource_fencing!
    match sqlx::query(
        "SELECT b.id, b.request_id, b.showtime_id, b.seat_id, s.label, b.node_id, b.customer_name, b.price_vnd, b.created_at
         FROM bookings b JOIN seats s ON s.id = b.seat_id WHERE b.request_id = $1",
    )
    .bind(req.request_id)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(Some(r)) => {
            let _ = tx.rollback().await; // read-only idempotent lookup
            let ticket = TicketDto {
                ticket_id: r.get("id"),
                request_id: r.get("request_id"),
                showtime_id: r.get("showtime_id"),
                seat_id: r.get("seat_id"),
                seat_label: r.get("label"),
                booked_by_node: r.get::<i32, _>("node_id") as NodeId,
                customer_name: r.get("customer_name"),
                price_vnd: r.get("price_vnd"),
                created_at: r.get("created_at"),
            };
            return (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "SUCCESS".into(),
                    ticket: Some(ticket),
                    error_code: None,
                }),
            )
                .into_response();
        }
        Ok(None) => {}
        Err(e) => {
            error!("internal_book idempotency read error: {e}");
            let _ = tx.rollback().await;
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("DB_READ_ERR".into()),
                }),
            )
                .into_response();
        }
    }

    // Step 2 (Bug #32): Verify (showtime_id, seat_id) belongs to the same room BEFORE touching resource_fencing!
    let (room_id, price_vnd, seat_label): (i64, i64, String) = match sqlx::query(
        "SELECT sh.room_id, sh.price_vnd, st.label
         FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = $2",
    )
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .fetch_optional(&mut *tx)
    .await
    {
        Ok(Some(r)) => (r.get("room_id"), r.get("price_vnd"), r.get("label")),
        Ok(None) => {
            let _ = tx.rollback().await;
            return (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("INVALID_SHOWTIME_OR_SEAT".into()),
                }),
            )
                .into_response();
        }
        Err(e) => {
            error!("internal_book meta read error: {e}");
            let _ = tx.rollback().await;
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("DB_READ_ERR".into()),
                }),
            )
                .into_response();
        }
    };

    // Step 3 (Bug #30): Server-enforced FD_LEASE Fencing Token guard against zombie writers!
    if enforce_fencing {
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
        .bind(req.seat_id)
        .bind(req.fencing_token)
        .bind(req.node_id as i32)
        .fetch_optional(&mut *tx)
        .await;

        match fenced {
            Ok(Some(_)) => {}
            Ok(None) => {
                let _ = tx.rollback().await;
                return (
                    StatusCode::OK,
                    Json(StorageBookResponse {
                        outcome: "FENCING_REJECTED".into(),
                        ticket: None,
                        error_code: Some("STALE_FENCING_TOKEN".into()),
                    }),
                )
                    .into_response();
            }
            Err(e) => {
                error!("internal_book fencing sql error: {e}");
                let _ = tx.rollback().await;
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(StorageBookResponse {
                        outcome: "ERROR".into(),
                        ticket: None,
                        error_code: Some("FENCING_SQL_ERR".into()),
                    }),
                )
                    .into_response();
            }
        }
    }

    // Step 4 (Bug #42): Check existing booking, explicitly handling SQL errors!
    match sqlx::query("SELECT id FROM bookings WHERE showtime_id = $1 AND seat_id = $2")
        .bind(req.showtime_id)
        .bind(req.seat_id)
        .fetch_optional(&mut *tx)
        .await
    {
        Ok(Some(_)) => {
            let _ = tx.rollback().await;
            return (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "SEAT_TAKEN".into(),
                    ticket: None,
                    error_code: Some("SEAT_TAKEN".into()),
                }),
            )
                .into_response();
        }
        Ok(None) => {}
        Err(e) => {
            error!("internal_book seat check error: {e}");
            let _ = tx.rollback().await;
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("DB_READ_ERR".into()),
                }),
            )
                .into_response();
        }
    }

    // Step 5: INSERT booking & COMMIT (return 503 on uncertain COMMIT failure #33!)
    let booking_id = Uuid::new_v4();
    let ins = sqlx::query(
        "INSERT INTO bookings (id, request_id, showtime_id, seat_id, room_id, node_id, customer_name, price_vnd)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         RETURNING created_at",
    )
    .bind(booking_id)
    .bind(req.request_id)
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .bind(room_id)
    .bind(req.node_id as i32)
    .bind(req.customer_name.trim())
    .bind(price_vnd)
    .fetch_one(&mut *tx)
    .await;

    match ins {
        Ok(row) => {
            let created_at = row.get("created_at");
            if let Err(e) = tx.commit().await {
                // Bug #33: MUST return 503 SERVICE_UNAVAILABLE (NEVER 200 OK) on uncertain COMMIT error!
                error!("internal_book commit error: {e}");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(StorageBookResponse {
                        outcome: "ERROR".into(),
                        ticket: None,
                        error_code: Some("DB_COMMIT_ERR".into()),
                    }),
                )
                    .into_response();
            }
            let ticket = TicketDto {
                ticket_id: booking_id,
                request_id: req.request_id,
                showtime_id: req.showtime_id,
                seat_id: req.seat_id,
                seat_label,
                booked_by_node: req.node_id,
                customer_name: req.customer_name.trim().to_string(),
                price_vnd,
                created_at,
            };

            state.broadcast_ws(&json!({
                "type": "seat_updated",
                "run_id": req.run_id,
                "showtime_id": req.showtime_id,
                "seat_id": req.seat_id,
                "db_status": "SOLD",
                "ticket": ticket
            }));

            (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "SUCCESS".into(),
                    ticket: Some(ticket),
                    error_code: None,
                }),
            )
                .into_response()
        }
        Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
            let constraint = db_err.constraint().unwrap_or("").to_string();
            let _ = tx.rollback().await;
            // Bug #42: Distinguish duplicate `request_id` (idempotent retry -> SUCCESS) vs `(showtime_id, seat_id)` (SEAT_TAKEN)!
            if constraint.contains("request_id") {
                if let Ok(Some(r)) = sqlx::query(
                    "SELECT b.id, b.request_id, b.showtime_id, b.seat_id, s.label, b.node_id, b.customer_name, b.price_vnd, b.created_at
                     FROM bookings b JOIN seats s ON s.id = b.seat_id WHERE b.request_id = $1",
                )
                .bind(req.request_id)
                .fetch_optional(&state.pool)
                .await
                {
                    let ticket = TicketDto {
                        ticket_id: r.get("id"),
                        request_id: r.get("request_id"),
                        showtime_id: r.get("showtime_id"),
                        seat_id: r.get("seat_id"),
                        seat_label: r.get("label"),
                        booked_by_node: r.get::<i32, _>("node_id") as NodeId,
                        customer_name: r.get("customer_name"),
                        price_vnd: r.get("price_vnd"),
                        created_at: r.get("created_at"),
                    };
                    return (
                        StatusCode::OK,
                        Json(StorageBookResponse {
                            outcome: "SUCCESS".into(),
                            ticket: Some(ticket),
                            error_code: None,
                        }),
                    )
                        .into_response();
                }
            }
            (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "SEAT_TAKEN".into(),
                    ticket: None,
                    error_code: Some("UNIQUE_VIOLATION_SEAT_TAKEN".into()),
                }),
            )
                .into_response()
        }
        Err(e) => {
            error!("internal_book insert error: {e}");
            let _ = tx.rollback().await;
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some("DB_INSERT_ERR".into()),
                }),
            )
                .into_response()
        }
    }
}

/// Sandbox endpoint (TC17 vs TC18): writes to `sandbox_attempts` (NO UNIQUE(showtime_id, seat_id))
/// proving Laptop 5 is a passive storage gateway that does NOT coordinate CS!
/// Hardened for #34, #43, #44, #62.
pub async fn internal_sandbox_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageSandboxRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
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
    if !(1..=4).contains(&req.node_id) || req.showtime_id <= 0 || req.seat_id <= 0 {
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

    // Verify seat belongs to showtime room before writing (#34)
    let valid_seat = sqlx::query_scalar::<_, i64>(
        "SELECT 1::bigint FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = $2",
    )
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .fetch_optional(&state.pool)
    .await;
    match valid_seat {
        Ok(Some(_)) => {}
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

    // Optional read barrier ONLY for RA_OFF when >= 2 participants (skip when <= 1 & clean up after #44)!
    if req.mode == "RA_OFF" && req.use_read_barrier {
        let count = req.expected_participants.unwrap_or(4);
        if count >= 2 {
            let key = format!(
                "{}:{}:{}:{}",
                req.run_id, req.showtime_id, req.seat_id, count
            );
            let barrier = {
                let mut map = state.sandbox_barriers.lock().await;
                map.entry(key.clone())
                    .or_insert_with(|| Arc::new(Barrier::new(count)))
                    .clone()
            };
            let _ = tokio::time::timeout(Duration::from_secs(3), barrier.wait()).await;
            // Clean up barrier after release/timeout so future rounds don't reuse stale counts (#44)
            state.sandbox_barriers.lock().await.remove(&key);
        }
    } else if req.read_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(req.read_delay_ms.min(10_000))).await;
    }

    let outcome = if existing == 0 { "SUCCESS" } else { "REJECTED" };
    if let Err(e) = sqlx::query(
        "INSERT INTO sandbox_attempts (attempt_id, run_id, mode, showtime_id, seat_id, node_id, outcome)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(req.attempt_id)
    .bind(&req.run_id)
    .bind(&req.mode)
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .bind(req.node_id as i32)
    .bind(outcome)
    .execute(&state.pool)
    .await
    {
        error!("internal_sandbox_book insert error: {e}");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "DB_INSERT_ERR" })),
        )
            .into_response();
    }

    if outcome == "SUCCESS" {
        // Bug #43: Check actual success count for this (run_id, mode, showtime_id, seat_id)
        // so WS broadcasts accurate DOUBLE_BOOKED vs SOLD!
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
        .unwrap_or(1);

        let ws_db_status = if total_mode_success > 1 {
            "DOUBLE_BOOKED"
        } else {
            "SOLD"
        };
        state.broadcast_ws(&json!({
            "type": "seat_updated",
            "run_id": req.run_id,
            "showtime_id": req.showtime_id,
            "seat_id": req.seat_id,
            "db_status": ws_db_status,
            "sandbox_mode": req.mode,
            "node_id": req.node_id,
            "success_count": total_mode_success,
        }));
    }

    (
        StatusCode::OK,
        Json(StorageSandboxResponse {
            attempt_id: req.attempt_id,
            outcome: outcome.into(),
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
    let run_id = match q.run_id {
        Some(r) if !r.trim().is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };

    let db_seats = match query_seats(&state.pool, showtime_id).await {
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

    // Fetch authoritative showtime price from PG instead of hardcoding 85000 (#69)
    let showtime_price: i64 = sqlx::query_scalar("SELECT price_vnd FROM showtimes WHERE id = $1")
        .bind(showtime_id)
        .fetch_optional(&state.pool)
        .await
        .ok()
        .flatten()
        .unwrap_or(85000);

    let overlays: HashMap<ResourceId, shared::RaSeatOverlay> = {
        let runs = lock_or_recover(&state.runs);
        runs.get(&run_id)
            .map(|p| p.overlays.clone())
            .unwrap_or_default()
    };

    // Bug #43 & #69: Group sandbox_attempts by (seat_id, mode) so RA_ON and RA_OFF never cross-contaminate
    // into a false DOUBLE_BOOKED, and pull real attempt_id & created_at from PG!
    let sandbox_rows = sqlx::query(
        "SELECT seat_id, mode,
                array_agg(node_id ORDER BY created_at) AS nodes,
                (array_agg(attempt_id ORDER BY created_at))[1] AS first_attempt_id,
                MIN(created_at) AS first_created_at
         FROM sandbox_attempts
         WHERE run_id = $1 AND showtime_id = $2 AND outcome = 'SUCCESS'
         GROUP BY seat_id, mode",
    )
    .bind(&run_id)
    .bind(showtime_id)
    .fetch_all(&state.pool)
    .await
    .unwrap_or_default();

    struct SandboxSummary {
        nodes: Vec<i32>,
        first_attempt_id: Uuid,
        first_created_at: DateTime<Utc>,
    }
    let mut sandbox_map: HashMap<i64, SandboxSummary> = HashMap::new();
    for r in sandbox_rows {
        let sid: i64 = r.get("seat_id");
        let nodes: Vec<i32> = r.get("nodes");
        let first_attempt_id: Uuid = r.get("first_attempt_id");
        let first_created_at: DateTime<Utc> = r.get("first_created_at");
        // If both RA_ON and RA_OFF exist for the same seat, prefer whichever has DOUBLE_BOOKED (len > 1)
        let replace = match sandbox_map.get(&sid) {
            Some(prev) => nodes.len() > prev.nodes.len(),
            None => true,
        };
        if replace {
            sandbox_map.insert(
                sid,
                SandboxSummary {
                    nodes,
                    first_attempt_id,
                    first_created_at,
                },
            );
        }
    }

    let live_seats: Vec<LiveSeatDto> = db_seats
        .into_iter()
        .map(|s| {
            let res = ResourceId::new(showtime_id, s.seat_id);
            let ra_overlay = overlays.get(&res).cloned().unwrap_or_default();
            let mut db_status = s.status;
            let mut ticket = s.ticket;
            if let Some(sb) = sandbox_map.get(&s.seat_id) {
                db_status = if sb.nodes.len() > 1 {
                    "DOUBLE_BOOKED".into()
                } else {
                    "SOLD".into()
                };
                if ticket.is_none() {
                    ticket = Some(TicketDto {
                        ticket_id: sb.first_attempt_id,
                        request_id: sb.first_attempt_id,
                        showtime_id,
                        seat_id: s.seat_id,
                        seat_label: s.label.clone(),
                        booked_by_node: sb.nodes[0] as NodeId,
                        customer_name: if sb.nodes.len() > 1 {
                            format!(
                                "TRÙNG x{} ({})",
                                sb.nodes.len(),
                                sb.nodes
                                    .iter()
                                    .map(|n| format!("N{n}"))
                                    .collect::<Vec<_>>()
                                    .join(",")
                            )
                        } else {
                            format!("Guest N{}", sb.nodes[0])
                        },
                        price_vnd: showtime_price,
                        created_at: sb.first_created_at,
                    });
                }
            }
            LiveSeatDto {
                seat_id: s.seat_id,
                label: s.label,
                db_status,
                ra_overlay,
                ticket,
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

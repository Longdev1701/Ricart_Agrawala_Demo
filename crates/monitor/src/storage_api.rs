use crate::state::MonitorState;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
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
use uuid::Uuid;

fn check_token(
    headers: &HeaderMap,
    expected: &str,
) -> Result<(), (StatusCode, Json<serde_json::Value>)> {
    if headers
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
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("db_err: {e}") })),
        )
            .into_response(),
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
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("db_err: {e}") })),
        )
            .into_response(),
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
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("db_err: {e}") })),
        )
            .into_response(),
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
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("db_err: {e}") })),
        )
            .into_response(),
    }
}

/// Stateless booking write called ONLY by a Node that has already won Ricart–Agrawala CS (HELD).
/// NEVER uses SELECT FOR UPDATE, SQL advisory locks, or coordination queues!
pub async fn internal_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageBookRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }

    let mut tx = match state.pool.begin().await {
        Ok(t) => t,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some(format!("DB_BEGIN_ERR: {e}")),
                }),
            )
                .into_response();
        }
    };

    // Spec 06: Protect against crashed HELD writer hanging a PG transaction
    let _ = sqlx::query("SET LOCAL idle_in_transaction_session_timeout = '5s'")
        .execute(&mut *tx)
        .await;
    let _ = sqlx::query("SET LOCAL statement_timeout = '4s'")
        .execute(&mut *tx)
        .await;

    // 1. FD_LEASE Fencing Token guard against zombie writers
    if req.fault_mode == FaultMode::FdLease {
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
                let _ = tx.rollback().await;
                return (
                    StatusCode::OK,
                    Json(StorageBookResponse {
                        outcome: "ERROR".into(),
                        ticket: None,
                        error_code: Some(format!("FENCING_SQL_ERR: {e}")),
                    }),
                )
                    .into_response();
            }
        }
    }

    // 2. Idempotency check by request_id
    if let Ok(Some(r)) = sqlx::query(
        "SELECT b.id, b.request_id, b.showtime_id, b.seat_id, s.label, b.node_id, b.customer_name, b.price_vnd, b.created_at
         FROM bookings b JOIN seats s ON s.id = b.seat_id WHERE b.request_id = $1",
    )
    .bind(req.request_id)
    .fetch_optional(&mut *tx)
    .await
    {
        let _ = tx.commit().await;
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

    // 3. Re-read showtime, seat, authoritative price & existing booking
    let meta = sqlx::query(
        "SELECT sh.room_id, sh.price_vnd, st.label
         FROM showtimes sh JOIN seats st ON st.room_id = sh.room_id
         WHERE sh.id = $1 AND st.id = $2",
    )
    .bind(req.showtime_id)
    .bind(req.seat_id)
    .fetch_optional(&mut *tx)
    .await;

    let (room_id, price_vnd, seat_label): (i64, i64, String) = match meta {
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
            let _ = tx.rollback().await;
            return (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some(format!("DB_READ_ERR: {e}")),
                }),
            )
                .into_response();
        }
    };

    let already = sqlx::query("SELECT id FROM bookings WHERE showtime_id = $1 AND seat_id = $2")
        .bind(req.showtime_id)
        .bind(req.seat_id)
        .fetch_optional(&mut *tx)
        .await;

    if matches!(already, Ok(Some(_))) {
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
    .bind(&req.customer_name)
    .bind(price_vnd)
    .fetch_one(&mut *tx)
    .await;

    match ins {
        Ok(row) => {
            let created_at = row.get("created_at");
            if let Err(e) = tx.commit().await {
                return (
                    StatusCode::OK,
                    Json(StorageBookResponse {
                        outcome: "ERROR".into(),
                        ticket: None,
                        error_code: Some(format!("DB_COMMIT_ERR: {e}")),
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
                customer_name: req.customer_name,
                price_vnd,
                created_at,
            };

            // Push live seat map update immediately over WebSocket!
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
            let _ = tx.rollback().await;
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
            let _ = tx.rollback().await;
            (
                StatusCode::OK,
                Json(StorageBookResponse {
                    outcome: "ERROR".into(),
                    ticket: None,
                    error_code: Some(format!("DB_INSERT_ERR: {e}")),
                }),
            )
                .into_response()
        }
    }
}

/// Sandbox endpoint (TC17 vs TC18): writes to `sandbox_attempts` (NO UNIQUE(showtime_id, seat_id))
/// proving Laptop 5 is a passive storage gateway that does NOT coordinate CS!
pub async fn internal_sandbox_book(
    State(state): State<Arc<MonitorState>>,
    headers: HeaderMap,
    Json(req): Json<StorageSandboxRequest>,
) -> impl IntoResponse {
    if let Err(e) = check_token(&headers, &state.config.internal_token) {
        return e.into_response();
    }
    if req.mode == "RA_ON" && req.use_read_barrier {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "READ_BARRIER_FORBIDDEN_IN_RA_ON" })),
        )
            .into_response();
    }

    let existing: i64 = sqlx::query_scalar(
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

    // Optional read barrier ONLY for RA_OFF so all 4 nodes read simultaneously before writing (TC17)!
    if req.mode == "RA_OFF" && req.use_read_barrier {
        let count = req.expected_participants.unwrap_or(4).max(2);
        let key = format!("{}:{}:{}", req.run_id, req.showtime_id, req.seat_id);
        let barrier = {
            let mut map = state.sandbox_barriers.lock().await;
            map.entry(key.clone())
                .or_insert_with(|| Arc::new(Barrier::new(count)))
                .clone()
        };
        let _ = tokio::time::timeout(Duration::from_secs(3), barrier.wait()).await;
    } else if req.read_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(req.read_delay_ms)).await;
    }

    let outcome = if existing == 0 { "SUCCESS" } else { "REJECTED" };
    let _ = sqlx::query(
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
    .await;

    if outcome == "SUCCESS" {
        state.broadcast_ws(&json!({
            "type": "seat_updated",
            "run_id": req.run_id,
            "showtime_id": req.showtime_id,
            "seat_id": req.seat_id,
            "db_status": "SOLD",
            "sandbox_mode": req.mode,
            "node_id": req.node_id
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
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

pub async fn public_showtimes(
    State(state): State<Arc<MonitorState>>,
    Query(q): Query<ShowtimeQuery>,
) -> impl IntoResponse {
    match query_showtimes(&state.pool, q.movie_id).await {
        Ok(s) => (StatusCode::OK, Json(json!(s))).into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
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
        Some(r) if !r.is_empty() => r,
        _ => state.expected_run_id.read().await.clone(),
    };

    let db_seats = match query_seats(&state.pool, showtime_id).await {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("{e}") })),
            )
                .into_response();
        }
    };

    let overlays: HashMap<ResourceId, shared::RaSeatOverlay> = {
        let runs = state.runs.lock().expect("runs lock");
        runs.get(&run_id)
            .map(|p| p.overlays.clone())
            .unwrap_or_default()
    };

    // Also overlay RA_OFF sandbox successes for the active run so Live Seat Map visibly shows Double Booking!
    let sandbox_rows = sqlx::query(
        "SELECT seat_id, array_agg(node_id ORDER BY created_at) AS nodes
         FROM sandbox_attempts
         WHERE run_id = $1 AND showtime_id = $2 AND outcome = 'SUCCESS'
         GROUP BY seat_id",
    )
    .bind(&run_id)
    .bind(showtime_id)
    .fetch_all(&state.pool)
    .await
    .unwrap_or_default();

    let mut sandbox_map: HashMap<i64, Vec<i32>> = HashMap::new();
    for r in sandbox_rows {
        let sid: i64 = r.get("seat_id");
        let nodes: Vec<i32> = r.get("nodes");
        sandbox_map.insert(sid, nodes);
    }

    let live_seats: Vec<LiveSeatDto> = db_seats
        .into_iter()
        .map(|s| {
            let res = ResourceId::new(showtime_id, s.seat_id);
            let ra_overlay = overlays.get(&res).cloned().unwrap_or_default();
            let mut db_status = s.status;
            let mut ticket = s.ticket;
            if let Some(sb_nodes) = sandbox_map.get(&s.seat_id) {
                db_status = if sb_nodes.len() > 1 {
                    "DOUBLE_BOOKED".into()
                } else {
                    "SOLD".into()
                };
                if ticket.is_none() {
                    ticket = Some(TicketDto {
                        ticket_id: Uuid::nil(),
                        request_id: Uuid::nil(),
                        showtime_id,
                        seat_id: s.seat_id,
                        seat_label: s.label.clone(),
                        booked_by_node: sb_nodes[0] as NodeId,
                        customer_name: if sb_nodes.len() > 1 {
                            format!(
                                "TRÙNG x{} ({})",
                                sb_nodes.len(),
                                sb_nodes
                                    .iter()
                                    .map(|n| format!("N{n}"))
                                    .collect::<Vec<_>>()
                                    .join(",")
                            )
                        } else {
                            format!("Guest N{}", sb_nodes[0])
                        },
                        price_vnd: 85000,
                        created_at: chrono::Utc::now(),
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

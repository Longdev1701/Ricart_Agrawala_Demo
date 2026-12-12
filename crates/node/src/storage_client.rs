use crate::app::{read_or_recover, write_or_recover};
use reqwest::Client;
use serde::Serialize;
use shared::{
    MovieDto, SeatDto, ShowtimeDto, StorageBookRequest, StorageBookResponse, StorageSandboxRequest,
    StorageSandboxResponse, TicketDto, INTERNAL_TOKEN_HEADER,
};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;
use uuid::Uuid;

/// Distinguishes definite pre-BEGIN rejections (safe to release CS) from uncertain
/// commit/network errors where PostgreSQL may still have committed (#24, #33).
#[derive(Debug, Clone)]
pub enum StorageBookError {
    /// Confirmed never committed (e.g., 4xx validation/run_id mismatch, or 503 DB_BEGIN_ERR).
    PreBeginUnavailable(String),
    /// Network timeout, connection reset, or 503 after COMMIT started: outcome is indeterminate.
    UncertainOutcome(String),
}

/// Stateless HTTP client to Laptop 5 Storage Gateway (`/internal/storage/*`).
/// Booking Nodes NEVER hold DATABASE_URL or connect directly to PostgreSQL port 5432.
#[derive(Clone)]
pub struct StorageClient {
    http: Client,
    base_url: Arc<StdRwLock<String>>,
    token: String,
}

impl StorageClient {
    pub fn new(http: Client, monitor_base_url: String, internal_token: String) -> Self {
        Self {
            http,
            base_url: Arc::new(StdRwLock::new(
                monitor_base_url.trim_end_matches('/').to_string(),
            )),
            token: internal_token,
        }
    }

    pub fn set_base_url(&self, monitor_base_url: String) {
        let mut g = write_or_recover(&self.base_url);
        *g = monitor_base_url.trim_end_matches('/').to_string();
    }

    pub fn base_url(&self) -> String {
        read_or_recover(&self.base_url).clone()
    }

    /// Checks Laptop 5 `/health` AND verifies `db_ready == true` (#45).
    pub async fn ping(&self) -> bool {
        let url = format!("{}/health", self.base_url());
        let Ok(resp) = self
            .http
            .get(&url)
            .timeout(Duration::from_millis(1200))
            .send()
            .await
        else {
            return false;
        };
        if !resp.status().is_success() {
            return false;
        }
        resp.json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|v| v.get("db_ready").and_then(|b| b.as_bool()))
            .unwrap_or(false)
    }

    pub async fn list_movies(&self) -> Result<Vec<MovieDto>, String> {
        let url = format!("{}/internal/storage/movies", self.base_url());
        self.http
            .get(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "STORAGE_UNREACHABLE".to_string())?
            .error_for_status()
            .map_err(|e| {
                format!(
                    "STORAGE_HTTP_{}",
                    e.status().map(|s| s.as_u16()).unwrap_or(503)
                )
            })?
            .json::<Vec<MovieDto>>()
            .await
            .map_err(|_| "STORAGE_DECODE_ERR".to_string())
    }

    pub async fn list_showtimes(&self, movie_id: Option<i64>) -> Result<Vec<ShowtimeDto>, String> {
        let mut url = format!("{}/internal/storage/showtimes", self.base_url());
        if let Some(mid) = movie_id {
            url.push_str(&format!("?movie_id={mid}"));
        }
        self.http
            .get(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "STORAGE_UNREACHABLE".to_string())?
            .error_for_status()
            .map_err(|e| {
                format!(
                    "STORAGE_HTTP_{}",
                    e.status().map(|s| s.as_u16()).unwrap_or(503)
                )
            })?
            .json::<Vec<ShowtimeDto>>()
            .await
            .map_err(|_| "STORAGE_DECODE_ERR".to_string())
    }

    pub async fn list_seats(&self, showtime_id: i64) -> Result<Vec<SeatDto>, String> {
        let url = format!(
            "{}/internal/storage/showtimes/{showtime_id}/seats",
            self.base_url()
        );
        self.http
            .get(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "STORAGE_UNREACHABLE".to_string())?
            .error_for_status()
            .map_err(|e| {
                format!(
                    "STORAGE_HTTP_{}",
                    e.status().map(|s| s.as_u16()).unwrap_or(503)
                )
            })?
            .json::<Vec<SeatDto>>()
            .await
            .map_err(|_| "STORAGE_DECODE_ERR".to_string())
    }

    pub async fn get_booking_by_request(
        &self,
        request_id: Uuid,
    ) -> Result<Option<TicketDto>, String> {
        let url = format!(
            "{}/internal/storage/bookings?request_id={request_id}",
            self.base_url()
        );
        let resp = self
            .http
            .get(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|_| "STORAGE_UNREACHABLE".to_string())?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        resp.error_for_status()
            .map_err(|e| {
                format!(
                    "STORAGE_HTTP_{}",
                    e.status().map(|s| s.as_u16()).unwrap_or(503)
                )
            })?
            .json::<Option<TicketDto>>()
            .await
            .map_err(|_| "STORAGE_DECODE_ERR".to_string())
    }

    /// Calls Laptop 5 `/internal/storage/bookings` while distinguishing definite pre-BEGIN
    /// failures from uncertain commit/network errors (#24, #33).
    pub async fn book_in_cs(
        &self,
        req: &StorageBookRequest,
        timeout: Duration,
    ) -> Result<StorageBookResponse, StorageBookError> {
        let url = format!("{}/internal/storage/bookings", self.base_url());
        let resp = self
            .http
            .post(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .json(req)
            .timeout(timeout)
            .send()
            .await
            .map_err(|e| {
                if e.is_connect() {
                    StorageBookError::PreBeginUnavailable("STORAGE_CONNECT_REFUSED".into())
                } else {
                    StorageBookError::UncertainOutcome(format!("STORAGE_IO_ERR: {e}"))
                }
            })?;

        let status = resp.status();
        if status.is_success() {
            return resp
                .json::<StorageBookResponse>()
                .await
                .map_err(|_| StorageBookError::UncertainOutcome("STORAGE_DECODE_ERR".into()));
        }

        // Parse structured error payload if present
        let err_code = resp
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|v| {
                v.get("error_code")
                    .or_else(|| v.get("error"))
                    .and_then(|s| s.as_str())
                    .map(String::from)
            })
            .unwrap_or_else(|| format!("STORAGE_HTTP_{}", status.as_u16()));

        // Definite pre-commit rejections (never committed in PG):
        if status.is_client_error()
            || matches!(
                err_code.as_str(),
                "DB_BEGIN_ERR"
                    | "DB_UNAVAILABLE"
                    | "RUN_ID_MISMATCH"
                    | "INVALID_NODE_ID"
                    | "INVALID_FENCING_TOKEN"
                    | "INVALID_RESOURCE"
            )
        {
            Err(StorageBookError::PreBeginUnavailable(err_code))
        } else {
            // e.g. DB_COMMIT_ERR or 502/504 proxy error -> commit outcome is indeterminate!
            Err(StorageBookError::UncertainOutcome(err_code))
        }
    }

    pub async fn sandbox_book(
        &self,
        req: &StorageSandboxRequest,
    ) -> Result<StorageSandboxResponse, String> {
        let timeout_ms = req.read_delay_ms.min(60_000).saturating_add(10_000);
        self.post_json(
            "/internal/storage/sandbox-book",
            req,
            Duration::from_millis(timeout_ms),
        )
        .await
    }

    async fn post_json<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &T,
        timeout: Duration,
    ) -> Result<R, String> {
        let url = format!("{}{}", self.base_url(), path);
        self.http
            .post(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .json(body)
            .timeout(timeout)
            .send()
            .await
            .map_err(|_| "STORAGE_UNREACHABLE".to_string())?
            .error_for_status()
            .map_err(|e| {
                format!(
                    "STORAGE_HTTP_{}",
                    e.status().map(|s| s.as_u16()).unwrap_or(503)
                )
            })?
            .json::<R>()
            .await
            .map_err(|_| "STORAGE_DECODE_ERR".to_string())
    }
}

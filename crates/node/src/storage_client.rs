use crate::app::{read_or_recover, write_or_recover};
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde::Serialize;
use shared::{
    MovieDto, SeatDto, ShowtimeDto, StorageBookRequest, StorageBookResponse, StorageSandboxRequest,
    StorageSandboxResponse, TicketDto, INTERNAL_TOKEN_HEADER,
};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;
use uuid::Uuid;

/// Distinguishes definite pre-BEGIN / deterministic rollback rejections (safe to release CS)
/// from uncertain commit/network errors where PostgreSQL may still have committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageBookError {
    /// Confirmed never committed (e.g., 4xx validation/run_id mismatch, 503 DB_BEGIN_ERR,
    /// DB_UNAVAILABLE, or deterministic `DB_ROLLED_BACK_*`).
    PreBeginUnavailable(String),
    /// Network timeout, connection reset, or 503 after COMMIT started (`DB_COMMIT_UNCERTAIN`):
    /// outcome is indeterminate.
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

    /// Computes dynamic HTTP timeout for `sandbox_book` so `cs_hold_ms / read_delay_ms >= 8000`
    /// never hits a hardcoded 8-second cutoff.
    pub fn sandbox_book_timeout(read_delay_ms: u64) -> Duration {
        Duration::from_millis(read_delay_ms.saturating_add(6000))
    }

    /// Checks Laptop 5 `/health` AND verifies `db_ready == true`.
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
        self.get_json("/internal/storage/movies", Duration::from_secs(3))
            .await
    }

    pub async fn list_showtimes(&self, movie_id: Option<i64>) -> Result<Vec<ShowtimeDto>, String> {
        let path = match movie_id {
            Some(mid) => format!("/internal/storage/showtimes?movie_id={mid}"),
            None => "/internal/storage/showtimes".to_string(),
        };
        self.get_json(&path, Duration::from_secs(3)).await
    }

    pub async fn list_seats(&self, showtime_id: i64) -> Result<Vec<SeatDto>, String> {
        let path = format!("/internal/storage/showtimes/{showtime_id}/seats");
        self.get_json(&path, Duration::from_secs(3)).await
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
        Self::decode_json_response(resp).await
    }

    /// Calls Laptop 5 `/internal/storage/bookings` while distinguishing definite pre-BEGIN
    /// or deterministic rollback failures from uncertain commit/network errors.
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

        // Definite pre-commit or deterministic rollback rejections (guaranteed never committed in PG):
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
            || err_code.starts_with("DB_ROLLED_BACK_")
        {
            Err(StorageBookError::PreBeginUnavailable(err_code))
        } else {
            // e.g. DB_COMMIT_UNCERTAIN / DB_COMMIT_ERR / 502 / 504 -> outcome is indeterminate.
            Err(StorageBookError::UncertainOutcome(err_code))
        }
    }

    pub async fn sandbox_book(
        &self,
        req: &StorageSandboxRequest,
    ) -> Result<StorageSandboxResponse, String> {
        let timeout = Self::sandbox_book_timeout(req.read_delay_ms);
        self.sandbox_book_with_timeout(req, timeout).await
    }

    pub async fn sandbox_book_with_timeout(
        &self,
        req: &StorageSandboxRequest,
        timeout: Duration,
    ) -> Result<StorageSandboxResponse, String> {
        self.post_json("/internal/storage/sandbox-book", req, timeout)
            .await
    }

    async fn get_json<R: DeserializeOwned>(
        &self,
        path: &str,
        timeout: Duration,
    ) -> Result<R, String> {
        let url = format!("{}{}", self.base_url(), path);
        let resp = self
            .http
            .get(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .timeout(timeout)
            .send()
            .await
            .map_err(Self::map_transport_err)?;
        Self::decode_json_response(resp).await
    }

    async fn post_json<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &T,
        timeout: Duration,
    ) -> Result<R, String> {
        let url = format!("{}{}", self.base_url(), path);
        let resp = self
            .http
            .post(&url)
            .header(INTERNAL_TOKEN_HEADER, &self.token)
            .json(body)
            .timeout(timeout)
            .send()
            .await
            .map_err(Self::map_transport_err)?;
        Self::decode_json_response(resp).await
    }

    fn map_transport_err(err: reqwest::Error) -> String {
        if err.is_connect() {
            "STORAGE_CONNECT_REFUSED".to_string()
        } else {
            "STORAGE_UNREACHABLE".to_string()
        }
    }

    async fn decode_json_response<R: DeserializeOwned>(
        resp: reqwest::Response,
    ) -> Result<R, String> {
        resp.error_for_status()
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

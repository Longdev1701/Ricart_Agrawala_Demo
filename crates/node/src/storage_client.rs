use reqwest::Client;
use serde::Serialize;
use shared::{
    MovieDto, SeatDto, ShowtimeDto, StorageBookRequest, StorageBookResponse, StorageSandboxRequest,
    StorageSandboxResponse, TicketDto, INTERNAL_TOKEN_HEADER,
};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;
use uuid::Uuid;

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
        let mut g = self.base_url.write().expect("storage base_url lock");
        *g = monitor_base_url.trim_end_matches('/').to_string();
    }

    pub fn base_url(&self) -> String {
        self.base_url.read().expect("storage base_url lock").clone()
    }

    pub async fn ping(&self) -> bool {
        let url = format!("{}/health", self.base_url());
        self.http
            .get(&url)
            .timeout(Duration::from_millis(1200))
            .send()
            .await
            .map(|r| r.status().is_success())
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
            .map_err(|e| format!("storage_unreachable: {e}"))?
            .error_for_status()
            .map_err(|e| format!("storage_status: {e}"))?
            .json::<Vec<MovieDto>>()
            .await
            .map_err(|e| format!("storage_decode: {e}"))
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
            .map_err(|e| format!("storage_unreachable: {e}"))?
            .error_for_status()
            .map_err(|e| format!("storage_status: {e}"))?
            .json::<Vec<ShowtimeDto>>()
            .await
            .map_err(|e| format!("storage_decode: {e}"))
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
            .map_err(|e| format!("storage_unreachable: {e}"))?
            .error_for_status()
            .map_err(|e| format!("storage_status: {e}"))?
            .json::<Vec<SeatDto>>()
            .await
            .map_err(|e| format!("storage_decode: {e}"))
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
            .map_err(|e| format!("storage_unreachable: {e}"))?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        resp.error_for_status()
            .map_err(|e| format!("storage_status: {e}"))?
            .json::<Option<TicketDto>>()
            .await
            .map_err(|e| format!("storage_decode: {e}"))
    }

    pub async fn book_in_cs(
        &self,
        req: &StorageBookRequest,
        timeout: Duration,
    ) -> Result<StorageBookResponse, String> {
        self.post_json("/internal/storage/bookings", req, timeout)
            .await
    }

    pub async fn sandbox_book(
        &self,
        req: &StorageSandboxRequest,
    ) -> Result<StorageSandboxResponse, String> {
        self.post_json(
            "/internal/storage/sandbox-book",
            req,
            Duration::from_secs(8),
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
            .map_err(|e| format!("storage_unreachable: {e}"))?
            .error_for_status()
            .map_err(|e| format!("storage_status: {e}"))?
            .json::<R>()
            .await
            .map_err(|e| format!("storage_decode: {e}"))
    }
}

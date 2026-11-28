# 04 — Thiết kế Backend Rust (Bản Tiêu chuẩn `STRICT_RA` & Bản Nâng cao `FD_LEASE`)

## 1. Cargo workspace đầy đủ

```text
distributed-cinema/
├── Cargo.toml
├── Cargo.lock
├── crates/
│   ├── shared/src/{lib.rs,protocol.rs,models.rs,config.rs}
│   ├── ra-core/src/{lib.rs,clock.rs,state.rs,engine.rs,membership.rs}
│   ├── node/src/{main.rs,app.rs,booking.rs,storage_client.rs,transport.rs,telemetry.rs,handlers.rs,failure_detector.rs,fault_injector.rs}
│   └── monitor/src/{main.rs,collector.rs,projection.rs,ws.rs,metrics.rs,storage_api.rs,connectivity.rs,demo_control.rs}
├── frontend/booking/
├── frontend/monitor/
├── migrations/
├── configs/
├── scripts/
├── tests/
└── docs/
```

Mỗi crate có `Cargo.toml` riêng; `node` và `monitor` là binary. `ra-core` **thuần túy không phụ thuộc PostgreSQL/Axum/Reqwest** để chạy unit test và in-memory 4-node oracle siêu nhanh. `shared` là nguồn chân lý duy nhất cho wire schema và contract JSON fixtures dùng chung giữa backend và frontend.

| Crate/dependency | Công dụng |
|---|---|
| `tokio` | Runtime async, task, channel (`mpsc`/`watch`), mutex, timer (`Instant`) |
| `axum` | REST API, WebSocket (`/ws/events`), middleware fault injection, static UI |
| `reqwest` | HTTP client tái sử dụng cho peer mesh, heartbeat, telemetry, monitor probe |
| `serde`, `serde_json` | Wire format JSON UTF-8 |
| `sqlx` | PostgreSQL connection pool, migrations, transactions (`READ COMMITTED`) |
| `uuid` | `request_id`, `booking_id`, `message_id`, `event_id` |
| `tracing`, `tracing-subscriber` | Structured logging (chỉ log error code, không log mật khẩu/token) |
| `thiserror` | Định nghĩa lỗi nghiệp vụ, protocol và fencing |
| `tower-http` | Static files, trace, CORS |

Chốt phiên bản tương thích tại thời điểm khởi tạo và commit `Cargo.lock`; không dùng bản `latest` không kiểm soát giữa 5 máy.

---

## 2. Kiểu dữ liệu cốt lõi (`shared` & `ra-core`)

```rust
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;
use uuid::Uuid;

pub type NodeId = u32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ResourceId { pub showtime_id: i64, pub seat_id: i64 }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State { Released, Wanted, Held }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultMode { RaOff, StrictRa, FdLease }

pub struct ActiveRequest {
    pub id: Uuid,
    pub ts: u64,
    pub epoch: u64,
    pub pending: HashSet<NodeId>, // Phải là tập peer khác nhau, không dùng số đếm đơn thuần
}

pub struct DeferredRequest {
    pub sender: NodeId,
    pub request_id: Uuid,
    pub request_ts: u64,
    pub message_id: Uuid,
}

pub struct CsLease {
    pub resource: ResourceId,
    pub request_id: Uuid,
    pub fencing_token: i64, // ((epoch as i64) << 36) | ((request_ts as i64) << 4) | (node_id as i64)
    pub expires_at: Instant,
}

pub struct ResourceState {
    pub state: State,
    pub active: Option<ActiveRequest>,
    pub lease: Option<CsLease>,
    pub deferred: HashMap<Uuid, DeferredRequest>,
}

pub enum DecisionEntry {
    Deferred(DeferredRequest),
    Granted(RaReply), // Lưu nguyên bản RaReply gốc (message_id, clock, in_reply_to) để replay
}

pub struct EpochState {
    pub mode: FaultMode,
    pub epoch: u64,
    pub active_members: HashSet<NodeId>, // Động theo Epoch ở FD_LEASE; cố định {1..4} ở STRICT_RA
    pub is_synced: bool,                 // false khi đang chạy Bước 1-3 Dynamic Re-join
    pub suspect_timeout_ms: u64,         // mặc định 3000ms
    pub lease_ttl_ms: u64,               // mặc định 5000ms
}

pub struct BookingJobRecord {
    pub request_id: Uuid,
    pub payload_hash: String,            // Kiểm tra 409 Conflict khi trùng client_request_id khác body
    pub resource: ResourceId,
    pub status: JobStatus,               // QUEUED|WAITING|BLOCKED|PARTITION_BLOCKED|PROCESSING|SUCCESS|SEAT_TAKEN|FAILED
    pub request_ts: Option<u64>,
    pub replies_received: usize,
    pub replies_expected: usize,         // Động theo len(active_members) - 1
    pub ticket_id: Option<Uuid>,
    pub error_code: Option<String>,
}

pub struct LocalLogEntry {
    pub seq: u64,
    pub mono_ms: u64,
    pub kind: String,                    // SEND_REQ, RECV_REPLY, DEFER, EPOCH_CHG, JOIN_SENT, SYNCED...
    pub message: String,
}
```

### Quy tắc lưu trữ in-memory trên mỗi Node
- **`DecisionCache`:** ánh xạ `(run_id, sender_id, request_id, resource) -> DecisionEntry`. Khi `finish` giải phóng CS, tạo `RaReply` gốc một lần cho từng `DeferredRequest`, cập nhật cache sang `DecisionEntry::Granted(reply)` rồi đẩy vào outbox. Duplicate `REQUEST` luôn replay nguyên bản `RaReply` đã lưu (giữ nguyên `message_id` & `clock`).
- **`JobStore`:** `HashMap<Uuid, BookingJobRecord>` lưu in-memory theo phiên `run_id`, giới hạn tối đa `1.000` job/phiên để tránh phình RAM.
- **`LocalRaLog`:** ring buffer `VecDeque<LocalLogEntry>` (tối đa `100` dòng gần nhất) trả trực tiếp qua `GET /api/node/status` để màn hình Booking Client trên từng Laptop 1–4 hiển thị realtime quá trình nhận `REPLY` từ 3 máy còn lại và các sự kiện `FD_LEASE` / `Re-join`.

---

## 3. Đồng thời 2 lớp & Vòng đời Task (`crates/node`)

1. **`EngineState` (mutex ngắn hoặc single actor — tuyệt đối không `await` I/O khi đang giữ lock):** chứa `LamportClock`, `EpochState`, `HashMap<ResourceId, ResourceState>`, `DecisionCache` và `LocalRaLog`. Mọi hàm chuyển trạng thái (`begin`, `on_request`, `on_reply`, `try_enter`, `finish`, `on_epoch_change`, `on_join`, `on_join_ack`) chỉ tính toán thuần và trả `Vec<Action>` để transport/telemetry thực thi bên ngoài lock.
2. **`local_gate[resource]` (`Arc<tokio::sync::Mutex<()>>`):** chỉ serialize các booking cục bộ cùng một `(showtime_id, seat_id)`. Các handler mạng (`/internal/ra/*`, `/internal/fd/*`) **tuyệt đối không** lấy `local_gate`.
3. **Vòng đời Booking Worker (`booking.rs`):**
   - `POST /api/bookings` kiểm tra input + idempotency (`payload_hash` → `409` nếu khác body), kiểm tra `is_synced == true` và không ở `PARTITION_BLOCKED`, tạo `BookingJobRecord`, spawn worker và trả `202 Accepted` ngay.
   - Worker: acquire `local_gate[resource]` → `engine.begin` (lấy `request_ts = tick()` một lần, đóng băng `clock = request_ts` cho cả 3 `REQUEST`) → gửi outbox song song → chờ `watch`/`Notify` kiểm tra dưới lock (tránh lost wakeup) cho tới khi `pending.is_empty()` → `try_enter` (khởi tạo `CsLease` với `fencing_token = (epoch << 36) | (request_ts << 4) | node_id`) → gọi **`storage_client.rs`** (`POST /internal/storage/bookings` tới Laptop 5 `:8090` kèm `INTERNAL_TOKEN` & `fencing_token`) → chỉ gọi `engine.finish` sau khi nhận kết quả xác định (`SUCCESS`/`SEAT_TAKEN`/`FAILED`) → xả deferred `REPLY` → release `local_gate`.
   - Nếu đang giữ CS mà quá `lease_ttl_ms`: hủy request HTTP ghi vé và dựa vào `resource_fencing` tại `storage_api` / PostgreSQL bảo vệ toàn vẹn.

---

## 4. Module Chịu lỗi `failure_detector.rs` & Giao thức Tái gia nhập (`FD_LEASE`)

- **Peer Health & Heartbeat Loop:**
  - Chạy background task độc lập gọi `GET /health` (mỗi `2s`, timeout `1s` — chỉ phục vụ hiển thị UI `peer_health`); vòng lặp `POST /internal/fd/heartbeat` mỗi `1s` **chỉ chạy khi `FAULT_MODE=FD_LEASE`** (tắt hoàn toàn ở `STRICT_RA` và `RA_OFF`).
- **Phát hiện nút chết & Bỏ phiếu đa số (`EpochPropose`):**
  - Quá `suspect_timeout_ms` (`3s`) không nhận heartbeat từ $P_k$ → đánh dấu `SUSPECTED_DEAD`, phát `PEER_SUSPECTED`. **Không bao giờ cho 1 nút đơn phương bỏ peer.**
  - Nếu $P_k$ có thể đang giữ CS (`HELD` ở Kịch bản B): đợi hết thời gian an toàn `T_suspect + T_lease` (`5s`) để bảo đảm Lease cũ đã hết hạn và PostgreSQL `idle_in_transaction_session_timeout = '5s'` đã rollback transaction treo.
  - Phát `POST /internal/fd/epoch-propose` đề xuất `new_epoch = epoch + 1`, `new_members = active_members \ {P_k}`. Chỉ khi thu đủ **$\ge \lfloor N/2 \rfloor + 1 = 3/4$ phiếu đồng ý** mới áp dụng `new_epoch`, cập nhật `replies_expected = active_members.len() - 1` (`3 → 2`) và đánh thức các booking đang chờ (Kịch bản A, B, C, D2 cụm 3 máy). Nếu bản thân nằm trong cụm thiểu số ($< 3/4$ peer liên lạc được, vd 1 máy bị tách ở `3–1` hoặc 2 máy ở `2–2`) → chuyển `PARTITION_BLOCKED`.
- **Dynamic Re-join Protocol (4 bước trong `membership.rs` + `failure_detector.rs`):**
  1. Nút hồi sinh $P_k$ khởi tạo `RELEASED`, xóa `deferred_queue`, đặt `is_synced = false`, phát `POST /internal/fd/join` (`JOIN(k)`) tới toàn bộ peer cấu hình.
  2. Mỗi nút sống $P_i$ nhận `JOIN(k)` → thêm $k$ vào `active_members` (`epoch += 1`), cập nhật `replies_expected`; **nếu $P_i$ đang `WANTED` thì gửi bù `REQUEST(req_ts_i, i)` cho $P_k$**; trả `POST /internal/fd/join-ack` (`JOIN_ACK(i, epoch, clock_i, active_members)`).
  3. $P_k$ nhận đủ `JOIN_ACK` từ **đa số thành viên sống** → cập nhật $C_k = \max(C_k, C_i) + 1$, đồng bộ `epoch` & `active_members` → bật **`is_synced = true`**.
  4. **False Positive Lag:** nếu gói từ $P_k$ mang cùng `epoch` (chỉ mới `SUSPECTED`) → chuyển `SUSPECTED -> ALIVE` & `defer` nếu đang `HELD`; nếu mang `epoch < current_epoch` → từ chối cấp `REPLY` và trả `REJOIN_REQUIRED` buộc $P_k$ quay về Bước 1 (`JOIN`).

---

## 5. Module Điều khiển Demo `fault_injector.rs` & `POST /internal/demo/reset`

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FaultKind { None, Dead, LagTimeout, PacketLoss, Partition }

#[derive(Debug, Clone)]
pub struct FaultConfig {
    pub kind: FaultKind,
    pub delay_ms: u64,
    pub drop_rate: f32,
    pub blocked_peers: HashSet<NodeId>,
}
```

- **Axum Middleware & Reqwest Wrapper (chỉ kích hoạt khi `DEMO_FAULT_CONTROLS=true`):**
  - Mọi request đi qua `/internal/ra/*` và `/internal/fd/*` đều đi qua kiểm tra `FaultConfig` (lưu trong `Arc<RwLock<FaultConfig>>`):
    - `Dead`: trả lỗi/ngắt kết nối cho toàn bộ `/internal/ra/*` & `/internal/fd/*`, dừng gửi heartbeat, xóa `deferred_queue` RAM — **nhưng vẫn giữ `/api/node/status` và `/api/node/fault` hoạt động** để giao diện trên laptop đó hiển thị trạng thái `DEAD` và bấm nút **`🔄 Tắt sự cố & Tái gia nhập`**!
    - `LagTimeout` / `PacketLoss`: sleep `delay_ms` hoặc ngẫu nhiên drop theo `drop_rate`.
    - `Partition`: chặn hai chiều với mọi peer thuộc `blocked_peers`.
  - Khi nhận `POST /api/node/fault` với `fault = "NONE"` và `trigger_rejoin = true`: ở `FD_LEASE` tự động gọi luồng **Dynamic Re-join 4 bước**; ở `STRICT_RA` trả `409 REJOIN_NOT_ALLOWED_IN_STRICT_RA` nếu trước đó máy đã `DEAD`.
- **Coordinated Demo Reset (`POST /internal/demo/reset`):**
  - Xác thực `INTERNAL_TOKEN`, hủy toàn bộ fault đang bật, đặt lại `run_id`, `fault_mode`, `suspect_timeout_ms`, `lease_ttl_ms`, `artificial_delay_ms`, `cs_hold_ms`, reset `clock = 0`, `epoch = 1`, `active_members = {1..4}`, `is_synced = true`, xóa sạch `EngineState` / `DecisionCache` / `JobStore` / `LocalRaLog`, và phát `DEMO_SESSION_RESET` — cho phép đổi giữa **Tắt RA**, **Bản Tiêu chuẩn** và **Bản Nâng cao** trong `< 1s` mà không cần tắt mở terminal trên 4 laptop.

---

## 6. Transport Outbox, Telemetry & Kiến trúc `crates/monitor`

### Transport & Telemetry trên `crates/node`
- Tái sử dụng một `reqwest::Client`, gửi song song tới các peer đang hoạt động; timeout `1.5s–2s`/lần, retry backoff (`0.25s–2s`) + jitter, giữ nguyên `message_id` gốc. HTTP `202` chỉ là Transport ACK, tuyệt đối không tính là RA `REPLY`.
- `telemetry.rs`: bounded `mpsc` channel gửi `TelemetryEvent` (bắt buộc kèm `mono_ms` từ `Instant::now()` lúc khởi động) tới Monitor; cảnh báo `TELEMETRY_DROPPED` + tùy chọn spool JSONL cục bộ; không bao giờ `await` Monitor dưới `EngineState` lock.

### Kiến trúc nội bộ `crates/monitor` (Laptop 5 — `:8090`)
1. **`storage_api.rs` (Shared Resource Gateway — duy nhất module giữ SQLx pool):** mở SQLx pool cục bộ tới PostgreSQL `127.0.0.1:5432` (hoặc Docker `127.0.0.1:5433`, **`max_connections = 15`**), phục vụ `GET /internal/storage/{movies,showtimes,seats,bookings}`, `POST /internal/storage/bookings` (mở transaction ngắn `READ COMMITTED` + `SET LOCAL idle_in_transaction_session_timeout = '5s'` + kiểm tra `resource_fencing`, **tuyệt đối không khóa hàng đợi điều phối**), `POST /internal/storage/sandbox-book`, và ghép dữ liệu ghế/vé cho `GET /api/showtimes/{id}/live-seats` (cập nhật ngay qua WebSocket khi commit!).
2. **`collector.rs`:** nhận `POST /internal/events` (đơn hoặc batch; có cờ `ingest_enabled` bật/tắt độc lập cho `TC11`), xác thực `INTERNAL_TOKEN`, dedup theo `event_id`, gán `ingest_seq`, kiểm tra liên tục `node_seq` từng Node, ghi JSONL theo `run_id`.
3. **`projection.rs`:** dựng snapshot quan sát (Node status, Epoch/Lease, active requests) và chạy bộ kiểm chứng **DAG Happens-Before** (3 loại cạnh: cục bộ `(n,s)->(n,s+1)`, `REQUEST_SENT->RECEIVED`, `REPLY_SENT->RECEIVED`; BFS/DFS reachability cho mọi cặp CS cùng resource → `OBSERVING`/`PASS`/`INCONCLUSIVE`/`FAIL`).
4. **`metrics.rs`:** tính `wait_ms`/`cs_ms` từ `mono_ms` trên cùng Node, `p50`/`p95`, đếm `message_id` duy nhất tách riêng retry, export CSV/JSONL.
5. **`connectivity.rs`:** phục vụ `GET /api/cluster/connectivity` và `POST /api/cluster/connectivity/check` — gọi song song `GET /health` tới 4 Node (đo RTT HTTP, khớp `run_id`, trạng thái `storage_reachable`) + kiểm tra PG cục bộ và tổng hợp `peer_health` thành ma trận Full-Mesh `4×4` (`12/12` hướng).
6. **`demo_control.rs`:** phục vụ `POST /api/demo/reset` — fan-out `POST /internal/demo/reset` tới đồng loạt 4 Node rồi chạy `TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;` khi idle (`< 50ms`), tuyệt đối không tham gia cấp quyền CS.
7. **`ws.rs`:** đẩy snapshot + delta qua `WS /ws/events` kèm watermark `ingest_seq`.

---

## 7. Thứ tự phát triển & Nghiệm thu Backend

- [ ] **Pha 1A:** `crates/shared` DTO (`mono_ms`, `epoch`, `FaultMode`, Storage Gateway, test & demo schemas) + fixtures JSON; `crates/ra-core` unit tests + in-memory 4-node oracle.
- [ ] **Pha 1B:** `crates/monitor` (`storage_api` nối nội bộ PG `127.0.0.1` `max_connections=15` + `resource_fencing`, `collector`, `projection` DAG, `ws`, `metrics`, `connectivity`, `demo_control`) và `crates/node` (`storage_client`, HTTP transport + outbox retry + `JobStore` + `LocalRaLog` + `fault_injector.rs` + `POST /internal/demo/reset`); test 4 process localhost (`8081–8084`) + 1 Monitor (`8090`).
- [ ] **Pha 2:** `failure_detector.rs` + `membership.rs` (`FD_LEASE`: Heartbeat `1s`, `T_suspect=3s`, Majority Epoch `>=3/4`, CS Lease `5s`, Dynamic Re-join 4 bước `JOIN`/`JOIN_ACK`, False Positive `REJOIN_REQUIRED`); pass `TC20–TC26`.
- [ ] **Pha 3:** Build UI static + config `.env` LAN 5 laptop (chỉ mở cổng `8080` và `8090`); kiểm tra sạch:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets`
  - `cargo test --workspace`
  - `cargo build --release --workspace`

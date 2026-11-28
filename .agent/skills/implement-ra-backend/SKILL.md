---
name: implement-ra-backend
description: >-
  Use this skill when scaffolding or implementing the Rust Cargo workspace (shared, ra-core, node),
  Lamport clock, per-resource Ricart-Agrawala engine, HTTP transport outbox with retry, PostgreSQL
  migrations/repository, booking job worker, or backend unit and localhost integration tests.
---

# Triển khai Backend Rust (Shared, RA Core, Node & PostgreSQL)

## Tài liệu tham chiếu gốc

- [03-thuat-toan.md](../../references/03-thuat-toan.md) — Thuật toán RA theo resource, Lamport Clock, giả mã, chứng minh.
- [04-backend-rust.md](../../references/04-backend-rust.md) — Cargo workspace, kiểu dữ liệu, đồng thời 2 lớp, transport & telemetry.
- [05-api-giao-thuc.md](../../references/05-api-giao-thuc.md) — REST API, REQUEST/REPLY JSON, telemetry event schema.
- [06-co-so-du-lieu.md](../../references/06-co-so-du-lieu.md) — Schema SQL, transaction trong CS, seed data, sandbox table.

## Quy trình triển khai theo đúng thứ tự

### Bước 1: Khởi tạo Cargo Workspace & `crates/shared`
1. Tạo workspace `Cargo.toml` với 4 crate: `crates/shared`, `crates/ra-core`, `crates/node`, `crates/monitor`; chốt phiên bản dependency và commit `Cargo.lock`.
2. Trong `crates/shared`:
   - `models.rs`: `NodeId (u32)`, `ResourceId { showtime_id: i64, seat_id: i64 }`, DTO cho Movie/Showtime/Seat/Booking/JobStatus (`QUEUED`, `WAITING`, `BLOCKED`, `PROCESSING`, `SUCCESS`, `SEAT_TAKEN`, `FAILED`), `BookingJobRecord` kèm `payload_hash` (kiểm tra `409 Conflict`).
   - `protocol.rs`: schema `RaRequest`, `RaReply`, `TelemetryEvent` (bắt buộc có `mono_ms: u64` bên cạnh `local_time`), `EventKind` (đủ các loại chuẩn), schema cho `/internal/test/prepare`, `/internal/test/start`, `/internal/test/sandbox-book`, `/internal/admin/shutdown`, cùng validator cho `run_id`, `sender_id` (1..=4, khác receiver), `receiver_id`, `INTERNAL_TOKEN`.
   - `config.rs`: loader cấu hình zero-config + `.env` (mặc định `FAULT_MODE=STRICT_RA` tắt Heartbeat, tự dò `frontend/*/dist`, cho phép `NODE_ID`/`PEERS` trống khi khởi động standalone để kết nối động qua Web UI; hỗ trợ đủ `NODE_ID`, `BIND_ADDR`, `RUN_ID`, `PEERS`, `DATABASE_URL` chỉ Laptop 5, `MONITOR_URL`, `INTERNAL_TOKEN`, `TEST_MODE`).
3. Lưu contract JSON fixture dùng chung trong `tests/fixtures/` để frontend và backend đọc cùng chuẩn.

### Bước 2: Xây dựng `crates/ra-core` (thuần túy, không I/O)
1. `clock.rs`: `LamportClock(u64)` với `tick()` và `on_receive(remote_clock)`.
2. `state.rs`: `State::{Released, Wanted, Held}`, `ActiveRequest { id, ts, pending: HashSet<NodeId> }`, `DeferredRequest`, `ResourceState`, và `DecisionCache` ánh xạ `(run_id, sender_id, request_id, resource) -> DecisionEntry::{Deferred(DeferredRequest), Granted(RaReply)}`.
3. `engine.rs`: các hàm thuần `begin`, `on_request`, `on_reply`, `try_enter`, `finish` trả về `Vec<Action>` (`SendRequest`, `SendReply`, `EmitEvent`, `NotifyReady`):
   - **Quy ước broadcast thống nhất:** gọi `request_ts = tick()` đúng một lần khi `begin`, atomically chuyển `RELEASED -> WANTED`; cả 3 `REQUEST` và mọi lần retry mang chung `request_ts` và `clock = request_ts`.
   - `should_defer`: `Released => false`, `Held => true`, `Wanted => (own_ts, own_id) < (in_ts, in_id)`.
   - Duplicate `REQUEST`: tra `DecisionCache`; nếu `Granted(saved_reply)` thì replay **nguyên bản `saved_reply` gốc** (giữ cố định `message_id`, `clock`, `in_reply_to`); nếu `Deferred` thì giữ nguyên, không tái đánh giá.
   - `on_reply`: kiểm tra `run_id`, `resource`, `active_request_id`, `sender_id`; xóa khỏi `pending` tối đa một lần.
   - `finish`: chuyển `HELD -> RELEASED`, tạo `RaReply` cho từng `DeferredRequest`, cập nhật `DecisionCache` sang `Granted(reply)` rồi đẩy vào reply outbox.

### Bước 3: Migrations & Storage Gateway (`crates/monitor/src/storage_api.rs`)
1. Tạo migration trong `migrations/` cho 5 bảng chính (`movies`, `rooms`, `seats`, `showtimes`, `bookings` với `node_id CHECK 1..4`) với composite FKs và `UNIQUE(showtime_id, seat_id)`, `UNIQUE(request_id)`, cộng bảng `resource_fencing(showtime_id, seat_id, last_fencing_token)` cho chế độ `FD_LEASE`.
2. Tạo bảng đối chứng tách biệt `sandbox_attempts(attempt_id UUID PK, run_id, mode, showtime_id, seat_id, node_id, outcome, created_at)` (KHÔNG đặt `UNIQUE(showtime_id, seat_id)`).
3. Tạo seed **idempotent** (`INSERT ... ON CONFLICT DO NOTHING` + `setval` đồng bộ sequence): 3 phim demo (poster local), 2 phòng (5 hàng × 8 ghế `A01`–`E08`), suất chiếu ổn định (`101`, `102`), ghế `A05` ID ổn định `5`, giá mẫu `85000` VND.
4. Viết **`storage_api.rs` trên Laptop 5 (`crates/monitor`)** — duy nhất module kết nối PostgreSQL cục bộ (`127.0.0.1:5432` hoặc Docker `127.0.0.1:5433`, SQLx pool **`max_connections = 15`**; không mở cổng `5432` ra LAN):
   - Dựng sơ đồ ghế bằng `LEFT JOIN bookings` (phục vụ cả 4 Node qua `/internal/storage/*` lẫn `Live Seat Map` qua WebSocket).
   - `POST /internal/storage/bookings` (stateless, **không lock điều phối**): chỉ được Node gọi sau khi xác minh `HELD` và CS Lease chưa hết hạn; mở `BEGIN` (`READ COMMITTED`) + `SET LOCAL idle_in_transaction_session_timeout = '5s'`; ở chế độ `FD_LEASE`, kiểm tra nguyên tử `fencing_token > last_fencing_token` với `fencing_token = (epoch << 36) | (request_ts << 4) | node_id` trên `resource_fencing` (chặn zombie write); đọc lại ghế & giá từ DB; kiểm tra idempotency `request_id`; `INSERT` nếu trống; bắt unique violation trả `SEAT_TAKEN`.

### Bước 4: Xây dựng `crates/node` (không chứa `DATABASE_URL` / không dùng `sqlx`)
1. `app.rs`: giữ `EngineState` (kèm `epoch`, `is_synced`, `active_members`, `cs_lease_deadline`) dưới lock ngắn (không await I/O), `local_gates: HashMap<ResourceId, Arc<tokio::sync::Mutex<()>>>`, `JobStore` **in-memory** (có `payload_hash` và giới hạn số job/phiên), `LocalRaLog` (ring buffer 100 dòng), và `PeerHealthMonitor` + `FailureDetector` (gọi `GET /health` mỗi `2s`; vòng lặp `/internal/fd/heartbeat` mỗi `1s` **chỉ chạy khi `FAULT_MODE=FD_LEASE`**; theo dõi `T_suspect = 3s`, chỉ loại peer qua bỏ phiếu đa số $\ge 3/4$ `EPOCH_PROPOSE`, hỗ trợ **Dynamic Re-join** qua `/internal/fd/join` và `/internal/fd/join-ack` — nút hồi sinh khởi tạo `is_synced=false`, nút sống đang `WANTED` gửi bù `REQUEST`, chỉ mở `is_synced=true` khi đủ đa số `JOIN_ACK` + cập nhật $C_k = \max(C_k, C_i) + 1$; xử lý False Positive Timeout bằng phục hồi ngầm cùng `epoch` hoặc `REJOIN_REQUIRED` nếu lệch `epoch`).
2. `storage_client.rs` & `transport.rs`: tái sử dụng `reqwest::Client` — `storage_client` gọi `/internal/storage/*` trên Laptop 5 (`MONITOR_URL`) để đọc phim/ghế và ghi vé sau khi vào `HELD`; `transport` gửi song song tới 3 peer với timeout ngắn (vd 2s/lần), retry backoff (`0.25s–2s`) + jitter, giữ nguyên `message_id` gốc; hỗ trợ `barrier_hold_outbound` khi `TEST_MODE=true`.
3. `booking.rs`: worker độc lập xử lý vòng đời job sau khi API trả `202`:
   - Acquire `local_gate[resource]` → `engine.begin` → enqueue 3 `REQUEST` → await đủ 3 `REPLY` (hoặc `len(active_nodes) - 1` ở `FD_LEASE`; dùng `watch`/`Notify` tránh lost wakeup; sau ngưỡng cảnh báo vd 5s đổi job status thành `BLOCKED` nhưng vẫn `WANTED` và retry) → `try_enter` → DB transaction → chỉ gọi `engine.finish` khi commit/rollback đã xác định → release `local_gate`.
   - Nếu outcome COMMIT không rõ do rớt mạng DB: giữ an toàn/đánh dấu phiên lỗi, không release mù.
4. `handlers.rs`: implement đầy đủ REST API `:8080`, kết nối LAN động từ Web UI (`POST /api/cluster/connect` & `POST /internal/cluster/sync-peers`), idempotency `client_request_id` (`409` nếu khác `payload_hash`), backpressure (`429` nếu quá tải), `POST /internal/demo/reset` (reset sạch RAM `clock=0, epoch=1, active_nodes=[1..4], is_synced=true`, đổi `run_id` & `fault_mode` từ Monitor mà không cần restart terminal), `POST /api/node/fault` + middleware **`Local Fault Injector`** (chỉ bật khi `DEMO_FAULT_CONTROLS=true`: giả lập `DEAD`/`LAG_TIMEOUT`/`PACKET_LOSS`/`PARTITION` và tự chạy 4 bước `JOIN`/`JOIN_ACK` khi tắt lỗi ở `FD_LEASE`), `POST /internal/admin/shutdown`, và các endpoint `/internal/test/{prepare,start,sandbox-book}` chỉ bật khi `TEST_MODE=true` (trả `400` nếu `RA_ON` kèm `use_read_barrier=true`, phát đầy đủ telemetry `BOOKING_SUCCESS`/`BOOKING_REJECTED` cho cả `RA_OFF` & `RA_ON`). Phục vụ static `frontend/booking/dist` nếu cấu hình.
5. `telemetry.rs`: bounded channel gửi event (kèm `mono_ms` từ `Instant`) bất đồng bộ tới Monitor (có cảnh báo `TELEMETRY_DROPPED` + tùy chọn spool JSONL local); tuyệt đối không await Monitor dưới `EngineState` lock.

## Kiểm chứng hoàn thành

1. Unit test `ra-core`: clock, tie-break `(ts, node_id)`, khác resource độc lập, duplicate REQUEST/REPLY, stale REPLY, interleaving `begin`/`on_request`/`finish`, không lost wakeup.
2. In-memory 4-node test với fake transport (reorder, duplicate, delay) + oracle khẳng định max concurrent `HELD` trên cùng resource `<= 1`.
3. Chạy 4 process `node` trên `localhost` khác port (`8081..8084`), đặt cùng 1 ghế: đúng 1 `SUCCESS`, 3 `SEAT_TAKEN`, tổng 24 thông điệp RA logic.
4. Chạy bộ lệnh kiểm tra chuẩn:
   ```powershell
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets
   cargo test --workspace
   cargo build --release --workspace
   ```

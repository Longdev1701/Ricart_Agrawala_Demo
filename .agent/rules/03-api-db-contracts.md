---
trigger: model_decision
description: Hợp đồng API REST/WebSocket cho Node (8080) và Monitor (8090), cấu trúc JSON cho REQUEST/REPLY/Telemetry Event, PostgreSQL schema, quy tắc transaction và sandbox đối chứng. Dùng khi viết hoặc sửa code API, DTO, database, frontend client hoặc monitor.
---

# Hợp đồng API, Wire Protocol & PostgreSQL

Nguồn đầy đủ: `.agent/references/05-api-giao-thuc.md` và `.agent/references/06-co-so-du-lieu.md`.

## 1. Quy ước Wire & Xác thực nội bộ

- JSON UTF-8 trên HTTP/LAN. Request ID, Booking ID, Event ID dùng UUID (hoặc ID duy nhất xác định).
- `resource` luôn là object `{ "showtime_id": i64, "seat_id": i64 }`; nhãn ghế (`A05`) chỉ dùng hiển thị UI.
- Mọi endpoint `/internal/*` bắt buộc kiểm tra: shared secret (`INTERNAL_TOKEN`, không lộ lên frontend), `run_id` khớp phiên, `sender_id` thuộc membership hợp lệ (1..4 và khác chính mình), `receiver_id` khớp node hiện tại.

## 2. API Booking Node (`:8080`)

| Method & Path | Mô tả |
|---|---|
| `GET /health` | `node_id`, `run_id`, readiness (peers + DB) |
| `GET /api/movies` | Danh sách phim |
| `GET /api/showtimes?movie_id=1` | Danh sách suất chiếu |
| `GET /api/showtimes/{id}/seats` | Danh sách ghế kèm trạng thái `available`/`sold` |
| `POST /api/bookings` | Tạo job bất đồng bộ, trả `202 Accepted` + `request_id` ngay |
| `GET /api/booking-requests/{id}` | Trạng thái job, `replies_received`, `replies_expected=3`, `pending_peers`, `request_ts`, `resource`, `ticket`, `error_code` |
| `GET /api/bookings?request_id=...` | Tra cứu vé theo mã yêu cầu |
| `GET /api/node/status` | `node_id`, `bind_addr`, `monitor_url`, `cluster_connected`, `clock`, `epoch`, `is_synced`, `fault_mode`, `active_fault`, `active_members`, `replies_expected`, `peer_health`, trạng thái RA theo resource, `deferred` list, `local_ra_logs` |
| `POST /api/cluster/connect` | Kết nối LAN từ giao diện Booking Client (`{ node_id: 1..4, monitor_url }`): gửi `/internal/cluster/register` lên Laptop 5, đổi `node_id`/`monitor_url` nóng và đồng bộ bảng `peers` mà không cần `.env` |
| `POST /internal/cluster/sync-peers` | Nhận từ Monitor (có `INTERNAL_TOKEN`): đồng bộ danh sách IP LAN thực tế của các peer khi có laptop mới gia nhập cụm |
| `POST /api/node/fault` | Chỉ khi `DEMO_FAULT_CONTROLS=true`: máy tự bật/tắt sự cố cục bộ (`NONE`/`DEAD`/`LAG_TIMEOUT`/`PACKET_LOSS`/`PARTITION`) & kích hoạt `trigger_rejoin` |
| `POST /api/node/cs/config` & `/release` | Chỉ khi `DEMO_FAULT_CONTROLS=true`: tự chỉnh cấu hình CS cục bộ (`cs_mode`: `AUTO`/`MANUAL_HOLD`, `cs_hold_ms` từ `0` chạy thật, `lease_ttl_ms`) và bấm thả CS thủ công (`Commit & Thoát CS`) khi đang `HELD` |
| `POST /internal/ra/request` | Nhận RA `REQUEST` (kèm `epoch`), trả `202` (HTTP ACK, không phải quyền RA) |
| `POST /internal/ra/reply` | Nhận RA `REPLY` (kèm `epoch`), trả `202` |
| `POST /internal/fd/heartbeat` | Chỉ chạy ở chế độ `FD_LEASE`: trao đổi heartbeat (`node_id`, `epoch`, `ra_state_summary`) định kỳ `1s` giữa các peer |
| `POST /internal/fd/epoch-propose` | Chế độ `FD_LEASE`: đề xuất & bỏ phiếu đa số ($\ge 3/4$) chuyển `epoch + 1` khi loại peer `SUSPECTED_DEAD` |
| `POST /internal/fd/join` | Chế độ `FD_LEASE`: nút hồi sinh (`is_synced=false`) gửi `JOIN(node_id)` xin tái gia nhập động |
| `POST /internal/fd/join-ack` | Chế độ `FD_LEASE`: nút sống trả `JOIN_ACK(sender_id, epoch, clock, active_nodes)` (kèm gửi bù `REQUEST` nếu đang `WANTED`) |
| `POST /internal/demo/reset` | Nhận lệnh từ Monitor (có `INTERNAL_TOKEN`): đổi `run_id`, `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`), `suspect_ms`, `lease_ttl_ms`, `delay_ms`, `cs_mode`, `cs_hold_ms` và reset sạch RAM mà không cần restart terminal |
| `POST /internal/demo/cs-config` | Nhận lệnh cập nhật nóng cấu hình CS (`cs_mode`, `cs_hold_ms`, `lease_ttl_ms`) hoặc `release_held` từ Monitor mà không reset phiên |
| `POST /internal/test/prepare` | Chỉ khi `TEST_MODE=true`: cấu hình `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`), `delay_ms`, `cs_hold_ms`, `lease_ttl_ms`, `barrier_hold_outbound`, `sandbox_mode` |
| `POST /internal/test/start` | Chỉ khi `TEST_MODE=true`: phát job thử nghiệm hoặc mở khóa `release_barrier` |
| `POST /internal/test/sandbox-book` | Chỉ khi `TEST_MODE=true`: tạo attempt trên `sandbox_attempts` (`RA_ON` / `RA_OFF`) |
| `POST /internal/admin/shutdown` | Yêu cầu dừng graceful toàn phiên (có kiểm tra `INTERNAL_TOKEN`) để reset an toàn |

- **Trạng thái job & `JobStore`:** `QUEUED`, `WAITING`, `BLOCKED`, `PARTITION_BLOCKED`, `PROCESSING`, `SUCCESS`, `SEAT_TAKEN`, `FAILED`. Lưu **in-memory** theo phiên trên từng Node kèm `payload_hash` (đủ cho MVP, không tạo bảng DB riêng cho job).
- **Idempotency:** trùng `client_request_id` với cùng `payload_hash` trả trạng thái cũ; khác `payload_hash` trả `409 Conflict`. `SEAT_TAKEN` là kết quả nghiệp vụ hợp lệ, không biến thành HTTP `500`. Quá tải job trả `429`. Giá vé luôn lấy từ DB, không tin frontend.
- **Peer health check:** background task gọi `GET /health` tới 3 peer định kỳ (`2s`/lần, timeout `1s`) chỉ để hiển thị UI & readiness; tuyệt đối không thay đổi membership hay quyết định RA.

### Schema `REQUEST` và `REPLY`

- `REQUEST`: `version`, `run_id`, `message_id`, `type: "REQUEST"`, `sender_id`, `receiver_id`, `resource`, `request_id`, `request_ts`, `clock` (luôn bằng `request_ts` cho cả 3 peer trong cùng một yêu cầu).
- `REPLY`: thêm `in_reply_to` (khớp `message_id` của `REQUEST`), `type: "REPLY"`; giữ nguyên `message_id` & `clock` gốc khi replay từ `DecisionCache`.

## 3. API Monitor & Storage Gateway (`:8090` trên Laptop 5)

| Method & Path | Mô tả |
|---|---|
| `GET /health` | Tình trạng collector + kết nối PostgreSQL cục bộ (`127.0.0.1`) |
| `POST /internal/events` | Nhận 1 event hoặc batch từ Node (có thể bật/tắt riêng để test `TC11`) |
| `GET /internal/storage/movies` & `/showtimes` & `/showtimes/{id}/seats` | **Storage Gateway:** 4 Node đọc phim/suất chiếu/ghế (không mở cổng `5432` ra LAN) |
| `POST /internal/storage/bookings` & `GET /internal/storage/bookings?request_id=...` | **Storage Gateway (stateless, không lock điều phối):** Node gọi **chỉ sau khi đã `HELD`** kèm `node_id`, `request_id`, `epoch`, `request_ts`, `fencing_token` để mở transaction ghi vé vào PG cục bộ |
| `POST /internal/storage/sandbox-book` | Chỉ `TEST_MODE=true` hoặc chế độ `RA_OFF`: ghi `sandbox_attempts` (`RA_ON`/`RA_OFF`) chứng minh Laptop 5 không điều phối khóa |
| `GET /api/snapshot?run_id=...` | Trạng thái quan sát hiện tại + watermark |
| `GET /api/movies` & `GET /api/showtimes?movie_id=...` | Đọc phim/suất chiếu cho Dashboard Laptop 5 |
| `GET /api/showtimes/{id}/live-seats?run_id=...` | Sơ đồ ghế realtime: ghép vé thật trong DB (`AVAILABLE`/`SOLD`) với trạng thái RA (`WANTED`/`HELD`) từ telemetry |
| `GET /api/cluster/info` | Trả danh sách IP LAN tự dò của Laptop 5 (`lan_urls`), `run_id` và `registered_nodes` để hiển thị nút copy IP trên Monitor Dashboard |
| `POST /internal/cluster/register` | Nhận đăng ký từ Laptop 1–4 (`{ node_id, port }`, có `INTERNAL_TOKEN`): tự trích xuất IP LAN thật từ TCP socket (`ConnectInfo<SocketAddr>`), lưu vào danh bạ cụm và fan-out `POST /internal/cluster/sync-peers` tới các Node còn lại |
| `GET /api/cluster/connectivity` & `POST .../check` | Ma trận kết nối 5 máy: `Monitor ↔ 4 Node` (RTT `/health`), `Storage ↔ PG`, và full-mesh `4×4` (12 hướng) từ `peer_health` |
| `GET /api/events?run_id=...&after=...` | Log phân trang theo `ingest_seq` |
| `GET /api/metrics?run_id=...` | Số liệu theo kịch bản / resource |
| `WS /ws/events` | Đẩy snapshot + delta (cập nhật ngay cả `Live Seat Map` khi commit); reconnect lấy snapshot mới |
| `POST /api/demo/reset` | Laptop 5 chọn `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`) + tham số demo → fan-out `POST /internal/demo/reset` tới 4 Node + chạy `TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;` khi idle |
| `POST /api/demo/cs-config` | Laptop 5 cập nhật nóng cấu hình CS (`cs_mode`: `AUTO`/`MANUAL_HOLD`, `cs_hold_ms` từ `0ms` tốc độ thật, `lease_ttl_ms`) hoặc thả CS đang giữ tới toàn cụm / 1 Node cụ thể |
| `POST /internal/monitor/ingest-toggle` | Tùy chọn cho `TC11`: bật/tắt riêng nhận telemetry `/internal/events` trong khi `storage_api` vẫn phục vụ đặt vé bình thường |
| `POST /api/test-runs` | Tùy chọn: khởi tạo kịch bản test |

- **Trường Event:** `event_id`, `run_id`, `node_id`, `node_seq`, `clock`, `mono_ms` (u64, milliseconds từ monotonic clock lúc khởi động Node dùng tính `wait_ms`/`cs_ms`), `kind`, `peer_id`, `request_id`, `message_id`, `resource`, `local_time` (wall clock chỉ để hiển thị), `data`.
- **Event kinds chuẩn:** `NODE_STARTED`, `HEARTBEAT`, `REQUEST_CREATED`, `REQUEST_SENT`, `REQUEST_RECEIVED`, `REPLY_DEFERRED`, `REPLY_SENT`, `REPLY_RECEIVED`, `ENTER_CS`, `EXIT_CS`, `BOOKING_SUCCESS`, `BOOKING_REJECTED`, `BOOKING_ERROR`, `WAIT_TIMEOUT`, `TELEMETRY_DROPPED`, `PEER_SUSPECTED`, `EPOCH_CHANGED`, `LEASE_EXPIRED`, `FENCING_REJECTED`, `NODE_JOINING`, `NODE_REJOINED`, `REJOIN_REQUIRED`, `FAULT_INJECTED`, `DEMO_SESSION_RESET`.

## 4. PostgreSQL Schema, Pool (nội bộ Laptop 5) & Transaction

- Bảng chính: `movies`, `rooms`, `seats` (`UNIQUE(room_id, label)`, `UNIQUE(id, room_id)`), `showtimes` (`UNIQUE(id, room_id)`), `bookings` (`id UUID PK`, `request_id UUID UNIQUE`, `showtime_id`, `seat_id`, `room_id`, `node_id CHECK 1..4`, `customer_name`, `price_vnd`, composite FKs tới `showtimes(id, room_id)` và `seats(id, room_id)`, `UNIQUE(showtime_id, seat_id)`), `resource_fencing(showtime_id, seat_id, last_fencing_token)`.
- **Kết nối nội bộ & Pool:** **Duy nhất Laptop 5 (`crates/monitor/src/storage_api.rs`)** kết nối cục bộ tới PostgreSQL qua `127.0.0.1:5432` (hoặc Docker `127.0.0.1:5433`) với SQLx pool `max_connections = 15`. **Không mở cổng `5432` ra LAN, không phân phát `DATABASE_URL` sang Laptop 1–4.** Seed phải idempotent (`ON CONFLICT DO NOTHING` + đồng bộ sequence `setval`) để cố định `showtime_id` `101`/`102` và ID ghế `A05`.
- **Trạng thái ghế:** không lưu cột `sold` trên `seats`; dựng bằng `LEFT JOIN bookings` theo `showtime_id`.
- **Transaction trong CS & Fencing Token (`FD_LEASE`):** Node chỉ gọi `POST /internal/storage/bookings` **sau khi** đã xác minh `HELD` đúng `(resource, request_id)` và **CS Lease chưa hết hạn**. Tại `storage_api` trên Laptop 5, mở `BEGIN` (`READ COMMITTED`) + `SET LOCAL idle_in_transaction_session_timeout = '5s'`, **tuyệt đối không xếp hàng chờ hay đặt lock điều phối**. Ở chế độ `FD_LEASE`, kiểm tra và cập nhật nguyên tử `resource_fencing(showtime_id, seat_id, last_fencing_token)` với `fencing_token = (epoch << 36) | (request_ts << 4) | node_id` — nếu `fencing_token <= last_fencing_token` thì `ROLLBACK` ngay (chặn zombie writer). Đọc lại suất chiếu, ghế, giá và vé hiện có; nếu trùng `request_id` trả idempotent; nếu ghế đã bán trả `SEAT_TAKEN`; nếu trống `INSERT bookings` và `COMMIT`, xử lý unique violation an toàn; Node nhận kết quả xác định rồi mới gọi `finish` để thoát CS và gửi deferred `REPLY`.
- **Sandbox bật/tắt RA:** tách bảng `sandbox_attempts(attempt_id UUID PK, run_id TEXT, mode TEXT, showtime_id BIGINT, seat_id BIGINT, node_id INT, outcome TEXT, created_at TIMESTAMPTZ)` — **KHÔNG** đặt `UNIQUE(showtime_id, seat_id)`; tuyệt đối không gỡ constraint trên bảng `bookings` thật. Barrier ép đọc đồng thời chỉ dùng ở chế độ `RA_OFF`, không đưa vào CS của chế độ `RA_ON` (sẽ deadlock).

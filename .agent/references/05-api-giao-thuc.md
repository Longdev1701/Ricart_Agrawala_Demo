# 05 — API và giao thức truyền thông

## 1. Quy ước chung

JSON UTF-8, HTTP trên LAN. ID yêu cầu và sự kiện dùng UUID. Resource ID truyền dạng object có hai số nguyên; hiển thị nhãn ghế A05 chỉ dùng cho UI. Mọi message nội bộ có `run_id`, sender, receiver, logical message ID; kiểm tra sender thuộc đúng membership và dùng shared secret nội bộ (không lộ lên frontend). Đây là mạng lab tin cậy, không công khai dịch vụ ra Internet.

## 2. API Booking Node (8080)

| Method + path | Input / output |
|---|---|
| GET `/health` | node_id, run_id, readiness |
| GET `/api/movies` | danh sách phim |
| GET `/api/showtimes?movie_id=1` | suất chiếu |
| GET `/api/showtimes/101/seats` | danh sách ghế và available/sold |
| POST `/api/bookings` | tạo job, trả 202 |
| GET `/api/booking-requests/{id}` | trạng thái job + progress |
| GET `/api/bookings?request_id=...` | tra cứu vé theo mã yêu cầu |
| GET `/api/node/status` | `node_id`, `bind_addr`, `monitor_url`, `cluster_connected`, clock, epoch, is_synced, fault_mode, active_fault, active_members, peer health, trạng thái theo resource, local_ra_logs |
| POST `/api/cluster/connect` | kết nối từ Booking UI (`{ node_id: 1..4, monitor_url }`): gọi `/internal/cluster/register` lên Laptop 5, đổi `node_id`/`monitor_url` nóng và đồng bộ `peers` mà không cần `.env` |
| POST `/internal/cluster/sync-peers` | nhận từ Monitor (kèm `INTERNAL_TOKEN`): đồng bộ danh sách IP LAN thực tế của 4 Node để tự ghép Full-Mesh `12/12` |
| POST `/api/node/fault` | chỉ `DEMO_FAULT_CONTROLS=true`: máy tự bật/tắt sự cố (`NONE`/`DEAD`/`LAG_TIMEOUT`/`PACKET_LOSS`/`PARTITION`) & `trigger_rejoin` |
| POST `/internal/ra/request` | nhận REQUEST (kèm `epoch`), trả 202 ACK |
| POST `/internal/ra/reply` | nhận REPLY (kèm `epoch`), trả 202 ACK |
| POST `/internal/fd/heartbeat` | chỉ chạy ở chế độ `FD_LEASE`: trao đổi heartbeat (`1s`/lần) phát hiện peer chết |
| POST `/internal/fd/epoch-propose` | chế độ `FD_LEASE`: bỏ phiếu đa số ($\ge 3/4$) tăng `epoch` loại peer chết |
| POST `/internal/fd/join` | chế độ `FD_LEASE`: nút hồi sinh (`is_synced=false`) gửi `JOIN(node_id)` xin tái gia nhập động |
| POST `/internal/fd/join-ack` | chế độ `FD_LEASE`: nút sống trả `JOIN_ACK(sender_id, epoch, clock, active_nodes)` (kèm gửi bù `REQUEST` nếu đang `WANTED`) |
| POST `/internal/demo/reset` | nhận từ Monitor (kèm `INTERNAL_TOKEN`): đổi `run_id`, `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`) và reset sạch RAM không cần tắt mở terminal |
| POST `/internal/test/prepare` | chỉ `TEST_MODE=true`, cấu hình `fault_mode`, delay, `lease_ttl_ms`, barrier và sandbox mode |
| POST `/internal/test/start` | chỉ `TEST_MODE=true`, phát job thử nghiệm hoặc mở khóa barrier |
| POST `/internal/test/sandbox-book` | chỉ `TEST_MODE=true`, tạo attempt đối chứng trên `sandbox_attempts` |
| POST `/internal/admin/shutdown` | dừng graceful toàn phiên (yêu cầu `INTERNAL_TOKEN`) để reset sạch |

Ví dụ POST booking:

```json
{
  "client_request_id": "f7e28853-2fb1-4ced-b402-cdcbd9dc0001",
  "showtime_id": 101,
  "seat_id": 5,
  "customer_name": "Khach Node 1"
}
```

```json
{"request_id":"f7e28853-2fb1-4ced-b402-cdcbd9dc0001","status":"QUEUED","node_id":1}
```

Status API trả `QUEUED`, `WAITING`, `BLOCKED`, `PROCESSING`, `SUCCESS`, `SEAT_TAKEN`, `FAILED`. BLOCKED không phải trạng thái RA mới và không nhất thiết là kết quả cuối; vẫn WANTED. Kèm `replies_received`, `replies_expected=3`, `pending_peers`, `request_ts`, `resource`, `ticket` nếu thành công, `error_code` nếu lỗi. Poll 300–500ms khi pending, 2–3s cho sơ đồ ghế. Giá lấy từ database, không tin giá frontend gửi.

## 3. Message REQUEST

```json
{
  "version": 1,
  "run_id": "demo-001",
  "epoch": 1,
  "message_id": "m-request-n1-n2-001",
  "type": "REQUEST",
  "sender_id": 1,
  "receiver_id": 2,
  "resource": {"showtime_id": 101, "seat_id": 5},
  "request_id": "f7e28853-2fb1-4ced-b402-cdcbd9dc0001",
  "request_ts": 5,
  "clock": 5
}
```

Một REQUEST cho mỗi peer (gồm 3 gói riêng với `message_id` riêng cho từng peer đích). Theo quy ước broadcast logic thống nhất, cả 3 gói REQUEST của cùng một yêu cầu đều mang chung `request_ts` và `clock = request_ts`. Retry giữ nguyên toàn bộ message đã tạo. `message_id` trong ví dụ viết dễ đọc; khi triển khai dùng UUID hoặc ID xác định duy nhất.

## 4. Message REPLY

```json
{
  "version": 1,
  "run_id": "demo-001",
  "message_id": "m-reply-n2-n1-001",
  "type": "REPLY",
  "sender_id": 2,
  "receiver_id": 1,
  "resource": {"showtime_id": 101, "seat_id": 5},
  "request_id": "f7e28853-2fb1-4ced-b402-cdcbd9dc0001",
  "request_ts": 5,
  "clock": 8,
  "in_reply_to": "m-request-n1-n2-001"
}
```

REPLY không chứa quyết định từ Monitor. Reject run_id sai, sender không phải peer, receiver sai, trường không hợp lệ. Message của request cũ không làm pending của request mới giảm. Duplicate hợp lệ trả ACK, không tăng số quyền. HTTP 2xx từ REQUEST endpoint không được tính là REPLY.

## 5. API Monitor & Storage Gateway (`8090` trên Laptop 5)

| Method + path | Chức năng |
|---|---|
| GET `/health` | tình trạng collector + kết nối PostgreSQL cục bộ `127.0.0.1` |
| POST `/internal/events` | nhận một event hoặc batch (bật/tắt riêng qua `ingest-toggle` khi test `TC11`) |
| GET `/internal/storage/movies` & `/showtimes` & `/showtimes/{id}/seats` | **Storage Gateway:** 4 Node đọc phim/suất chiếu/ghế (không mở cổng `5432` ra LAN) |
| POST `/internal/storage/bookings` & GET `/internal/storage/bookings?request_id=...` | **Storage Gateway (stateless, không khóa điều phối):** Node gọi **sau khi đã `HELD`** kèm `node_id`, `request_id`, `epoch`, `request_ts`, `fencing_token` |
| POST `/internal/storage/sandbox-book` | chỉ `TEST_MODE=true` hoặc `RA_OFF`: ghi `sandbox_attempts` (`RA_ON`/`RA_OFF`) |
| POST `/internal/monitor/ingest-toggle` | tùy chọn `TC11`: bật/tắt riêng thu thập telemetry mà vẫn giữ `storage_api` chạy |
| GET `/api/snapshot?run_id=...` | trạng thái quan sát hiện tại, watermark |
| GET `/api/movies` & `/api/showtimes?movie_id=...` | đọc phim/suất chiếu cho Dashboard Laptop 5 |
| GET `/api/showtimes/{id}/live-seats?run_id=...` | sơ đồ ghế realtime (ghép `AVAILABLE`/`SOLD` từ DB + `WANTED`/`HELD` từ telemetry) |
| GET `/api/cluster/info` | tự dò và trả IP LAN của Laptop 5 (`lan_urls`), `run_id` và `registered_nodes` để hiển thị nút copy IP trên Monitor Dashboard |
| POST `/internal/cluster/register` | nhận đăng ký từ Laptop 1–4 (`{ node_id, port }`, kèm `INTERNAL_TOKEN`): tự trích IP LAN thật từ TCP socket (`ConnectInfo`), lưu vào danh bạ cụm và đẩy `POST /internal/cluster/sync-peers` cho các Node khác |
| GET `/api/cluster/connectivity` | trả trạng thái kết nối 5 máy (`Monitor↔Node`, `Storage↔PG`, ma trận full-mesh `4×4`) |
| POST `/api/cluster/connectivity/check` | chủ động probe `/health` tới cả 4 Node ngay lập tức và trả kết quả mới |
| GET `/api/events?run_id=...&after=...` | log phân trang |
| GET `/api/metrics?run_id=...` | số liệu theo kịch bản/resource |
| WS `/ws/events` | snapshot/delta (đẩy ngay thay đổi `Live Seat Map`), reconnect lấy snapshot mới |
| POST `/api/demo/reset` | chọn `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`) + tham số demo → fan-out `POST /internal/demo/reset` tới 4 Node + `TRUNCATE` DB demo khi idle |
| POST `/api/test-runs` | tùy chọn: khởi tạo kịch bản test |

Event ví dụ:

```json
{
  "event_id": "e-n1-0042", "run_id": "demo-001",
  "node_id": 1, "node_seq": 42, "clock": 11, "mono_ms": 14250,
  "kind": "REPLY_RECEIVED", "peer_id": 2,
  "request_id": "f7e28853-2fb1-4ced-b402-cdcbd9dc0001",
  "message_id": "m-reply-n2-n1-001",
  "resource": {"showtime_id": 101, "seat_id": 5},
  "local_time": "2026-01-01T10:00:00Z",
  "data": {"received": 2, "expected": 3}
}
```

`mono_ms` là số millisecond tính từ monotonic clock (`Instant`) khi Node khởi động, bắt buộc dùng để tính `wait_ms` và `cs_ms` trên cùng Node. `local_time` chỉ phục vụ hiển thị. Event kinds: NODE_STARTED, HEARTBEAT, REQUEST_CREATED, REQUEST_SENT, REQUEST_RECEIVED, REPLY_DEFERRED, REPLY_SENT, REPLY_RECEIVED, ENTER_CS, EXIT_CS, BOOKING_SUCCESS, BOOKING_REJECTED, BOOKING_ERROR, WAIT_TIMEOUT, TELEMETRY_DROPPED, **PEER_SUSPECTED**, **EPOCH_CHANGED**, **LEASE_EXPIRED**, **FENCING_REJECTED**, **NODE_JOINING**, **NODE_REJOINED**, **REJOIN_REQUIRED**, **FAULT_INJECTED**, **DEMO_SESSION_RESET**. HEARTBEAT mang snapshot gọn (`epoch`, `is_synced`, `fault_mode`, `active_fault`, `active_members`, `peer_health`, `clock`, số job đang chạy).

## 5.1. Schema Test Endpoints (chỉ mở khi `TEST_MODE=true`)

`POST /internal/test/prepare` — cấu hình kịch bản trên từng Node (trả `200 OK` kèm trạng thái sẵn sàng):
```json
{
  "run_id": "test-tc06-001",
  "synthetic_delay_ms": 200,
  "cs_hold_ms": 300,
  "barrier_hold_outbound": true,
  "sandbox_mode": "RA_ON"
}
```
- `barrier_hold_outbound: true`: khi nhận job thử nghiệm, Node vẫn tạo `WANTED` và đóng băng `request_ts` ngay lập tức, nhưng tạm giữ các gói `REQUEST` ở tầng transport cho đến khi nhận lệnh mở barrier.

`POST /internal/test/start` — kích hoạt job thử nghiệm hoặc thả barrier:
```json
{
  "run_id": "test-tc06-001",
  "action": "SUBMIT_BOOKING",
  "booking": {
    "client_request_id": "f7e28853-2fb1-4ced-b402-cdcbd9dc0001",
    "showtime_id": 101,
    "seat_id": 5,
    "customer_name": "Guest N1"
  }
}
```
*(hoặc `{"run_id": "test-tc06-001", "action": "RELEASE_BARRIER"}` để thả đồng loạt các gói `REQUEST` đang bị giữ ở barrier sau khi cả 4 Node đã báo `WANTED` cùng timestamp).*

`POST /internal/test/sandbox-book` — chạy thử nghiệm đối chứng trên bảng `sandbox_attempts`:
```json
{
  "run_id": "sandbox-001",
  "attempt_id": "a1b2c3d4-0000-4000-8000-000000000001",
  "mode": "RA_OFF",
  "showtime_id": 101,
  "seat_id": 5,
  "read_delay_ms": 250,
  "use_read_barrier": true
}
```
*(Lưu ý: `use_read_barrier: true` chỉ được phép khi `mode == "RA_OFF"`; nếu truyền cùng `mode == "RA_ON"` phải trả `400 Bad Request` để tránh tự gây deadlock).*

`POST /internal/admin/shutdown` — yêu cầu Node ngừng nhận job mới, đợi CS đang chạy hoàn tất (tối đa timeout cấu hình) rồi tắt process gọn gàng để cả cụm reset sang `run_id` mới.

## 5.2. Schema Live Seat Map & Cluster Connectivity trên Monitor (`:8090`)

`GET /api/showtimes/{id}/live-seats?run_id=...` — ví dụ một phần tử ghế trong mảng `seats`:
```json
{
  "seat_id": 5,
  "label": "A05",
  "db_status": "AVAILABLE",
  "ra_overlay": {
    "held_by": {"node_id": 2, "request_ts": 3, "request_id": "..."},
    "wanted_by": [
      {"node_id": 4, "request_ts": 3, "request_id": "..."},
      {"node_id": 1, "request_ts": 5, "request_id": "..."}
    ]
  },
  "ticket": null
}
```
*(Khi đã bán trong PostgreSQL, `db_status = "SOLD"` và `ticket` chứa `ticket_id`, `booked_by_node`, `customer_name`, `created_at`.)*

`GET /api/cluster/connectivity` (và `POST /api/cluster/connectivity/check`):
```json
{
  "checked_at": "2026-01-01T10:00:05Z",
  "expected_run_id": "demo-001",
  "nodes": [
    {
      "node_id": 1, "url": "http://192.168.1.101:8080",
      "monitor_reachable": true, "rtt_ms": 4,
      "run_id": "demo-001", "run_id_match": true,
      "db_ready": true, "last_heartbeat_ms_ago": 420
    }
  ],
  "mesh_matrix": {
    "1": {"2": true, "3": true, "4": true}
  },
  "mesh_ok_links": 12,
  "mesh_total_links": 12
}
```

## 5.3. Schema Điều khiển Demo 2 tầng (Monitor Reset & Node Tự gây sự cố)

`POST /api/demo/reset` (trên Monitor `:8090` → fan-out `POST /internal/demo/reset` tới 4 Node):
```json
{
  "new_run_id": "demo-002",
  "fault_mode": "FD_LEASE",
  "suspect_timeout_ms": 3000,
  "lease_ttl_ms": 5000,
  "artificial_delay_ms": 250,
  "cs_mode": "AUTO",
  "cs_hold_ms": 0,
  "clear_showtime_id": 101
}
```
- Mỗi Node nhận `POST /internal/demo/reset` (xác thực `INTERNAL_TOKEN`): hủy các fault giả lập đang bật, đặt lại `run_id = new_run_id`, `fault_mode`, `clock = 0`, `epoch = 1`, `active_members = [1,2,3,4]`, `is_synced = true`, áp dụng `cs_mode`/`cs_hold_ms`/`lease_ttl_ms`, xóa sạch `EngineState` / `DecisionCache` / `JobStore` in-memory và phát event `DEMO_SESSION_RESET`.

`POST /api/demo/cs-config` (trên Monitor `:8090` → fan-out `POST /internal/demo/cs-config`) và `POST /api/node/cs/config` / `POST /api/node/cs/release` (cục bộ trên từng Node `:8080`, chỉ mở khi `DEMO_FAULT_CONTROLS=true`):
```json
{
  "target_node_id": null,
  "cs_mode": "MANUAL_HOLD",
  "cs_hold_ms": 0,
  "lease_ttl_ms": 5000
}
```
- **`cs_mode = "AUTO"`:** Node giữ CS thêm đúng `cs_hold_ms` (mặc định `0` = tốc độ thực tế ghi PG tức thì ~5–30ms; người dùng có thể tự nhập bất kỳ giá trị nào, vd `2000ms`, `5000ms`, để dễ quan sát trạng thái `HELD` trên đồ thị).
- **`cs_mode = "MANUAL_HOLD"`:** sau khi giành đủ `REPLY` và vào `HELD`, Node tạm giữ CS cho tới khi người dùng bấm **`Commit & Thoát CS`** (`POST /api/node/cs/release`), hoặc tự động bị thu hồi khi hết `lease_ttl_ms` ở chế độ `FD_LEASE` (nếu `STRICT_RA` thì giữ vô hạn cho đến khi thả tay hoặc Reset). Giúp demo Kịch bản B (sập máy khi `HELD`) và kiểm chứng `DEFER` thoải mái mà không lo hụt thời gian.

`POST /api/node/fault` (trên từng Node `:8080`, chỉ mở khi `DEMO_FAULT_CONTROLS=true`, gọi từ chính giao diện Booking Client của máy đó):
```json
{
  "fault": "DEAD",
  "delay_ms": 0,
  "drop_rate": 0.0,
  "blocked_peers": [],
  "trigger_rejoin": false
}
```
- Các giá trị `fault`:
  - `"DEAD"`: middleware chặn toàn bộ `/internal/ra/*` & `/internal/fd/*`, ngừng gửi `HEARTBEAT`, xóa `deferred_queue` trong RAM (mô phỏng crash thật tại đúng trạng thái hiện tại `RELEASED` / `WANTED` / `HELD`).
  - `"LAG_TIMEOUT"`: trễ gói gửi/nhận theo `delay_ms` (vd `4000ms` > `T_suspect` để tạo False Positive Lag).
  - `"PACKET_LOSS"`: drop ngẫu nhiên theo `drop_rate` (vd `0.3`).
  - `"PARTITION"`: chặn giao tiếp hai chiều với các peer trong `blocked_peers` (vd `[1,2,3]` đối với Node 4 ở Partition `3–1`, hoặc `[3,4]` ở Partition `2–2`).
  - `"NONE"` kèm `"trigger_rejoin": true`: tắt sự cố cục bộ; ở chế độ `FD_LEASE` tự động chạy quy trình **Dynamic Re-join 4 bước** (`is_synced = false` → gửi `JOIN(k)` → các Node sống + Monitor ghi log & cập nhật lại mẫu số `REPLY` cần theo `len(active_nodes) - 1`); ở chế độ `STRICT_RA` trả cảnh báo `409 REJOIN_NOT_ALLOWED_IN_STRICT_RA` nếu trước đó máy đã `DEAD` mất state.

## 6. Lỗi và versioning

400 invalid input; 401/403 internal unauthorized; 404 không tìm thấy; 409 idempotency conflict hoặc run_id sai; 429 quá nhiều job; 503 DB/node not ready. SEAT_TAKEN là trạng thái kết quả nghiệp vụ của job, không biến thành HTTP 500. Log error code thay vì mật khẩu. Contract tests đọc cùng fixtures JSON ở cả frontend/backend.

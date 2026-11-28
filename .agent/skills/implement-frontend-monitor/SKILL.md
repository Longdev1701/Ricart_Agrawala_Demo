---
name: implement-frontend-monitor
description: >-
  Use this skill when building or updating the React/TypeScript/Vite Booking Client UI (laptops 1-4),
  the Rust Monitor collector/WebSocket service (laptop 5), the Monitor Dashboard UI, topology
  visualization, causal happens-before mutual exclusion verifier, or metrics export.
---

# Triển khai Booking UI & Monitor Service/Dashboard

## Tài liệu tham chiếu gốc

- [05-api-giao-thuc.md](../../references/05-api-giao-thuc.md) — API Node/Monitor, Event schema, WebSocket `/ws/events`.
- [07-giao-dien-booking.md](../../references/07-giao-dien-booking.md) — Sitemap, wireframe, component, UX trạng thái Booking Client.
- [08-monitor-dashboard.md](../../references/08-monitor-dashboard.md) — Bố cục Dashboard, collector, kiểm chứng happens-before, chỉ số đo.

## Phần A: Booking Client (`frontend/booking/`)

1. **Khởi tạo:** React + TypeScript + Vite (+ Tailwind CSS). Dùng static assets local (poster phim để local, không tải ảnh/font từ Internet lúc demo). Thiết kế đọc tốt ở màn hình `1366×768`.
2. **Sitemap:**
   - `/` (danh sách phim) → `/movies/:id` (suất chiếu) → `/showtimes/:id/seats` (sơ đồ ghế + đặt vé + Local Node Panel) → kết quả vé / `/my-requests/:id`.
3. **Các component bắt buộc:**
   - `Header` (Node ID động theo kết nối LAN/cấu hình, badge chế độ `⚡ TẮT RA (HB OFF)` / `📘 RA THƯỜNG (HB OFF)` / `🛡️ FD_LEASE (HB ON)`, nút **`🔗 Kết nối Monitor`** / **`🟢 LAN Monitor`** mở hộp thoại chọn `Node 1..4` + nhập IP Laptop 5 để tự ghép cụm LAN không cần `.env`), `MovieCard`, `ShowtimeSelector`.
   - `SeatMap` (lưới `A01`–`E08`, kết hợp màu + nhãn/icon; ghế chọn màu vàng chỉ là lựa chọn cục bộ, chưa giữ ghế).
   - `BookingSummary` (ghế chọn, tên khách, giá từ API, nút xác nhận — vô hiệu hóa khi đang pending).
   - `BookingProgress` (hiển thị `QUEUED`, `WAITING` kèm `replies_received / replies_expected` tự cập nhật động theo `len(active_nodes) - 1`, **3 chip trạng thái nhận `REPLY` từ từng trong 3 peer còn lại** gồm cả trạng thái `(loại)` ở Epoch mới, `pending_peers`, `BLOCKED`, `PARTITION_BLOCKED`, `SYNCING`, `PROCESSING`, `SUCCESS`, `SEAT_TAKEN`, `FAILED`).
   - `LocalRaLog` (khung log cục bộ cuộn nội bộ ngay trên màn hình Booking Client hiển thị chi tiết từng dòng gửi `REQUEST`, nhận `REPLY` từ 3 peer còn lại, `DEFER`, `ENTER_CS`, `EXIT_CS`, và log chịu lỗi/tái gia nhập `FD_SUSPECT`/`EPOCH_CHG`/`JOIN_SENT`/`JOIN_ACK`/`SYNCED` — vẫn giữ tổng trang vừa khít `100vh` không cuộn trang).
   - `LocalFaultControls` (dải nút gọn ngay trên thanh đáy `LocalNodePanel`, chỉ hiện khi `DEMO_FAULT_CONTROLS=true`: `🟢 Bình thường`, `💀 Giả lập DEAD`, `🐢 Lag / Timeout`, `✂️ Tách mạng`, `🔄 Tắt lỗi & Tái gia nhập` gọi `POST /api/node/fault` của chính máy đó).
   - `LocalNodePanel` (IP, Lamport Clock, `request_ts`, trạng thái RA của đúng resource, peer health `N1..N4`, danh sách deferred).
   - `TicketResult` (mã vé, phim, ghế, giờ, giá; refresh seat map khi `SUCCESS`).
4. **Hành vi mạng & UX:**
   - Sinh `client_request_id` (UUID) một lần cho mỗi lượt đặt để đảm bảo idempotency; lưu `request_id` đang chờ vào `localStorage` để khôi phục sau F5.
   - Poll job status mỗi `300–500ms` khi pending; poll sơ đồ ghế mỗi `2–3s`; dừng poll khi unmount.
   - Không hiển thị nút hủy RA nếu backend chưa triển khai hủy an toàn; nếu mất kết nối tới chính Node của mình, hiển thị lỗi kết nối UI chứ không suy đoán job thất bại.

## Phần B: Monitor Service (`crates/monitor`)

1. `collector.rs`:
   - Endpoint `POST /internal/events` nhận 1 event hoặc batch, kiểm tra `INTERNAL_TOKEN`, dedup theo `event_id`, gán `ingest_seq` tăng dần, lưu JSONL nguyên tử dưới `log_file_lock` theo `run_id`.
   - Theo dõi `HEARTBEAT` (**tắt mặc định ở `STRICT_RA`/`RA_OFF`**, chỉ chạy ở `FD_LEASE`, 1s/lần; sau `3–5s` không thấy đánh dấu `suspected offline`, **không** tự đổi trạng thái `HELD` thành `RELEASED`).
   - Kiểm tra tính liên tục của `node_seq` từng Node để phát hiện gap/mất event.
2. `projection.rs`:
   - Dựng snapshot quan sát (Node status, active resource requests, ưu tiên quan sát, kết quả booking).
   - **Kiểm chứng loại trừ tương hỗ nhân quả (thuật toán DAG happens-before):**
     - Không dựa vào thứ tự đến Monitor hoặc đồng hồ vật lý (`local_time`) giữa các laptop.
     - Dựng DAG với đỉnh `(node_id, node_seq)` và **3 loại cạnh có hướng**: (1) cạnh cục bộ `(n, s) -> (n, s+1)`, (2) `REQUEST_SENT(msg_id) -> REQUEST_RECEIVED(msg_id)`, (3) `REPLY_SENT(msg_id) -> REPLY_RECEIVED(msg_id)` (bắt đủ cả chuỗi gián tiếp `EXIT_CS(N1) -> ... -> REQUEST_RECEIVED(N1) -> REPLY_SENT(N1) -> REPLY_RECEIVED(N2) -> ENTER_CS(N2)` khi không có defer).
     - Chạy BFS/DFS reachability cho mọi cặp CS `(A, B)` cùng resource để kiểm tra tồn tại đường đi `EXIT_CS(A) ~> ENTER_CS(B)` hoặc `EXIT_CS(B) ~> ENTER_CS(A)`.
     - Trả trạng thái rõ ràng: `OBSERVING` (đang chạy), `PASS` (trace đủ không gap `node_seq`, không `TELEMETRY_DROPPED`, mọi cặp CS cùng resource đều tuần tự hóa), `INCONCLUSIVE` (thiếu event / gap `node_seq` / không đủ bằng chứng), `FAIL` (phát hiện vi phạm xác định).
3. `metrics.rs`: tính `wait_ms` (`mono_ms(ENTER_CS) - mono_ms(REQUEST_CREATED)`) và `cs_ms` (`mono_ms(EXIT_CS) - mono_ms(ENTER_CS)`) từ trường `mono_ms` trên **cùng Node** (không trừ `local_time`), số thông điệp RA logic duy nhất (tách `REQUEST`/`REPLY`), số retry, `p50`/`p95`, hỗ trợ export JSONL/CSV.
4. `ws.rs`, `storage_api.rs`, `connectivity.rs` & `demo_control.rs`:
   - WebSocket `/ws/events` gửi snapshot ban đầu + delta (xử lý `RecvError::Lagged` bằng `continue` để không bao giờ đứng im khi tab lag; đẩy ngay thay đổi `Live Seat Map` khi `storage_api` commit); client reconnect đồng bộ lại bằng `GET /api/snapshot` + watermark `ingest_seq`.
   - **Storage Gateway (`storage_api.rs`, nối nội bộ PG `127.0.0.1`, `max_connections = 15`):** phục vụ `/internal/storage/{movies,showtimes,seats,bookings,sandbox-book}` cho 4 Node (stateless, tuyệt đối không cấp quyền CS hay đặt khóa hàng đợi) và `GET /api/showtimes/{id}/live-seats?run_id=...` cho Dashboard Laptop 5.
   - **Cluster Discovery & Connectivity (`GET /api/cluster/info`, `POST /internal/cluster/register`, `GET /api/cluster/connectivity`, `POST /api/cluster/connectivity/check`):** tự dò IP LAN của Laptop 5, nhận đăng ký động từ Laptop 1–4 (tự đọc IP LAN từ `ConnectInfo<SocketAddr>`) và đẩy `POST /internal/cluster/sync-peers` tới các Node còn lại; gọi song song `GET /health` tới 4 Node (đo RTT HTTP, khớp `run_id`, `storage_reachable`) + check PG nội bộ và tổng hợp `peer_health` thành ma trận full-mesh `4×4` (12 hướng).
   - **Demo Mode & Cluster Reset (`POST /api/demo/reset`):** khởi tạo `RunProjection` mới **trước** khi fan-out `POST /internal/demo/reset` tới 4 Node (giữ nguyên 4 sự kiện `DEMO_SESSION_RESET`), chọn 3 chế độ thống nhất (`RA_OFF` / `STRICT_RA` / `FD_LEASE`) + tham số (`suspect_timeout_ms`, `lease_ttl_ms`, `artificial_delay_ms`, `cs_hold_ms`) + chạy `TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;` khi idle. Thêm `POST /internal/monitor/ingest-toggle` để test `TC11`.

## Phần C: Monitor Dashboard (`frontend/monitor/`)

1. **Panel chính (bố cục Bento 3 cột gọn đúng `100vh` không cuộn trang):** Topbar kèm nút copy **`📡 IP: <IP_LAN>:8090`**, Summary bar (Online `4/4`/Epoch, REQUEST, REPLY, PG `127.0.0.1`, SOLD/REJ, DAG Mutex), **Demo Control Bar** (chuyển `⚡ Tắt RA` ↔ `📘 RA Thường` [mặc định `HB: OFF`] ↔ `🛡️ RA + FD/Lease` [tự bật `💓 HB: ON`], chỉnh `⚙️ CS & Lease` & nút **"🔄 Reset cụm"**), **Live Seat Map** (sơ đồ ghế `A01–E08` đổi màu realtime: `Trống` → `WANTED` → `HELD` → `SOLD` / `⚠ TRÙNG!`), **Cluster Connectivity Matrix** (bảng kiểm tra 3 lớp `Monitor ↔ 4 Node` hiển thị `CHỜ`/`ALIVE`, `Storage :8090 OK`, ma trận full-mesh `4×4` 12 hướng + nút **"Check"** + nút đối chứng hợp nhất **"🔥 Bắn 4 máy cùng lúc"**), Network Topology (full mesh 4 Node + tia gói `REQ`/`REP`/`DB WRITE` realtime), Node Details table, Live Event Log (cuộn nội bộ, nút `HB: OFF` / `💓 HB: ON`), Export CSV/JSONL.
2. **Quy ước màu nhất quán:** Xám = `RELEASED`, Vàng = `WANTED`, Xanh lá = `HELD`, Đỏ = offline/lỗi, Xanh dương = `REQUEST`, Tím = `REPLY`.

## Kiểm chứng hoàn thành

1. Build static sạch ở cả hai frontend:
   ```powershell
   cd frontend/booking; npm ci; npm run build
   cd ../monitor; npm ci; npm run build
   ```
2. Xác minh 4 Booking UI hiện đúng Node ID khác nhau, cập nhật ghế `SOLD` sau commit, và không dùng tài nguyên Internet.
3. Xác minh Monitor nhận event đảo thứ tự không báo `FAIL` sai; khi tắt rồi bật lại Monitor, Node vẫn đặt vé bình thường và Dashboard đánh dấu rõ khoảng log bị thiếu (`INCONCLUSIVE`).

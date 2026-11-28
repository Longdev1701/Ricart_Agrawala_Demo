---
name: deploy-lan-cluster
description: >-
  Use this skill when setting up, configuring, launching, troubleshooting, or safely resetting
  the 5-laptop LAN deployment (4 Rust Booking Nodes + 1 Monitor/PostgreSQL laptop on Windows),
  including IP checks, Windows Firewall rules, internal PostgreSQL, and .env configuration.
---

# Triển khai cụm 5 laptop trên mạng LAN (Windows: 4 Node + 1 Monitor)

## Tài liệu tham chiếu gốc

- [09-trien-khai-lan.md](../../references/09-trien-khai-lan.md) — Cài đặt, IP, firewall, PostgreSQL, `.env`, khởi động, troubleshooting.
- [02-kien-truc.md](../../references/02-kien-truc.md) — Topology và trách nhiệm 5 laptop.

## Quy trình triển khai từng bước

### Bước 1: Kiểm tra môi trường, Dev Localhost 4 Node & Build chung 1 commit
1. Kiểm tra trên máy build/chạy: `rustc --version`, `cargo --version`, `node --version`, `npm --version`, `psql --version` (laptop 5). Đảm bảo cùng một commit Git và lockfile.
2. **Chế độ dev 1 máy (Tuần 1–3):** dùng `docker-compose.yml` (hoặc PG native `127.0.0.1:5432`) và script `scripts/run-local-cluster.ps1` chạy 4 Node (`127.0.0.1:8081..8084`) + Monitor (`127.0.0.1:8090`) trước khi ghép LAN 5 máy.
3. Build sẵn toàn bộ binary release và static UI trước buổi chạy:
   ```powershell
   cargo build --release --workspace
   # Chạy trong frontend/booking và frontend/monitor
   npm ci
   npm run build
   ```

### Bước 2: Chuẩn bị mạng nội bộ (kèm dự phòng Hotspot) & kiểm tra kết nối
1. Đưa cả 5 laptop vào cùng router/switch LAN hoặc Wi-Fi (tránh Guest Wi-Fi, AP isolation, tắt VPN xung đột route). **Bắt buộc chuẩn bị sẵn 1 router Wi-Fi riêng hoặc điện thoại phát Hotspot nội bộ (không cần Internet)** đã test trước để dự phòng khi mạng trường chặn port.
2. Chạy `ipconfig` trên từng máy để ghi IPv4 thực tế (minh họa: `.101`–`.104` cho Node 1–4, `.105` cho Laptop 5). Không tự gán IP tĩnh nếu có nguy cơ trùng. Dùng file danh sách IP + `scripts/gen-env.ps1` để sinh nhanh 5 file `.env` tránh gõ tay sai sót.
3. Mở Windows Firewall (PowerShell Administrator, chỉ trên profile `Private` và `LocalSubnet`, **chỉ cần mở đúng 2 cổng `8080` và `8090` — KHÔNG mở cổng `5432` của PostgreSQL!**):
   ```powershell
   # Cả 5 máy (cho ping kiểm tra)
   New-NetFirewallRule -DisplayName 'Cinema Demo ICMP' -Direction Inbound -Protocol ICMPv4 -IcmpType 8 -RemoteAddress LocalSubnet -Profile Private -Action Allow
   # Laptop 1-4 (chỉ mở 8080)
   New-NetFirewallRule -DisplayName 'Cinema Node 8080' -Direction Inbound -Protocol TCP -LocalPort 8080 -RemoteAddress LocalSubnet -Profile Private -Action Allow
   # Laptop 5 (chỉ mở 8090 — đóng kín cổng 5432!)
   New-NetFirewallRule -DisplayName 'Cinema Monitor 8090' -Direction Inbound -Protocol TCP -LocalPort 8090 -RemoteAddress LocalSubnet -Profile Private -Action Allow
   ```
4. Kiểm tra đủ 20 hướng ping và kiểm tra TCP port bằng `Test-NetConnection <IP> -Port <8080|8090>` (ICMP OK không đồng nghĩa TCP OK). Đảm bảo mạng Wi-Fi/LAN trên Windows đang để chế độ **Private network**.

### Bước 3: Cấu hình PostgreSQL nội bộ trên Laptop 5 (KHÔNG mở cổng `5432` ra LAN)
Dùng chung 1 bộ SQL trong `migrations/` cho cả 2 lựa chọn; chỉ duy nhất service `monitor` trên Laptop 5 nối nội bộ tới `127.0.0.1` (**không cần sửa `postgresql.conf` hay `pg_hba.conf`**):
- **Lựa chọn A — Docker (`docker-compose.yml`, tiện chuyển máy):** tải sẵn image `postgres:16-alpine` để chạy offline; bind nội bộ `127.0.0.1:${PG_HOST_PORT:-5433}:5432`, mount sẵn `migrations/` vào `/docker-entrypoint-initdb.d/`, chạy `docker compose up -d`.
- **Lựa chọn B — PostgreSQL cài trực tiếp trên Windows (nhẹ RAM, Postgres 15/16/17/18):** chạy `scripts/init-db.ps1` (tự dò `psql.exe` trong `C:\Program Files\PostgreSQL\*\bin\`, tạo database `cinema` trên `127.0.0.1:5432` và nạp `migrations/`).

### Bước 4: Kết nối cụm 5 máy (Zero-Config trên Web khuyên dùng hoặc `.env` tĩnh tùy chọn)
- **Cách 1 (Khuyên dùng — không cần tạo `.env`, không cần `ipconfig` trên Laptop 1–4):**
  1. Laptop 5 chạy `cargo run -p monitor --release` → mở `http://localhost:8090`, trên thanh trên cùng tự hiển thị nút copy **`📡 IP: 192.168.x.x:8090`**.
  2. Laptop 1–4 mỗi máy chạy `cargo run -p node --release` (mặc định `0.0.0.0:8080`, chế độ `STRICT_RA` tắt Heartbeat) → mở `http://localhost:8080`, hộp thoại **🔗 Kết nối máy này vào cụm 5 Laptop LAN** tự bật → chọn **`Node 1..4`** và nhập đúng 1 IP của Laptop 5 → bấm **Kết nối**. Laptop 5 tự nhận IP LAN của từng máy (`ConnectInfo<SocketAddr>`) và đẩy danh bạ `peers` (`/internal/cluster/sync-peers`) xuống 4 máy để tự ghép Full-Mesh `12/12 ✓`.
- **Cách 2 (Tùy chọn — `.env` tĩnh bằng `scripts/gen-env.ps1`):**
  - Trên Laptop 1–4 (**không cần `DATABASE_URL` hay mật khẩu DB**), tạo `.env` (đổi `NODE_ID` và loại chính mình khỏi `PEERS`, dùng chung `RUN_ID` và `INTERNAL_TOKEN`):
  ```dotenv
  NODE_ID=1
  BIND_ADDR=0.0.0.0:8080
  RUN_ID=demo-001
  PEERS=2@<IP2>:8080,3@<IP3>:8080,4@<IP4>:8080
  MONITOR_URL=http://<IP5>:8090
  INTERNAL_TOKEN=<SHARED_LAB_SECRET>
  FAULT_MODE=STRICT_RA
  SUSPECT_TIMEOUT_MS=3000
  LEASE_TTL_MS=5000
  DEMO_FAULT_CONTROLS=true
  TEST_MODE=false
  RUST_LOG=info
  ```
- Trên Laptop 5 (duy nhất máy này có `DATABASE_URL` trỏ `127.0.0.1:5432` hoặc `:5433`), cấu hình `BIND_ADDR=0.0.0.0:8090`, cùng `RUN_ID`, `PEERS` (1–4) và `INTERNAL_TOKEN`.

### Bước 5: Thứ tự khởi động & Xác minh Readiness
1. PostgreSQL (Laptop 5) → Migration & Seed → `cargo run -p monitor --release` (Laptop 5) → `cargo run -p node --release` (Laptop 1–4).
2. Gọi `GET /health` trên Monitor và cả 4 Node (12 hướng Node→Peer): xác nhận cùng `run_id`, mỗi Node thấy đủ 3 peer và kết nối được DB trước khi nhận booking.
3. Mở Booking UI (`http://localhost:8080` trên Laptop 1–4) và Monitor Dashboard (`http://localhost:8090` trên Laptop 5).

### Bước 6: Quy trình Reset phiên an toàn
1. **Reset nhanh giữa các màn demo (`< 1s`):** Bấm **"🔄 Reset 4 máy"** (`POST /api/demo/reset` trên Laptop 5) để đổi `run_id`/`fault_mode` cho 4 Node và chạy `TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;` (`< 50ms`, giữ nguyên 4 bảng danh mục `movies/rooms/seats/showtimes` & ID `101`/`A05`).
2. **Reset sau crash process thật:** Gọi `POST /internal/admin/shutdown` (kèm `INTERNAL_TOKEN`) hoặc dừng toàn bộ 4 Node, xác minh trên PostgreSQL (`pg_stat_activity`) không còn transaction cũ. **Không** cho một Node mất state tự chạy lại vào `run_id` đang hoạt động (ở `STRICT_RA`).
3. Tăng `RUN_ID` mới (vd `demo-002`), chạy `scripts/reset-db.ps1` khi cả cụm idle rồi khởi động lại đồng loạt (dùng `scripts/check-lan-health.ps1` xác minh readiness trước khi đặt vé).
4. Sau demo, dọn các Windows Firewall rule đã tạo nếu không sử dụng nữa.

## Xử lý sự cố nhanh

- **Ping timeout:** kiểm tra subnet, AP isolation, VPN, rule ICMP.
- **Ping OK nhưng HTTP fail:** kiểm tra `BIND_ADDR=0.0.0.0`, process đang chạy, rule TCP 8080/8090.
- **DB refused / auth fail:** kiểm tra `listen_addresses`, `pg_hba.conf`, port 5432, role/mật khẩu.
- **Kẹt ở `2/3 REPLY`:** kiểm tra peer có offline không, có đang defer hợp lệ không, hoặc mismatch `RUN_ID`/`INTERNAL_TOKEN`.
- **Monitor thiếu Node:** kiểm tra `MONITOR_URL`, heartbeat, telemetry queue (không mặc định là lỗi RA).

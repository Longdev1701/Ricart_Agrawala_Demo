# 09 — Triển khai 5 laptop trên mạng LAN (4 Node + 1 Monitor)

## 1. Chuẩn bị & Chế độ phát triển 1 máy (Localhost Multi-Port)

Cài Rust stable + Cargo, Git; Node.js phiên bản LTS tương thích Vite, npm; PostgreSQL trên máy 5 (hoặc Docker Desktop khi dev cục bộ). Windows có thể cần Visual Studio Build Tools phù hợp toolchain Rust. Kiểm tra `rustc --version`, `cargo --version`, `node --version`, `npm --version`, `psql --version`. Chốt lockfile và một commit chung. Build sẵn binary/UI và dữ liệu offline trước ngày demo.

**Chế độ Dev/Test 4 Node trên 1 laptop (bắt buộc chuẩn hóa cho Tuần 1–3):**
Để các thành viên dev và chạy tích hợp độc lập mà không cần 5 máy vật lý ngồi cạnh nhau, chuẩn hóa cấu hình multi-port trên `127.0.0.1` + `docker-compose.yml` bật sẵn PostgreSQL (`:5432` hoặc `:5433`):

| Thành phần | Địa chỉ Localhost | Ghi chú |
|---|---|---|
| PostgreSQL (Native / Docker) | `127.0.0.1:5432` / `:5433` | Dùng chung nội bộ cho Laptop 5 |
| Monitor | `127.0.0.1:8090` | Thu thập event + Storage Gateway + Dashboard |
| Node 1..Node 4 | `127.0.0.1:8081` .. `127.0.0.1:8084` | Mỗi Node dùng 1 file `.env.local.n1..n4` và script `scripts/run-local-cluster.ps1` |

## 2. Mạng nội bộ & Dự phòng phòng bảo vệ

Cả 5 máy cùng router Wi-Fi/LAN; tránh guest network, AP isolation, VPN xung đột route. **Phương án dự phòng bắt buộc:** chuẩn bị sẵn 1 router Wi-Fi riêng (hoặc 1 điện thoại phát Hotspot nội bộ không cần Internet) đã thử kết nối trước cả 5 máy để tránh trường hợp Wi-Fi trường bật AP isolation hoặc chặn port `8080/8090`. Dùng `ipconfig` (Windows) để ghi IPv4 thật, có thể cấu hình DHCP reservation nếu được phép. IP minh họa: .101–.104 cho Node 1–4, .105 cho Monitor/DB. Không tự đặt IP tĩnh nếu có nguy cơ trùng IP.

```powershell
ipconfig
ping 192.168.1.102
Test-NetConnection 192.168.1.102 -Port 8080
Test-NetConnection 192.168.1.105 -Port 8090
```

Ping đủ 20 hướng giữa 5 máy; kiểm tra HTTP Node→3 peer (12 hướng cổng `8080`) và 4 Node→Laptop 5 (cổng `8090`). **Không cần kiểm tra hay mở cổng `5432` ra LAN** vì PostgreSQL chỉ chạy nội bộ trên Laptop 5. ICMP thành công không đảm bảo TCP thành công. Sau khi service chạy, gọi `/health` bằng trình duyệt hoặc `Invoke-RestMethod`.

## 3. Firewall Windows (Chỉ cần mở đúng 2 cổng: `8080` & `8090`)

Chỉ trên mạng lab tin cậy, đặt profile **Private** (kiểm tra trong Windows Settings → Network & internet). Mở PowerShell Administrator:

```powershell
New-NetFirewallRule -DisplayName 'Cinema Demo ICMP' -Direction Inbound -Protocol ICMPv4 -IcmpType 8 -RemoteAddress LocalSubnet -Profile Private -Action Allow
# Laptop 1–4 (chỉ mở cổng 8080)
New-NetFirewallRule -DisplayName 'Cinema Node 8080' -Direction Inbound -Protocol TCP -LocalPort 8080 -RemoteAddress LocalSubnet -Profile Private -Action Allow
# Laptop 5 (chỉ mở cổng 8090 — KHÔNG mở cổng 5432 của PostgreSQL!)
New-NetFirewallRule -DisplayName 'Cinema Monitor 8090' -Direction Inbound -Protocol TCP -LocalPort 8090 -RemoteAddress LocalSubnet -Profile Private -Action Allow
```

Không tắt Firewall toàn bộ. Sau demo, xóa các rule do nhóm tạo nếu không dùng nữa. Nếu trường quản lý mạng/firewall, xin phép quản trị viên.

## 4. PostgreSQL nội bộ trên laptop 5 (KHÔNG mở cổng `5432` ra LAN)

Dùng chung 1 bộ SQL trong `migrations/` cho cả 2 phương án; chỉ duy nhất service `monitor` trên Laptop 5 kết nối nội bộ qua `127.0.0.1` (**không cần sửa `postgresql.conf`, không cần sửa `pg_hba.conf`, không cần mở Firewall `5432`**):

- **Phương án A — Docker (`docker-compose.yml`, tiện chuyển máy & tự động 100%):**
  - Bind nội bộ `127.0.0.1:${PG_HOST_PORT:-5433}:5432`, mount sẵn `migrations/` vào `/docker-entrypoint-initdb.d/`. Chỉ cần chạy `docker compose up -d` là tự tạo DB + bảng + dữ liệu seed. Tải sẵn image `postgres:16-alpine` trước ngày bảo vệ để chạy offline.
- **Phương án B — PostgreSQL cài trực tiếp trên Windows (nhẹ RAM, hỗ trợ Postgres 15/16/17/18):**
  - Chạy `scripts/init-db.ps1` (tự dò `psql.exe` trong `C:\Program Files\PostgreSQL\*\bin\`, tạo database `cinema` trên `127.0.0.1:5432` và nạp `migrations/`).

## 5. Kết nối cụm 5 Laptop (2 cách: Zero-Config trên Web khuyên dùng & `.env` tĩnh tùy chọn)

### Cách 1 (Khuyên dùng — Kết nối trực tiếp trên Web, KHÔNG cần tạo `.env` hay chạy `ipconfig` trên 4 máy Node)
Cả 5 laptop tải cùng 1 repository về, build sẵn frontend (`frontend/booking/dist`, `frontend/monitor/dist`) và chạy trực tiếp:
1. **Laptop 5 (Monitor + PostgreSQL nội bộ):**
   ```powershell
   cargo run -p monitor --release
   ```
   *(Tự bind `0.0.0.0:8090`, tự nối PG `127.0.0.1:5432`, mở `http://localhost:8090` sẽ thấy sẵn nút copy **`📡 IP: 192.168.x.x:8090`** ở góc trên bên trái.)*
2. **Laptop 1, 2, 3, 4 (4 Booking Nodes):**
   ```powershell
   cargo run -p node --release
   ```
   *(Tự bind `0.0.0.0:8080`, mặc định khởi động chế độ `STRICT_RA` với `HB: OFF`.)*
3. Mở trình duyệt `http://localhost:8080` trên từng Laptop 1–4 → hộp thoại **🔗 Kết nối máy này vào cụm 5 Laptop LAN** tự bật: chọn **`Node 1..4`** và gõ đúng **1 ô IP của Laptop 5** → bấm **Kết nối**. Laptop 5 tự nhận IP LAN thật của từng máy (`ConnectInfo<SocketAddr>`) và đẩy danh sách `peers` xuống cả 4 laptop để tự ghép **Full-Mesh `12/12 ✓`** P2P trên cổng `8080`!

### Cách 2 (Tùy chọn — Cấu hình cố định bằng file `.env`)
Mỗi máy cùng source, khác `.env` (hoặc sinh nhanh bằng `scripts/gen-env.ps1`). **4 Laptop đặt vé không cần `DATABASE_URL` hay mật khẩu DB!** Ví dụ Node 1:

```dotenv
NODE_ID=1
BIND_ADDR=0.0.0.0:8080
RUN_ID=demo-001
PEERS=2@192.168.1.102:8080,3@192.168.1.103:8080,4@192.168.1.104:8080
MONITOR_URL=http://192.168.1.105:8090
INTERNAL_TOKEN=REPLACE_WITH_SHARED_LAB_SECRET
FAULT_MODE=STRICT_RA
SUSPECT_TIMEOUT_MS=3000
LEASE_TTL_MS=5000
DEMO_FAULT_CONTROLS=true
TEST_MODE=false
RUST_LOG=info
```

Node 2–4 đổi `NODE_ID` và loại chính mình khỏi danh sách `PEERS`; thêm Node 1 nếu không phải Node 1. Các máy có cùng `RUN_ID` và `INTERNAL_TOKEN`. Không commit `.env` thật.

Ví dụ `.env` cho **Laptop 5 (Monitor + Storage Gateway)** — duy nhất máy này chứa `DATABASE_URL` trỏ vào `127.0.0.1`:
```dotenv
BIND_ADDR=0.0.0.0:8090
RUN_ID=demo-001
PEERS=1@192.168.1.101:8080,2@192.168.1.102:8080,3@192.168.1.103:8080,4@192.168.1.104:8080
DATABASE_URL=postgres://postgres:REPLACE_ME@127.0.0.1:5432/cinema
INTERNAL_TOKEN=REPLACE_WITH_SHARED_LAB_SECRET
DEMO_RESET_ENABLED=true
RUST_LOG=info
```
*(Nếu Laptop 5 dùng Docker cổng `5433`, chỉ cần đổi `5432` thành `5433` trong `DATABASE_URL`.)*

**Tự động hóa sinh `.env` & kiểm tra LAN (tránh gõ nhầm lúc demo):**
- Duy trì 1 file mẫu danh sách IP (`configs/cluster-ips.example.json`) và script `scripts/gen-env.ps1` để tự sinh đủ 5 file `.env` (`node1..node4`, `monitor`) chỉ trong vài giây nếu đổi router/IP DHCP.
- Dùng script `scripts/check-lan-health.ps1` để tự động kiểm tra đủ 20 hướng ping, TCP port (`8080`, `8090`) và `GET /health` của 4 Node + Monitor trước khi demo.

## 6. Build và khởi động

```powershell
cargo build --release --workspace
# trong frontend/booking và frontend/monitor, chạy riêng mỗi thư mục
npm ci
npm run build
# Sau khi cấu hình env theo loader đã viết
cargo run -p monitor --release  # laptop 5
cargo run -p node --release     # laptop 1–4
```

Khởi động DB → migration + seed → Monitor → 4 Node → mở UI. Booking UI `http://localhost:8080`; Monitor UI `http://localhost:8090`, nếu static được backend phục vụ theo thiết kế. Trước khi bấm đặt vé, xác minh `/health`, cùng run_id, mỗi Node biết 3 peer và DB kết nối được. Không cho job mới lúc chưa readiness.

## 7. Troubleshooting

| Lỗi | Kiểm tra |
|---|---|
| Ping timeout | subnet, firewall ICMP, AP isolation, VPN |
| Ping OK nhưng HTTP fail | bind 0.0.0.0, service chạy, TCP firewall |
| DB refused/auth fail | listen_addresses, pg_hba, port, password, role |
| Chờ 2/3 REPLY | peer offline, defer hợp lệ, request_id/run_id mismatch; xem log |
| Monitor thiếu Node | URL/port, heartbeat, telemetry queue; không coi là RA failure ngay |
| UI không cập nhật | polling, WebSocket, origin, build static |

## 8. Reset an toàn (Demo nhanh `< 1s` & Reset sau Crash)

- **Reset nhanh giữa các màn demo (`RA_OFF` ↔ `STRICT_RA` ↔ `FD_LEASE`):** Bấm **"🔄 Reset 4 máy"** (`POST /api/demo/reset` trên Laptop 5) để đồng loạt gọi `POST /internal/demo/reset` tới 4 Node (xóa RAM, đổi `run_id` & `fault_mode`) và khi 4 Node đã idle chạy 1 câu lệnh `TRUNCATE TABLE bookings, resource_fencing, sandbox_attempts;` (`< 50ms`, giữ nguyên 4 bảng danh mục `movies/rooms/seats/showtimes` & ID cố định `101`/`A05`). Không xóa DB hay chạy lại migration lúc bảo vệ.
- **Reset sau lỗi nặng / crash process thật:** Gọi `POST /internal/admin/shutdown` (kèm `INTERNAL_TOKEN`) hoặc dừng toàn bộ 4 Node, xác minh trên PostgreSQL (`pg_stat_activity`) không còn transaction cũ. Không chạy lại Node mất state vào `run_id` đang hoạt động (ở `STRICT_RA`). Tăng `run_id` mới, dọn ghế bằng `scripts/reset-db.ps1` rồi khởi động lại đồng loạt. Không reset database khi còn booking active.

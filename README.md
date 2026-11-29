# Distributed Cinema — Ricart–Agrawala (Rust + React + PostgreSQL)

Hệ thống đặt vé xem phim phân tán sử dụng thuật toán **Ricart–Agrawala (RA)** trên nền tảng **Rust** và **React/TypeScript**, triển khai thực tế trên **5 laptop cùng mạng LAN** (4 Booking Node + 1 Monitor/PostgreSQL):
- **Laptop 1–4 (Booking Nodes, `:8080`):** 4 Peer ngang hàng chạy full-mesh HTTP/JSON trực tiếp (12 hướng). **Không chứa `DATABASE_URL` / mật khẩu DB**, không kết nối trực tiếp cổng `5432`.
- **Laptop 5 (Monitor + Stateless Storage Gateway, `:8090` + PostgreSQL nội bộ `127.0.0.1`):** đóng kín cổng `5432` ra LAN, cung cấp Storage Gateway (`/internal/storage/*`) cho 4 Node gọi **sau khi đã tự giành quyền CS bằng RA**, danh bạ kết nối LAN tự động (`/internal/cluster/register`), đồng thời dựng `Live Seat Map`, `Cluster Connectivity Matrix 4×4`, `DAG Happens-Before Verifier` và bộ điều khiển Demo 2 tầng.
- **3 chế độ vận hành thống nhất (`FAULT_MODE`):**
  - **`📘 RA Thường (STRICT_RA)` — mặc định lúc khởi động (`HB: OFF`):** Ricart–Agrawala nguyên bản 1981 (cố định 4 Node, đòi `3/3 REPLY`, **tắt Heartbeat hoàn toàn**).
  - **`🛡️ RA + FD/Lease (FD_LEASE)` (`💓 HB: ON`):** **chỉ bật Heartbeat Failure Detector khi chọn chế độ này** + Majority Epoch (`≥ 3/4`) + CS Lease TTL (`5s`) + PostgreSQL Fencing Token + Dynamic Re-join 4 bước.
  - **`⚡ Tắt RA (RA_OFF)` (`HB: OFF`):** Sandbox đối chứng (`TC17`) gọi thẳng Storage Gateway để tái hiện Double Booking (`4/4` trùng ghế), chứng minh Laptop 5 chỉ lưu trữ thụ động, không khóa CS thay RA.

## Cấu trúc dự án

- `crates/shared/` — Wire DTO, `fencing_token`, cấu hình zero-config / `.env`, contract fixture tests.
- `crates/ra-core/` — Máy trạng thái Ricart–Agrawala thuần túy (không I/O), Lamport Clock, `DecisionCache`, `RA_OFF` vs `STRICT_RA` vs `FD_LEASE` (Epoch / Dynamic Re-join) + **In-Memory 4-Node Oracle**.
- `crates/node/` — Binary Booking Node (`:8080`): 2-layer concurrency, Outbox retry, `storage_client`, `failure_detector`, `fault_injector`, cấu hình CS nóng (`AUTO 0s–60s` & `MANUAL_HOLD`), kết nối cụm LAN ngay trên Web (`/api/cluster/connect`, `/internal/cluster/sync-peers`).
- `crates/monitor/` — Binary Laptop 5 (`:8090`): `storage_api` (PG loopback pool `max=15` + `resource_fencing`), `collector` (ghi JSONL an toàn theo `log_file_lock`), `projection` (DAG Happens-Before), `ws` (chống lag `RecvError::Lagged`), `metrics` (CSV/JSONL), `connectivity` (tự dò IP LAN + registry 4 Node), `demo_control`.
- `frontend/booking/` — React + TypeScript + Vite Booking Client (`100vh`, `☀️ Sáng / 🌙 Tối`, hộp thoại `🔗 Kết nối Monitor`).
- `frontend/monitor/` — React + TypeScript + Vite Monitor Dashboard (`100vh`, `☀️ Sáng / 🌙 Tối`, hiển thị nút copy `📡 IP: <LAN>:8090`).
- `migrations/` — `001_schema.sql`, `002_seed.sql` (idempotent, dùng chung cho PG 15–18 native & Docker).
- `scripts/` — `init-db.ps1`, `reset-db.ps1`, `gen-env.ps1`, `run-local-cluster.ps1`, `check-lan-health.ps1`.
- `docs/` — [ui-demo-preview.html](docs/ui-demo-preview.html), [flowcharts/](docs/flowcharts/), [demo-screenshots/](docs/demo-screenshots/).

---

## Triển khai 5 Laptop thật trên mạng LAN (Khuyên dùng — Kết nối ngay trên Web, không cần `.env`)

Cả **5 laptop** tải cùng 1 repository về (cùng Wi-Fi hoặc Hotspot điện thoại; lần đầu chạy nếu Windows hỏi Firewall thì bấm **Allow** cho mạng `Private`, **chỉ mở cổng `8080`/`8090`, đóng kín cổng `5432`**).

### Bước 1: Chuẩn bị Database trên Laptop 5 (chỉ làm 1 lần trên Laptop 5)
- **PostgreSQL cài trên Windows (`127.0.0.1:5432`):**
  ```powershell
  .\scripts\init-db.ps1
  ```
- **Hoặc Docker Compose (`127.0.0.1:5433`, tự chạy migration & seed):**
  ```powershell
  docker compose up -d
  # Khi dùng Docker Compose, đặt cổng 5433 cho Monitor trên Laptop 5:
  $env:DATABASE_URL = "postgres://cinema_app:cinema_local_dev@127.0.0.1:5433/cinema"
  ```

### Bước 2: Build Frontend (chạy trên máy mới tải về hoặc sau khi `git pull`)
```powershell
# Trên Laptop 1–4 (chỉ cần build booking)
cd frontend\booking; npm ci; npm run build; cd ..\..

# Trên Laptop 5 (build monitor)
cd frontend\monitor; npm ci; npm run build; cd ..\..
```

### Bước 3: Khởi động đúng 1 lệnh trên mỗi máy
*(Nếu PowerShell báo `cargo is not recognized`, chạy trước: `$env:PATH = "$env:USERPROFILE\.cargo\bin;$env:PATH"`.)*

- **Trên Laptop 5 (Monitor + Storage Gateway):**
  ```powershell
  cargo run -p monitor --release
  ```
  Mở `http://localhost:8090` → thanh trên cùng tự hiển thị nút copy **`📡 IP: 192.168.x.x:8090`**.
- **Trên Laptop 1, 2, 3, 4 (4 Booking Nodes):**
  ```powershell
  cargo run -p node --release
  ```
  Mở `http://localhost:8080` trên từng laptop → hộp thoại **🔗 Kết nối máy này vào cụm 5 Laptop LAN** tự mở:
  1. Gõ **IP của Laptop 5** (ví dụ `192.168.1.105` hoặc `192.168.1.105:8090`) → bấm **`🔍 Kiểm tra`** để thấy rõ slot nào **`🟢 Trống`** / **`🔒 Đã dùng (Tên máy + IP)`** (Monitor chặn chọn trùng slot đang online).
  2. Chọn vai trò **`Node 1`** / **`Node 2`** / **`Node 3`** / **`Node 4`** đang trống và nhập **Tên định danh máy / người dùng** (vd `Laptop Minh`).
  3. Bấm **Kết nối** → Laptop 5 tự nhận IP LAN thật + tên định danh của từng máy (hiển thị trên Topology & bảng Kết nối) và đồng bộ danh sách peer xuống cả 4 laptop → ma trận **Full-Mesh `12/12 ✓`** sáng xanh và 4 máy tự ping + chạy Ricart–Agrawala P2P trực tiếp trên cổng `8080`!

### Bước 4: Cập nhật code mới trên các máy đã clone repo
Khi có bản cập nhật mới trên nhánh `main`, bấm **`Ctrl+C`** dừng tiến trình cũ trên từng máy rồi chạy:
- **Trên Laptop 1 – 4 (Booking Node):**
  ```powershell
  git pull origin main
  cd frontend\booking; npm run build; cd ..\..
  $env:PATH = "$env:USERPROFILE\.cargo\bin;$env:PATH"
  cargo run -p node --release
  ```
  *(Mở lại `http://localhost:8080` và bấm **`Ctrl+F5`** để nạp giao diện mới.)*
- **Trên Laptop 5 (Monitor):**
  ```powershell
  git pull origin main
  cd frontend\monitor; npm run build; cd ..\..
  $env:PATH = "$env:USERPROFILE\.cargo\bin;$env:PATH"
  cargo run -p monitor --release
  ```
  *(Mở lại `http://localhost:8090` và bấm **`Ctrl+F5`**.)*

### Mở Firewall nếu Monitor báo `FW/OFF` cho máy vừa kết nối
Nếu máy Node đã kết nối được tới Laptop 5 nhưng trên Monitor cột Health hiện **`FW/OFF`** (do Windows Firewall chặn chiều gọi vào cổng `8080`), mở **PowerShell quyền Administrator** trên đúng máy đó và chạy 1 lần:
```powershell
# Trên Laptop 1–4 (mở cổng 8080 chỉ cho mạng LAN Private)
New-NetFirewallRule -DisplayName 'Cinema Node 8080' -Direction Inbound -Protocol TCP -LocalPort 8080 -Profile Private -RemoteAddress LocalSubnet -Action Allow

# Trên Laptop 5 (chỉ mở cổng 8090 cho mạng LAN Private — giữ cổng 5432 đóng kín!)
New-NetFirewallRule -DisplayName 'Cinema Monitor 8090' -Direction Inbound -Protocol TCP -LocalPort 8090 -Profile Private -RemoteAddress LocalSubnet -Action Allow
```

> *(Tùy chọn nâng cao: nếu muốn cấu hình cố định bằng file `.env` tĩnh không cần bấm trên Web, vẫn có thể dùng `.\scripts\gen-env.ps1 -Ip1 ... -Ip5 ...`.)*

---

## Chạy nhanh cả 5 tiến trình trên 1 máy (Dev / Test cục bộ)

```powershell
# Tự build (nếu cần), khởi động Monitor (:8090) + 4 Booking Node (:8081..8084) bind 0.0.0.0
.\scripts\run-local-cluster.ps1 -Release -Rebuild
# Mở Monitor Dashboard: http://127.0.0.1:8090
# Mở 4 Booking Nodes:   http://127.0.0.1:8081 .. 8084 (hoặc http://<IP_LAN>:8081..8084 từ trình duyệt máy khác)
# Kiểm tra kết nối:     .\scripts\check-lan-health.ps1
# Chạy kiểm thử Rust:   cargo test --workspace
```

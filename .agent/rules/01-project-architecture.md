---
trigger: always_on
description: Kiến trúc tổng thể 5 laptop (4 Node + 1 Monitor), cấu trúc Cargo workspace, ranh giới phân tán, phạm vi MVP và quy tắc Git/bảo mật cho dự án Distributed Cinema.
---

# Kiến trúc hệ thống & Quy tắc cốt lõi — Distributed Cinema

## 1. Topology 5 laptop (LAN thật: 4 Booking Node + 1 Monitor/Storage)

- **Laptop 1–4 (Participants / Booking Nodes):** chạy cùng một binary `node` (port mặc định `8080`) + static Booking UI, kết nối full mesh HTTP/JSON trực tiếp giữa 4 Node (12 hướng). **Không kết nối trực tiếp tới cổng `5432` và không chứa `DATABASE_URL` / mật khẩu DB**; đọc/ghi dữ liệu phim & vé thông qua Storage Gateway (`/internal/storage/*`) trên Laptop 5 **sau khi đã tự giành quyền CS bằng RA**. Hỗ trợ 3 chế độ thống nhất qua `FAULT_MODE` (**mặc định khởi động `STRICT_RA` với Heartbeat tắt**):
  - `RA_OFF` (Sandbox đối chứng `TC17`): tắt RA hoàn toàn, không trao đổi `REQUEST`/`REPLY`/`HEARTBEAT`, gọi thẳng `sandbox-book` để tái hiện Double Booking.
  - `STRICT_RA` (**mặc định lúc khởi động**, RA nguyên bản 1981): thành viên cố định `Node 1..4`, đòi đủ `3/3 REPLY`, **không chạy Heartbeat FD (`HB: OFF`)**.
  - `FD_LEASE` (chế độ chịu lỗi mở rộng): **chỉ bật Heartbeat Failure Detector khi chuyển sang chế độ này (`💓 HB: ON`)** + **Timeout + Majority Epoch ($\ge 3/4$) + CS Lease (TTL) + Fencing Token** để xử lý Kịch bản A (sập `RELEASED`), B (sập `HELD`), C (sập `WANTED`) và D (Packet Loss / Partition 3–1).
- **Laptop 5 (Monitor + Storage Gateway + PostgreSQL nội bộ):** chạy binary `monitor` (port mặc định `8090`) + Dashboard UI và `PostgreSQL` nội bộ (`127.0.0.1:5432` hoặc Docker `127.0.0.1:5433` — **không mở cổng `5432` ra LAN**, không cần sửa `pg_hba.conf`). Tách rõ 2 module độc lập trong `monitor`:
  1. **`storage_api` (`/internal/storage/*`):** cổng đọc/ghi thụ động vào PostgreSQL cục bộ (`max_connections = 15`), cập nhật tức thì **Sơ đồ tình trạng vé realtime (`Live Seat Map`)** ngay khi commit.
  2. **`collector` + Dashboard (`/internal/events`, `/ws/events`, `/internal/cluster/register`):** thu thập telemetry (ghi JSONL nguyên tử qua `log_file_lock`), dựng DAG happens-before, Topology, **Bảng kiểm tra kết nối cụm 5 máy (`Connectivity Matrix` 4×4)**, danh bạ ghép cụm LAN tự động trên Web (Service Discovery nhẹ lúc kết nối ban đầu — không tham gia cấp quyền CS) và Demo Reset.
- **Không hard-code IP:** hỗ trợ cả **Zero-Config Web Connect** (5 laptop tải repo chạy `monitor`/`node` không cần `.env`, Laptop 1–4 chọn `Node 1..4` và nhập IP Laptop 5 trên giao diện Web để tự đăng ký & đồng bộ Full-Mesh `12/12`) lẫn cấu hình `.env` tĩnh (`NODE_ID`, `PEERS`, `RUN_ID`, `MONITOR_URL`, `INTERNAL_TOKEN`, và `DATABASE_URL` chỉ trên Laptop 5).

## 2. Ranh giới tính phân tán (Bắt buộc tuân thủ)

- **Tách bạch Control Plane (100% phân tán) vs Shared Resource Layer (Laptop 5):** chỉ 4 Node gửi/nhận `REQUEST`/`REPLY`/`HEARTBEAT`/`JOIN` trực tiếp trên cổng `8080`. Laptop 5 (`monitor` + `storage_api`) **tuyệt đối không** cấp quyền CS, **không** gửi `REPLY`, **không** xếp hàng đợi điều phối và **không** dùng khóa lock để thay thế RA.
- **Chứng minh bằng Sandbox (`TC17` vs `TC18`):** khi chọn `RA_OFF` (tắt RA), 4 Node gọi song song `POST /internal/storage/sandbox-book` lên Laptop 5 vẫn xảy ra **Double Booking** → bằng chứng khẳng định Laptop 5 chỉ là kho lưu trữ thụ động, không điều phối CS.
- **Telemetry bất đồng bộ, không chặn RA:** luồng `/internal/events` tách khỏi `storage_api` (có thể bật/tắt riêng bộ thu thập log để test `TC11`) nên mất thu thập telemetry không chặn luồng RA hay đặt vé.
- **PostgreSQL + Storage Gateway trên Laptop 5 là điểm lưu trữ tập trung (được chấp nhận và nêu rõ trong đồ án):** giữ `UNIQUE(showtime_id, seat_id)` + `resource_fencing` làm lớp bảo vệ cuối, nhưng **không được dùng** `SELECT FOR UPDATE`, advisory lock, Redis hay `SERIALIZABLE` để thay thế RA.
- **Trung thực kỹ thuật:** phân biệt rõ hành vi của **RA nguyên bản (`STRICT_RA`)** với phần mở rộng **Failure Detector + Majority Epoch + CS Lease + Fencing Token (`FD_LEASE`)**; với $N=4$ ($\text{quorum} = \lfloor 4/2 \rfloor + 1 = 3/4$), hệ thống chịu tối đa 1 Node sập hoặc phân mảnh `3–1`, **không tuyên bố** chịu lỗi 2 Node sập đồng thời hay chia mạng `2–2` (không đủ đa số $\ge 3/4$ theo CAP) hay database phân tán.

## 3. Cấu trúc thư mục & Stack công nghệ

```text
distributed-cinema/
├── Cargo.toml / Cargo.lock
├── crates/
│   ├── shared/src/{lib.rs,protocol.rs,models.rs,config.rs}
│   ├── ra-core/src/{lib.rs,clock.rs,state.rs,engine.rs,membership.rs}
│   ├── node/src/{main.rs,app.rs,booking.rs,storage_client.rs,transport.rs,telemetry.rs,handlers.rs,failure_detector.rs,fault_injector.rs}
│   └── monitor/src/{main.rs,collector.rs,projection.rs,ws.rs,metrics.rs,storage_api.rs,connectivity.rs,demo_control.rs}
├── frontend/booking/          # React + TypeScript + Vite + Tailwind CSS
├── frontend/monitor/          # React + TypeScript + Vite + Tailwind CSS
├── migrations/
├── configs/
├── scripts/
├── tests/
└── docs/
```

- **Backend Rust:** `tokio`, `axum`, `reqwest`, `serde`/`serde_json`, `sqlx`, `uuid`, `tracing`/`tracing-subscriber`, `thiserror`, `tower-http`.
- **`crates/ra-core` phải thuần túy:** không phụ thuộc PostgreSQL hay Axum để chạy unit test và in-memory multi-node oracle dễ dàng.
- **`crates/shared` là nguồn chân lý duy nhất cho wire schema:** duy trì contract fixture JSON dùng chung giữa backend và frontend.
- **Offline-ready lúc demo:** không phụ thuộc Internet (poster, assets, font để local; commit `Cargo.lock` và `package-lock.json`).

## 4. Phạm vi MVP & Mở rộng vs Ngoài phạm vi

- **Bắt buộc (P0 — Pha 1 & Pha 2):** 4 Node + 1 Monitor thật trên LAN (5 laptop); RA theo `(showtime_id, seat_id)` gồm **3 chế độ đối chứng thống nhất** (`RA_OFF` sandbox, `STRICT_RA` nguyên bản không Heartbeat & `FD_LEASE` với Timeout + Heartbeat FD + Majority Epoch `>=3/4` + CS Lease + PG Fencing Token + Dynamic Re-join 4 bước); PostgreSQL + Booking UI (`100vh`, `LocalRaLog`, `LocalFaultControls`); Monitor (`100vh`, `Live Seat Map` read-only DB, `Connectivity Matrix 4×4`, Demo Reset, causal DAG); `TC01–TC15` & `TC20–TC26`.
- **Nên có (P1 — Pha 3, chỉ làm sau Gate Tuần 3):** Sequence diagram từ log, replay/filter sự kiện, sandbox bật/tắt RA (`TC17–TC18`), đo `p50`/`p95` chi tiết.
- **Ngoài phạm vi (không tự ý thêm phức tạp):** thanh toán thật, đăng nhập/phân quyền phức tạp, sao chép DB đa máy (multi-master), chịu lỗi 2 Node sập cùng lúc hoặc chia mạng `2–2` (không đủ đa số `>=3/4` theo định lý CAP).

## 5. Bảo mật, Chất lượng mã nguồn & Git

- Dùng tên khách giả (`Guest N1`..`N4`), không lưu dữ liệu cá nhân thật.
- **Không bao giờ commit** `.env` thật, mật khẩu DB, `INTERNAL_TOKEN` thật, `target/`, `node_modules/`. Không log mật khẩu hay token; chỉ log error code.
- Nhánh phát triển: `main` luôn build được; dùng `feat/ra-core`, `feat/network`, `feat/booking`, `feat/ui`, `feat/monitor`, `test/lan`.
- Trước khi kết thúc mỗi thay đổi Rust, chạy kiểm tra:
  - `cargo fmt --all -- --check`
  - `cargo clippy --workspace --all-targets`
  - `cargo test --workspace`
  - `cargo build --release --workspace`

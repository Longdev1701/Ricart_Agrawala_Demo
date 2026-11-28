# 02 — Kiến trúc hệ thống 5 laptop (4 Node + 1 Monitor)

## 1. Topology

```mermaid
flowchart TB
    N1[Node 1 / Laptop 1] --- N2[Node 2 / Laptop 2]
    N1 --- N3[Node 3 / Laptop 3]
    N1 --- N4[Node 4 / Laptop 4]
    N2 --- N3
    N2 --- N4
    N3 --- N4
    N1 -. event / storage API .-> M[Monitor + Storage Gateway / Laptop 5 :8090]
    N2 -. event / storage API .-> M
    N3 -. event / storage API .-> M
    N4 -. event / storage API .-> M
    subgraph L5[Laptop 5]
      M ---|127.0.0.1:5432| DB[(PostgreSQL nội bộ)]
    end
```

Đường liền giữa N1–N4: liên lạc RA P2P full-mesh hai chiều trên cổng `8080` (12 hướng — Control Plane 100% phân tán). Đường đứt tới Laptop 5 (`:8090`): telemetry bất đồng bộ và Storage API đọc/ghi vé (chỉ gọi ghi sau khi Node đã tự giành quyền `HELD`). **PostgreSQL chỉ lắng nghe `127.0.0.1:5432` (hoặc Docker `127.0.0.1:5433`) ngay trong Laptop 5 — không mở cổng `5432` ra mạng LAN.** Router/switch chỉ chuyển gói tin.

| Laptop | IP minh họa | Dịch vụ & Cổng LAN |
|---|---|---|
| 1 | 192.168.1.101 | `node:8080`, booking UI (không chứa `DATABASE_URL`) |
| 2 | 192.168.1.102 | `node:8080`, booking UI (không chứa `DATABASE_URL`) |
| 3 | 192.168.1.103 | `node:8080`, booking UI (không chứa `DATABASE_URL`) |
| 4 | 192.168.1.104 | `node:8080`, booking UI (không chứa `DATABASE_URL`) |
| 5 | 192.168.1.105 | `monitor:8090` (Monitor + Storage Gateway + Dashboard), PostgreSQL nội bộ `127.0.0.1:5432/5433` |

## 2. Trách nhiệm thành phần

**Node (Laptop 1–4):** API nghiệp vụ, Lamport Clock toàn tiến trình, bản đồ trạng thái RA theo tài nguyên, bộ truyền HTTP outbox retry, `FailureDetector` (chỉ chạy Heartbeat + Majority Epoch + CS Lease + Dynamic Re-join khi bật `FD_LEASE`), `LocalFaultInjector` (chỉ mở khi `DEMO_FAULT_CONTROLS=true`), `LocalRaLog`, `storage_client` (gọi `/internal/storage/*` trên Laptop 5 để đọc phim/ghế và ghi vé **chỉ sau khi đã vào `HELD`**), và ghi telemetry bất đồng bộ. Mỗi Node vừa là server vừa là client của 3 peer.

**Laptop 5 (`monitor:8090` — tách 2 module độc lập):**
1. **`storage_api` (`/internal/storage/*`):** Cổng đọc/ghi thụ động (stateless) nối nội bộ tới PostgreSQL `127.0.0.1`, kiểm tra `resource_fencing` & `UNIQUE` trong transaction ngắn `READ COMMITTED`, tuyệt đối **không** xếp hàng đợi, **không** khóa lock điều phối, **không** cấp quyền CS.
2. **`collector` + Dashboard (`/internal/events`, `/ws/events`, `/internal/cluster/register`):** Nhận event, dedup, lưu JSONL nguyên tử (`log_file_lock`), dựng trạng thái quan sát & kiểm chứng DAG happens-before, cập nhật tức thì **Sơ đồ tình trạng vé realtime (`Live Seat Map`)**, tự dò IP LAN (`GET /api/cluster/info`) và nhận đăng ký IP động của 4 laptop lúc khởi động cụm (chỉ đóng vai trò danh bạ Service Discovery — tuyệt đối không cấp quyền CS), gọi `/health` dựng **Bảng kiểm tra kết nối 5 máy (`Connectivity Matrix 4×4`)**, và hỗ trợ `POST /api/demo/reset` đổi chế độ (`RA_OFF`/`STRICT_RA`/`FD_LEASE`) giữa các màn demo.

**PostgreSQL (nội bộ Laptop 5):** phim, suất chiếu, ghế, vé, `resource_fencing`, `sandbox_attempts`; chỉ lắng nghe `127.0.0.1` nên không cần mở Firewall `5432` hay cấu hình `pg_hba.conf` cho 4 IP.

**Frontend:** booking UI gọi Node trên chính laptop; monitor UI gọi service giám sát. Build static và phục vụ cùng origin bằng backend là phương án demo; Vite proxy khi phát triển.

## 3. Luồng đặt vé

```mermaid
sequenceDiagram
    participant U as Booking UI
    participant A as Node 1 (:8080)
    participant P as 3 peer (:8080)
    participant S as Laptop 5 Storage API (:8090)
    participant D as PostgreSQL (127.0.0.1)
    participant M as Laptop 5 Monitor
    U->>A: POST booking
    A-->>U: 202 + request_id
    A->>P: 3 REQUEST (P2P)
    A-->>M: Events (async)
    P-->>A: 3 REPLY (có thể trì hoãn)
    A->>A: ENTER_CS (HELD + fencing_token)
    A->>S: POST /internal/storage/bookings
    S->>D: BEGIN (127.0.0.1), kiểm tra fencing & ghế, INSERT nếu trống
    D-->>S: COMMIT hoặc SEAT_TAKEN
    S-->>A: Kết quả xác định (đồng thời đẩy Live Seat Map WS)
    A->>A: EXIT_CS
    A-->>P: Gửi các REPLY đã trì hoãn nếu có
    A-->>M: Event kết quả
    U->>A: GET booking request status
    A-->>U: SUCCESS hoặc SEAT_TAKEN
```

## 4. Ranh giới tính phân tán

- **Control Plane (RA) chạy phân tán thật 100% trên 4 Laptop:** Không dựa vào Redis, SQL lock hay Laptop 5 để xin quyền vào CS.
- **Shared Resource Layer nằm trên Laptop 5 (`storage_api` + PostgreSQL nội bộ):** Được nêu rõ là điểm lưu trữ dùng chung tập trung trong phạm vi đồ án (không tuyên bố lưu trữ phân tán). Bằng chứng kiểm chứng bằng **Sandbox (`TC17`/`TC18`)**: khi chọn `RA_OFF`, 4 Node gọi song song vào `storage_api` trên Laptop 5 vẫn gây ra Double Booking → chứng minh quyền loại trừ tương hỗ nằm hoàn toàn ở thuật toán RA trên 4 máy, không nằm ở Laptop 5.
- **Tách luồng Telemetry (`TC11`):** Bộ thu thập log `/internal/events` có thể bật/tắt độc lập với `storage_api`, chứng minh mất thu thập log Monitor không chặn đặt vé khi `storage_api` & DB còn chạy. Nếu toàn bộ Laptop 5 mất kết nối thì tầng lưu trữ cũng mất, nghiệp vụ ghi vé không hoàn tất dù 4 máy vẫn trao đổi được thông điệp RA.

## 5. Giả định & 3 Chế độ vận hành (`FAULT_MODE`)

- **Chế độ `RA_OFF` (Sandbox đối chứng `TC17`):** Tắt RA và Heartbeat hoàn toàn; 4 Node gọi thẳng `sandbox-book` để chứng minh Double Booking xảy ra khi thiếu điều phối phân tán.
- **Chế độ `STRICT_RA` (mặc định lúc khởi động — RA nguyên bản 1981):** Membership cố định 4 Node trong một phiên `run_id`, đòi đủ `3/3 REPLY`, **không chạy Heartbeat FD (`HB: OFF`)**. Không tự loại peer; khi Node crash phải dừng/reset phối hợp sang `run_id` mới (không cho Node mất RAM tự gia nhập lại).
- **Chế độ `FD_LEASE` (Mở rộng chịu lỗi):** **Chỉ kích hoạt Heartbeat Failure Detector khi bấm chuyển sang chế độ này (`💓 HB: ON`)**, kết hợp Majority Epoch ($\ge 3/4$) + CS Lease TTL (`5s`) + PostgreSQL Fencing Token + Dynamic Re-join 4 bước (`JOIN`/`JOIN_ACK`). Cụm đa số ($\ge 3/4$) vẫn tiếp tục hoạt động khi có 1 Node sập hoặc phân mảnh `3–1` (`{N1,N2,N3}` vs `{N4}`); cụm thiểu số ($< 3/4$) hoặc phân mảnh `2–2` / 2 Node sập đồng thời tự khóa an toàn để bảo vệ 100% Safety (theo định lý CAP).

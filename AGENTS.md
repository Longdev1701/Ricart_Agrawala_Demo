# Distributed Cinema — Hướng dẫn dự án cho Agent

Dự án đồ án Hệ thống phân tán: **Hệ thống đặt vé xem phim phân tán sử dụng thuật toán Ricart–Agrawala (RA) trên nền tảng Rust**, triển khai thực tế trên **6 laptop trong cùng mạng LAN** (5 laptop là Peer Node ngang hàng, laptop 6 chạy Monitor + PostgreSQL).

## Cấu trúc `.agent/`

- **Rules (luôn áp dụng / theo ngữ cảnh):**
  - `.agent/rules/01-project-architecture.md` — Kiến trúc 6 máy, cấu trúc Cargo workspace, ranh giới phân tán, quy tắc Git & bảo mật.
  - `.agent/rules/02-ricart-agrawala-invariants.md` — Bất biến thuật toán RA theo resource, Lamport Clock, đồng thời 2 lớp, dedup và xử lý lỗi.
  - `.agent/rules/03-api-db-contracts.md` — Hợp đồng API Node/Monitor, schema REQUEST/REPLY/Event, PostgreSQL schema & transaction.
- **Skills (kích hoạt theo tác vụ):**
  - `implement-ra-backend` — Triển khai Rust workspace (`shared`, `ra-core`, `node`), transport, DB repository và unit/integration test.
  - `implement-frontend-monitor` — Triển khai Booking UI (React/TS/Vite) và Monitor service + Dashboard (WebSocket, causal CS verification).
  - `deploy-lan-cluster` — Cấu hình mạng LAN 6 laptop, Windows Firewall, PostgreSQL, `.env`, khởi động và reset phiên an toàn.
  - `verify-and-benchmark` — Chạy 19 test case (`TC01`–`TC19`), in-memory oracle, sandbox so sánh bật/tắt RA và đo hiệu năng.
  - `demo-and-defense` — Lộ trình 4 tuần / 6 thành viên, checklist bàn giao, kịch bản demo 10–12 phút và hỏi đáp phản biện.

## Nguồn tài liệu đặc tả gốc

Toàn bộ đặc tả chi tiết đã được gom vào `.agent/references/` (`README.md`, `01-pham-vi.md` đến `13-tai-lieu-tham-khao.md`). Không sửa làm sai lệch các ràng buộc cốt lõi trong bộ đặc tả khi triển khai.

## Thứ tự ưu tiên triển khai

1. Chốt hợp đồng DTO/JSON (`mono_ms`, `epoch`, `FaultMode`, Demo Reset & Local Fault schemas) và fixture tại `crates/shared` (theo `05-api-giao-thuc.md`).
2. Hoàn thiện `crates/ra-core` (`clock`, `state`, `engine`, `membership`) độc lập không phụ thuộc DB/HTTP và vượt qua unit test + in-memory 5-node oracle.
3. Xây `crates/node` (transport outbox retry + `storage_client` gọi Laptop 6 `/internal/storage/*` — không chứa `DATABASE_URL` + `JobStore` + `LocalRaLog` + `fault_injector` + `failure_detector` `FD_LEASE` & Dynamic Re-join), xác minh 5 process localhost (`8081–8085`).
4. Xây `crates/monitor` (`storage_api` nối nội bộ PostgreSQL `127.0.0.1` `max_connections=15` + `resource_fencing`, `collector`, `projection` DAG, `ws`, `metrics`, `connectivity`, `demo_control`), `frontend/booking`, `frontend/monitor` (`100vh` không cuộn trang) và kiểm thử LAN 6 laptop (`TC01`–`TC26`, chỉ cần mở cổng `8080` và `8090`).

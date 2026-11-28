# Distributed Cinema — Kế hoạch đồ án Hệ thống phân tán

**Đề tài:** Xây dựng hệ thống đặt vé xem phim phân tán sử dụng thuật toán Ricart–Agrawala trên nền tảng Rust.

**Mục tiêu:** triển khai thực tế trên 5 laptop trong cùng mạng LAN; 4 laptop là các Node ngang hàng thực hiện đặt vé, laptop 5 giám sát thuật toán. Không có máy chủ điều phối quyền truy cập miền găng.

## Quyết định thiết kế (đề xuất để nhóm thống nhất)

| Hạng mục | Phương án |
|---|---|
| Backend | Rust, Axum, Tokio, Reqwest, Serde, SQLx |
| Frontend | React, TypeScript, Vite, Tailwind CSS |
| Giao tiếp Node | HTTP/JSON trên TCP, full mesh 4 Node (12 hướng) |
| Monitor & Storage | Rust service `:8090` trên Laptop 5 tách 2 module: `storage_api` nối nội bộ PostgreSQL `127.0.0.1` (stateless, không khóa điều phối) & `collector` (WebSocket, `Live Seat Map`, `Connectivity Matrix 4×4`, Demo Reset) |
| Dữ liệu | PostgreSQL nội bộ trên Laptop 5 (`127.0.0.1:5432` hoặc Docker `:5433`, **không mở cổng `5432` ra LAN**); không điều phối thuật toán |
| Phạm vi khóa | Một ghế của một suất chiếu: `(showtime_id, seat_id)` |
| Chế độ thuật toán | 3 chế độ thống nhất (**mặc định khởi động `STRICT_RA` tắt Heartbeat**): `RA_OFF` (Sandbox đối chứng `TC17`), `STRICT_RA` (cố định 4 Node, đòi `3/3 REPLY`, không Heartbeat) & `FD_LEASE` (chỉ bật Heartbeat FD trong chế độ này + Majority Epoch `>=3/4` + CS Lease + Fencing + Dynamic Re-join 4 bước); Monitor không có quyền `REPLY` |
| Nghiệp vụ & UI | Mỗi yêu cầu đặt 1 ghế, không thanh toán thật; UI `100vh` không cuộn trang, có `LocalRaLog`, `LocalFaultControls` và hộp thoại `🔗 Kết nối Monitor` tự ghép LAN trên Web |
| Triển khai | 5 laptop tải cùng 1 repo về chạy trực tiếp (`cargo run -p monitor --release` & `cargo run -p node --release`, tự ghép Full-Mesh `12/12` ngay trên Web không cần `.env`), kèm tùy chọn `.env` tĩnh (`gen-env.ps1`) và chế độ Dev 1 máy (`run-local-cluster.ps1`) |

Các IP, port, thời gian chờ và lịch triển khai trong bộ tài liệu là giá trị đề xuất, không phải thông số đã xác minh trên máy của nhóm.

## Mục lục và thứ tự đọc

| Tệp | Nội dung |
|---|---|
| [01-pham-vi.md](01-pham-vi.md) | Yêu cầu chức năng, phi chức năng, tiêu chí hoàn thành |
| [02-kien-truc.md](02-kien-truc.md) | Topology, trách nhiệm, luồng dữ liệu |
| [03-thuat-toan.md](03-thuat-toan.md) | Ricart–Agrawala, Lamport, tính đúng đắn, giả mã Rust |
| [04-backend-rust.md](04-backend-rust.md) | Cargo workspace, module, đồng thời, xử lý lỗi |
| [05-api-giao-thuc.md](05-api-giao-thuc.md) | REST, REQUEST/REPLY, event schema, WebSocket |
| [06-co-so-du-lieu.md](06-co-so-du-lieu.md) | Schema SQL, transaction, dữ liệu seed, sandbox |
| [07-giao-dien-booking.md](07-giao-dien-booking.md) | Giao diện 4 laptop đặt vé |
| [08-monitor-dashboard.md](08-monitor-dashboard.md) | Dashboard, sơ đồ mạng, log, timeline, kiểm chứng |
| [09-trien-khai-lan.md](09-trien-khai-lan.md) | Cài đặt, IP, firewall, chạy 5 máy, khắc phục lỗi |
| [10-kiem-thu.md](10-kiem-thu.md) | Test case, kiểm thử lỗi mạng, đo hiệu năng |
| [11-lo-trinh-phan-cong.md](11-lo-trinh-phan-cong.md) | Kế hoạch 4 tuần, phân công 6 người, checklist |
| [12-demo-bao-ve.md](12-demo-bao-ve.md) | Kịch bản trình chiếu, câu hỏi phản biện |
| [13-tai-lieu-tham-khao.md](13-tai-lieu-tham-khao.md) | Tài liệu học thuật và kỹ thuật |

## Cách sử dụng

Giải nén, mở thư mục bằng VS Code, Obsidian hoặc trình đọc Markdown. Có thể đưa toàn bộ thư mục vào `docs/` của repository Git. Các sơ đồ Mermaid có thể xem trong trình đọc hỗ trợ Mermaid; bảng và mô tả vẫn đủ thông tin khi không có Mermaid.

Đây là bộ kế hoạch, đặc tả và mã minh họa; không phải source code đã biên dịch, hệ thống đã triển khai hoặc kết quả thực nghiệm đã đo. Nhóm nên bắt đầu ở 03 và 04, chốt hợp đồng 05 trước khi chia việc frontend/backend.

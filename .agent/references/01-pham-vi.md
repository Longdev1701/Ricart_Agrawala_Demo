# 01 — Phạm vi và yêu cầu đồ án

## 1. Bài toán

Bốn máy có thể cùng đọc thấy ghế A05 còn trống. Nếu cả bốn cùng ghi vé sau khi đọc, có nguy cơ tranh chấp. Dùng Ricart–Agrawala (RA) để mỗi lần chỉ một Node được xử lý một tài nguyên. Khi được quyền, Node phải đọc lại trạng thái ghế từ database trước khi tạo vé. RA không thay thế tính nguyên tử của transaction hoặc đồng bộ bản sao dữ liệu.

## 2. Yêu cầu chức năng

| ID | Chức năng | Nghiệm thu |
|---|---|---|
| F01 | Danh sách phim, suất chiếu | Cả 4 máy đọc được cùng dữ liệu |
| F02 | Chọn ghế và nhập tên khách | Một ghế/lượt, kiểm tra input |
| F03 | Đặt vé bất đồng bộ | Có mã yêu cầu, trạng thái và kết quả |
| F04 | RA theo tài nguyên | REQUEST/REPLY trực tiếp giữa các Node |
| F05 | Lamport Clock | Tăng đơn điệu; ưu tiên theo `(request_ts, node_id)` |
| F06 | Trạng thái Node cục bộ & Log REPLY | IP, peers, tài nguyên, `REPLY x/(N_active-1)`, 3 chip peer, `LocalRaLog`, `WANTED/HELD/RELEASED`, `epoch`, `is_synced` |
| F07 | Monitor thời gian thực (Laptop 5) | `Live Seat Map` (DB read-only + RA), `Connectivity Matrix` (4×4 + DB), Topology, bảng Node, event DAG, kết quả |
| F08 | Kiểm thử tranh chấp & 4 kịch bản lỗi | Cùng ghế, khác ghế, cùng timestamp, Kịch bản A/B/C/D + Dynamic Re-join + False Positive (`TC01–TC26`) |
| F09 | Thống kê | Số thông điệp logic, retry, thời gian chờ (`mono_ms`), lỗi nghiệp vụ |
| F10 | Làm mới sơ đồ ghế | Hiển thị vé đã bán trên các máy khác và realtime trên Laptop 5 |
| F11 | Chế độ vận hành thống nhất & Chịu lỗi (`FD_LEASE`) | Chuyển đổi `RA_OFF` ↔ `STRICT_RA` (không Heartbeat) ↔ `FD_LEASE` (Timeout + Heartbeat FD + Majority Epoch `>=3/4` + CS Lease + PG Fencing + Dynamic Re-join 4 bước) |
| F12 | Điều khiển Demo 2 tầng | Laptop 5 chọn chế độ & Reset đồng loạt 4 máy; mỗi Laptop 1–4 tự bật/tắt `DEAD`/`Lag`/`Partition`/`Tái gia nhập` ngay trên UI |

## 3. Phi chức năng

- Ở `STRICT_RA`: không cấp quyền khi chưa có đủ `3/3 REPLY` từ 3 peer khác nhau (không chạy Heartbeat FD); ở `FD_LEASE`: chỉ cấp quyền khi đủ `len(active_nodes) - 1` `REPLY` hợp lệ trong `epoch` đa số ($\ge 3/4$) và CS Lease chưa hết hạn.
- Không có hai Node giữ cùng tài nguyên đồng thời; được phép giữ các tài nguyên khác nhau.
- Node vẫn xử lý `REQUEST` đến khi đang chờ `REPLY`; không khóa cả server khi chờ mạng.
- Giao diện cả 5 máy gọn trong đúng `100vh` (không cần cuộn trang) trên màn hình `1366×768` & máy chiếu; không phụ thuộc Internet lúc demo.
- Telemetry không chặn luồng RA. Mất Monitor không làm mất quyền đã cấp (nếu database vẫn chạy).
- PostgreSQL giữ ràng buộc `UNIQUE(showtime_id, seat_id)` và `resource_fencing` làm lớp bảo vệ cuối; không dùng DB lock thay thế RA.
- Dùng tên giả, không lưu dữ liệu cá nhân thật, không đưa mật khẩu vào Git.

## 4. Phạm vi bắt buộc (P0), mở rộng (P1) và ngoài phạm vi

| Bắt buộc (P0 — Pha 1 & Pha 2) | Nên có (P1 — sau Gate Tuần 3) | Ngoài phạm vi |
|---|---|---|
| 4 Node + 1 Monitor thật trên LAN (5 laptop, `100vh` UI) | Sequence diagram từ log | Thanh toán thật |
| RA theo ghế/suất (`RA_OFF` + `STRICT_RA` + `FD_LEASE` + Dynamic Re-join) | Replay và bộ lọc sự kiện | Đăng nhập phân quyền phức tạp |
| PostgreSQL (`bookings` + `resource_fencing`), Booking UI + `LocalFaultControls` | Sandbox bật/tắt RA (`TC17–TC18`) | Sao chép database đa máy (multi-master) |
| Monitor (`Live Seat Map`, `Connectivity Matrix 4×4`, Demo Reset, DAG), `TC01–TC15` & `TC20–TC26` | Đo hiệu năng `p50`/`p95` chi tiết | Chịu lỗi 2 Node sập cùng lúc hoặc chia mạng `2–2` (không đủ đa số `>=3/4` theo CAP) |

## 5. Định nghĩa hoàn thành

- [ ] Cả 4 máy Node chạy cùng binary với cấu hình riêng, không hard-code IP trong source.
- [ ] Demo `Connectivity Matrix` `12/12` hướng full-mesh + 20 hướng ping + `/health` thật giữa 5 laptop.
- [ ] Bốn yêu cầu cùng ghế mới: 1 vé, 3 từ chối, 24 thông điệp RA logic khi hoàn tất; 4 ghế khác nhau: 4 vé song song.
- [ ] Tie-break đúng khi timestamp bằng nhau trên phiên `run_id` fresh (`TC06`).
- [ ] Đối chứng thành công **Tắt RA (`RA_OFF`)** vs **Bản Tiêu chuẩn (`STRICT_RA`)** vs **Bản Nâng cao (`FD_LEASE`)** trên đủ 4 kịch bản lỗi A, B, C, D + Dynamic Re-join 4 bước + False Positive Lag (`TC20–TC26`), không bao giờ xảy ra Split-Brain hay Double Booking khi bật RA.
- [ ] Monitor phân biệt lỗi đặt vé, lỗi mạng và lỗi thu thập log (`PASS`/`INCONCLUSIVE`/`FAIL`).
- [ ] Có README chạy localhost/LAN, migration, test, log và báo cáo kết quả thực tế.

Phân biệt rõ ranh giới giữa RA nguyên bản (`STRICT_RA`) với phần mở rộng (`FD_LEASE`); với $N=4$ ($\text{quorum} = 3/4$), không tuyên bố chịu lỗi 2 Node sập cùng lúc, chia mạng `2–2` hay database phân tán nếu chưa triển khai.

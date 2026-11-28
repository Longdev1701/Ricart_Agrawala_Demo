# 07 — Booking Client cho laptop 1–4

## 1. Sitemap

`/` danh sách phim → `/movies/:id` suất chiếu → `/showtimes/:id/seats` chọn ghế → xác nhận → trang kết quả. Có `/my-requests/:id` hoặc panel lịch sử cục bộ để theo dõi job đang chờ.

## 2. Wireframe màn hình chọn ghế

```text
┌───────────────────────────────────────────────────────────┐
│ DISTRIBUTED CINEMA                Node 01  • Online       │
├───────────────────────────────────────────────────────────┤
│ [Poster]  Tên phim | Phòng 1 | 18:00 | Ngày chiếu          │
│           Giá vé: 85.000đ                                  │
├─────────────────────────────┬─────────────────────────────┤
│        MÀN HÌNH CHIẾU        │ THÔNG TIN ĐẶT VÉ             │
│ A  01 02 03 04 [05] 06 07 08│ Tên khách: [             ]   │
│ B  01 02 XX 04  05  06 07 08│ Ghế: A05                     │
│ C  01 02 03 04  05  06 07 08│ Tổng: 85.000đ                │
│ ...                         │ [Xác nhận đặt vé]            │
│ Xanh: trống / Vàng: chọn     │ Trạng thái: Chờ cấp quyền    │
│ Đỏ: đã bán                  │ REPLY: 2/3  [██████░░]      │
├─────────────────────────────┴─────────────────────────────┤
│ LOCAL NODE: IP | Lamport Clock | Request TS | WANTED      │
│ Peer status: N2 ✓ N3 ✓ N4 …     | Deferred: N3, N4        │
└───────────────────────────────────────────────────────────┘
```

## 3. Component và dữ liệu

| Component | Nội dung / nguồn dữ liệu |
|---|---|
| Header | Node ID, badge chế độ (`⚡ TẮT RA (HB OFF)` / `📘 RA THƯỜNG (HB OFF)` / `🛡️ FD_LEASE (HB ON)`), nút **`🔗 Kết nối Monitor`** / **`🟢 LAN Monitor`** (mở hộp thoại chọn `Node 1..4` & nhập IP Laptop 5 để tự ghép cụm LAN không cần `.env`), nút `⚙️ CS`, nút `☀️ Sáng / 🌙 Tối` |
| MovieCard | tên, poster, thời lượng, thể loại |
| ShowtimeSelector | ngày, giờ, phòng, giá |
| SeatMap | grid theo nhãn ghế; available/sold từ API |
| BookingSummary | ghế chọn, tên, tổng giá, nút xác nhận |
| BookingProgress | status, `replies_received / replies_expected` (tự cập nhật động theo `len(active_nodes) - 1`, vd `2/2` khi 1 máy bị loại và nhảy lại `3/3` khi máy đó tái gia nhập), 3 chip trạng thái REPLY từng peer (`N2..N4`: đã nhận / đang chờ / offline / bị loại ở Epoch mới), `pending_peers` |
| LocalRaLog | khung log cục bộ (cuộn nội bộ) ghi rõ các dòng gửi `REQUEST`, nhận `REPLY` từ từng trong 3 máy còn lại, `DEFER`, `ENTER_CS`, `EXIT_CS`, kết quả DB, và các sự kiện chịu lỗi/tái gia nhập (`FAULT_INJECTED`, `FD_SUSPECT`, `EPOCH_CHG`, `JOIN_SENT`, `JOIN_ACK`, `REJOIN_REQ`, `SYNCED`) |
| LocalFaultControls | dải nút tự giả lập sự cố ngay trên thanh đáy của từng máy (chỉ hiện khi `DEMO_FAULT_CONTROLS=true`): `🟢 Bình thường`, `💀 Giả lập DEAD`, `🐢 Lag / Timeout`, `✂️ Tách mạng`, `🔄 Tắt lỗi & Tái gia nhập` — cho phép bất kỳ máy nào tự gây lỗi A/B/C/D hoặc tái gia nhập mà không cần tắt terminal hay rút Wi-Fi |
| LocalCsControls | nút cài đặt CS cục bộ (`⚙️ CS`) cho phép tự đặt chế độ `AUTO` (tự nhập `cs_hold_ms` từ `0s` chạy tốc độ thật đến tùy chọn) hoặc `MANUAL_HOLD` (giữ tay trong CS); khi Node đang `HELD`, hiện nút **`✅ Commit & Thoát CS`** để người vận hành máy đó chủ động ghi DB & xả `deferred REPLY` |
| LocalNodePanel | IP, `fault_mode` (`RA_OFF`/`STRICT_RA`/`FD_LEASE`), `epoch`, `is_synced`, clock, request_ts, lease TTL, state đúng resource, deferred |
| TicketResult | mã vé, phim, ghế, giờ, giá, kết quả |

Màu sắc có cả nhãn hoặc icon để không phụ thuộc hoàn toàn vào màu. Chọn ghế màu vàng chỉ là lựa chọn cục bộ, chưa giữ ghế. Khi một ghế đang được xử lý ở máy khác, không mặc định báo SOLD trước khi commit.

## 4. UX trạng thái

| API status | Giao diện |
|---|---|
| QUEUED | Đã tiếp nhận, chờ xử lý cục bộ |
| WAITING | Đang chờ cấp quyền, ví dụ 2/3 REPLY |
| BLOCKED | Mạng chậm/peer mất kết nối; vẫn chờ, không tự báo thất bại cuối |
| PROCESSING | Đã có quyền; đang kiểm tra ghế |
| SUCCESS | Mã vé và thông tin vé; refresh seat map |
| SEAT_TAKEN | Ghế đã được người khác đặt, chọn ghế khác |
| FAILED | Lỗi xác định; hiện lý do và cách thử lại an toàn |

Vô hiệu nút xác nhận khi job đang pending, dùng idempotency ID nếu gửi lại cùng request. Browser refresh phải khôi phục job ID từ local storage. Nếu frontend mất kết nối, hiển thị mất kết nối UI thay vì suy đoán job thất bại. Không cung cấp nút hủy thực sự nếu backend chưa triển khai hủy RA an toàn.

## 5. Công nghệ và nghiệm thu

React + TS + Vite; Tailwind tùy nhóm. API client có timeout, lỗi rõ ràng; poll status 300–500ms, sơ đồ ghế 2–3s. Dừng poll khi unmount, tiếp tục sau reconnect. Dùng static assets offline, không tải poster từ Internet trong buổi demo.

- [ ] 4 máy có UI giống nhau nhưng Node ID đúng cấu hình.
- [ ] Bấm đặt cùng ghế từ nhiều máy, mỗi UI hiển thị progress của chính nó.
- [ ] Ghế cập nhật SOLD ở các UI sau khi transaction commit.
- [ ] Lỗi mạng không tạo vé giả hoặc hiện thành công giả.
- [ ] Giao diện gọn trong đúng **1 màn hình (`100vh`, không phải cuộn trang)** và đọc rõ trên màn hình laptop `1366×768`.

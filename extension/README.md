# Distributed Cinema — Browser Extension Test Nhấn Đồng Thời Mức 0.01 ms

Extension Chrome/Edge (Manifest V3) dùng để kiểm thử va chạm đồng thời mức **0.01 ms (`10 µs`)** trên nhiều máy LAN (4 Laptop Booking Nodes) hoặc nhiều Tab cục bộ (`8081..8084`) cho hệ thống đặt vé phân tán **Ricart–Agrawala**.

---

## 1. Cài đặt Extension (3 bước — không cần `npm install` hay build)

1. Mở trình duyệt **Chrome** hoặc **Microsoft Edge** trên các máy cần test.
2. Truy cập:
   - Chrome: `chrome://extensions`
   - Edge: `edge://extensions`
3. Bật **Developer mode (Chế độ dành cho nhà phát triển)** ở góc trên bên phải → bấm **Load unpacked (Tải tiện ích đã giải nén)** → chọn thư mục **`extension/`** trong repo này.

---

## 2. Ba chế độ đồng bộ hỗ trợ

### Chế độ 1: LAN Hub — 4 Laptop thật trong cùng mạng LAN (Khuyên dùng)

- **Cách hoạt động:** Laptop 5 (`monitor` cổng `:8090`) đã tích hợp sẵn **Sync Hub** tại `GET /api/sync/time` và `WS /ws/sync` (không cần mở thêm cổng Firewall ngoài `8090`).
  - *(Dự phòng nếu Laptop 5 chưa rebuild `monitor`: chạy 1 lệnh `node extension/sync-server.mjs` trên 1 máy bất kỳ — không cần cài thư viện — và dùng địa chỉ `ws://<IP_máy_đó>:8095/ws/sync`.)*
- **Cách dùng trên 4 Laptop:**
  1. Trên Laptop 1–4, mở Booking Client (`http://localhost:8080`) và kết nối cụm LAN như bình thường.
  2. Extension tự nhận diện Booking Client, đọc `node_id` & `monitor_url`, hiện nút nổi **`N1 | LAN ±...ms`** ở góc dưới bên phải và **tự động đồng bộ đồng hồ (25 mẫu Cristian Min-RTT Filter)** tới Laptop 5.
  3. Trên **Laptop 5** (hoặc bất kỳ máy nào), bấm vào biểu tượng Extension trên thanh công cụ -> chọn **`Mở bảng điều khiển`** (hoặc bấm trực tiếp nút nổi ở góc phải dưới trên trang Monitor).
  4. Chọn ghế mục tiêu (vd `A05` hoặc cụm `A05, A06`), chọn **Kiểu hẹn giờ**:
     - **`Giờ bắt đầu` (mặc định):** đặt chính xác mốc giờ `HH:MM:SS.mmm` (vd đang `16:59`, bấm **`Phút tới`** để đặt `17:00:00.000`, hoặc **`+10s`** / **`+30s`**, tối đa trước 60 phút).
     - **`Đếm ngược (ms)`:** chạy sau đúng N mili-giây kể từ lúc bấm.
  5. Chọn preset độ lệch (`0.00`, `+0.01`, `+0.05`, `+0.10`, `+1.00`, `Đảo 0.01`) rồi bấm **`Bắn đồng thời`** -> cả 4 màn hình chờ đến đúng giờ bắt đầu, tự chọn ghế trước `T - 1.3s`, vào spin-wait ở `T - 28ms` và nhấn đồng loạt.
  6. Bảng **Kết quả** hiển thị ngay **Spread `Δmax` (ms)**, **Spin Err**, **RTT**, **Lamport `ts`**, trạng thái **`SUCCESS` / `SEAT_TAKEN`**, kèm nút **CSV / JSON**.

### Chế độ 2: Multi-Tab Cục bộ — 4 Tab trên 1 máy (0.01 ms thật, không cần Hub)

- Mở 4 tab Booking Node (`http://127.0.0.1:8081` .. `8084` từ `.\scripts\run-local-cluster.ps1`).
- Mở **Bảng điều khiển** (hoặc Popup) -> chọn **`Multi-Tab`** -> bấm **Quét tab** -> đặt **Giờ bắt đầu** -> bấm **`Bắn đồng thời`**.
- Service Worker (`background.js`) dùng chung đồng hồ đơn điệu OS giữa các tab Chrome, giữ tiến trình hoạt động trong thời gian chờ và bắn xung **Wake (`T - 65ms`)** để đánh thức tab nền.

### Chế độ 3: Hẹn giờ độc lập trên nhiều laptop không dùng Hub & Chọn nút bất kỳ

- Trên từng máy, có thể đặt cùng một mốc **Giờ bắt đầu** (vd `17:00:00.000`) ngay trên tab **Multi-Tab** hoặc tab **Hẹn giờ** của HUD nổi. *(Lưu ý: nếu không nối LAN Hub, cần đồng bộ giờ hệ thống Windows giữa các laptop trước bằng NTP để tránh sai lệch đồng hồ máy.)*
- Dùng nút **`Chọn nút`** để trỏ CSS selector tới bất kỳ nút bấm nào trên trang web khác.

---

## 3. Cơ chế đạt độ chính xác 0.01 ms (`10 µs`) & Giới hạn vật lý

- **Vòng chờ Spin-Wait 2 pha (`precision-timer.js`):**
  1. *Pha ngủ thô (`T > 28ms`):* `setTimeout` nhẹ nhàng kết hợp cập nhật đếm ngược + pre-select ghế ở `T - 1.3s` (không treo UI).
  2. *Pha hiệu chuẩn & Spin-Wait (`T ≤ 28ms`):*
     - Tự đo độ phân giải thật của `performance.now()` (`~0.005 ms` khi cross-origin isolated hoặc `~0.100 ms` trên trang HTTP thường do chống Spectre của Chrome).
     - Nếu đồng hồ trình duyệt bị làm tròn `0.100 ms`, thuật toán hiệu chuẩn tốc độ vòng lặp CPU ngay tại `T - 28ms`, bắt đúng cạnh tick sát trước đích rồi quay bù đúng số vòng lặp tương ứng phần dư `0.01 ms` (`10 µs`) — đạt độ phân giải tinh tế **0.01 ms**.
- **Minh bạch khi bảo vệ đồ án:**
  - Trên **1 máy (Multi-Tab)**: đồng hồ OS chung → độ lệch thực tế giữa 4 tab thường **`~0.01 ms – 0.05 ms`**.
  - Trên **4 laptop qua LAN/Wi-Fi**: mỗi máy có sai số spin cục bộ **`~0.01 ms`**, còn độ lệch tuyệt đối giữa 4 máy bị giới hạn vật lý bởi độ bất đối xứng độ trễ mạng (`±RTT_min / 2`, thường `~0.1 ms` trên dây LAN và `~0.3 – 1.0 ms` trên Wi-Fi), luôn được đo và hiển thị rõ ràng qua bộ lọc **25 mẫu Cristian Min-RTT**.
  - Extension **hoàn toàn không tham gia thuật toán Ricart–Agrawala**: Laptop 5 chỉ là đồng hồ tham chiếu cho công cụ test bấm nút UI, không cấp quyền CS hay thay thế RA.

---

## 4. Cấu trúc thư mục `extension/`

```text
extension/
├── manifest.json          # Chrome/Edge Manifest V3
├── precision-timer.js     # Thư viện spin-wait 0.01ms, đo tick, lọc Cristian Min-RTT
├── background.js          # MV3 Service Worker điều phối Multi-Tab cục bộ + xung Wake
├── content.js             # Script tiêm vào Booking/Monitor + Shadow-DOM HUD + Element Picker
├── popup.html/css/js      # Popup nhanh trên thanh công cụ trình duyệt
├── controller.html/css/js # Bảng điều khiển trung tâm (LAN + Multi-Tab + xuất CSV/JSON)
├── sync-server.mjs        # Sync Hub Node.js dự phòng (0 dependency, cổng 8095)
├── icons/                 # Icon 16px, 48px, 128px
└── README.md              # Tài liệu hướng dẫn này
```

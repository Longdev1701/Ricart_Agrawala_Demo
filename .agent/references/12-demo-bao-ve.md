# 12 — Kịch bản demo và bảo vệ đồ án

## 1. Chuẩn bị trước buổi bảo vệ

Sạc 5 laptop, **bắt buộc mang router/switch Wi-Fi riêng (hoặc điện thoại phát Hotspot dự phòng không cần Internet)** đã test trước để tránh Wi-Fi trường chặn port/AP isolation; chuẩn bị sẵn script `gen-env.ps1` + `check-lan-health.ps1` để cập nhật IP và kiểm tra 5 máy trong dưới 1 phút nếu DHCP đổi IP. Kiểm tra máy chiếu (tối thiểu `1366×768`). Dùng cùng bản build; lưu local assets. Khởi động DB, Monitor và Node; xác minh 4 Node online, 3 peer mỗi Node, cùng `run_id`. Chuẩn bị nhiều suất chiếu mới cho các kịch bản, riêng kịch bản `TC06` (tie-break cùng timestamp) chuẩn bị bước reset nhanh bằng `/internal/admin/shutdown` sang `run_id` fresh để 4 máy khởi đầu `clock = 0`. Đặt delay test vừa phải để quan sát được; công bố rõ delay giả lập khi trình bày.

## 2. Kịch bản trình chiếu "2 Hồi đối chứng" (11–12 phút — Tình huống tự nhiên, không sắp đặt thứ tự máy)

> **Nguyên tắc demo trung thực:** 4 laptop đặt vé hoàn toàn ngang hàng — **không sắp đặt máy nào bấm trước, máy nào thắng trước hay máy nào cố định phải chết**. Khi tranh chấp, cả 4 bạn đếm `1-2-3` bấm cùng lúc: máy nào đủ điều kiện RA `(request_ts, node_id)` và gom đủ `REPLY` trước thì vào miền găng (`HELD`) trước. Với tình huống sự cố, **bất kỳ máy nào** (hoặc máy do giảng viên chỉ định ngẫu nhiên ngay tại chỗ) tự bấm gây lỗi / tái gia nhập trực tiếp trên màn hình của nó.

| Phần / Thời lượng | Tình huống chung trên 5 laptop | Điều cần giải thích cho Hội đồng |
|---|---|---|
| **Mở đầu (1p)** | Giới thiệu sơ đồ 5 máy (4 Node + 1 Monitor); Laptop 5 bấm **"Kiểm tra kết nối ngay"** trên `Connectivity Matrix` | Ma trận Full-Mesh `12/12`, `Node ↔ PG OK`, RTT HTTP thật trên LAN. Khẳng định Laptop 5 chỉ giám sát + giữ DB, **không** gửi `REPLY`. |
| **HỒI 1 — Bản Tiêu chuẩn `STRICT_RA` (4p)** | 1. Laptop 5 chọn **`STRICT_RA`** (Heartbeat tắt) → bấm **"Reset cụm (`demo-001`)"**.<br>2. **1 máy bất kỳ đặt 1 ghế trống** → quan sát `3 REQUEST + 3 REPLY → HELD → SOLD`.<br>3. **4 máy cùng bấm đặt chung 1 ghế trống (vd A05) cùng lúc** → máy nào gom đủ `3/3 REPLY` theo ưu tiên `(request_ts, node_id)` trước thì vào CS chốt vé trước; 3 máy còn lại lần lượt vào sau nhận `SEAT_TAKEN` (tổng 24 msg).<br>4. **4 máy cùng bấm đặt 4 ghế khác nhau** → nhiều ghế `HELD` song song.<br>5. **Thử sự cố ngẫu nhiên:** 1 máy bất kỳ (hoặc máy giảng viên chỉ định) tự bấm **`💀 Giả lập DEAD`** → máy khác bấm đặt ghế sẽ kẹt cứng ở `2/3 REPLY (BLOCKED)`. | Chứng minh RA 1981 giữ **100% Safety** nhưng **mất Liveness/Availability** ở Kịch bản A, B, C, D2 chỉ cần 1 máy bất kỳ chết. |
| **HỒI 2 — Bản Nâng cao `FD_LEASE` (6p)** | 1. Laptop 5 chọn **`FD_LEASE`** (bật Heartbeat FD, đặt `cs_hold_ms=3000ms`) → bấm **"Reset cụm (`demo-002`)"** (1 giây reset sạch cả 4 máy, không đụng terminal!).<br>2. **Tình huống máy sập khi rảnh / đang chờ (Kịch bản A & C):** 1 máy bất kỳ bấm **`💀 DEAD`** → sau `T_suspect=3s`, 3 máy sống đủ đa số `3/4` báo log `EPOCH_CHG`, mẫu số `REPLY` tự đổi **`x/3 → x/2`** và các máy còn lại đặt vé bình thường!<br>3. **Tình huống máy đang giữ ghế bị sập (Kịch bản B):** Cả cụm đặt chung 1 ghế; **máy nào vừa thắng vào `HELD`** lập tức bấm **`💀 DEAD`** ngay trong CS → máy chiếu đếm ngược **CS Lease TTL**, PG tự rollback tx treo, cụm tăng `Epoch` + `Fencing Token`, máy chờ kế tiếp đủ điều kiện vào CS đặt vé thành công!<br>4. **Tình huống Tái gia nhập động (Dynamic Re-join 4 bước):** Máy vừa `DEAD` bấm **`🔄 Tắt lỗi & Tái gia nhập`** → hiện `SYNCING (is_synced=false)`, phát `JOIN`, các máy sống + Monitor đồng loạt báo log `JOIN_ACK` (máy nào đang `WANTED` tự gửi bù `REQUEST`), mẫu số `REPLY` tự đổi lại **`x/2 → x/3`**, đồng bộ Lamport Clock rồi tiếp tục đặt vé công bằng!<br>5. **Tình huống Mất gói & Chia mạng (Kịch bản D1 & D2):** 1 máy bất kỳ bấm **`🐢 Lag / Packet Loss`** (Outbox Retry + `DecisionCache` tự vượt qua) và bấm **`✂️ Tách mạng 3–1`** (cụm đa số 3 máy đặt vé bình thường `2/2`, cụm thiểu số 1 máy tự khóa `PARTITION_BLOCKED` — 0 Split-Brain!). | Chứng minh bản nâng cao giải quyết trọn vẹn **A, B, C, D1, D2 + Re-join + False Positive** một cách hoàn toàn ngang hàng, không kịch bản máy thắng/thua sẵn, vẫn **giữ 100% Safety**. |
| **Kết luận (1p)** | Chiếu bảng so sánh `RA_OFF` vs `STRICT_RA` vs `FD_LEASE` (có thể bật nhanh `⚡ Tắt RA` trên cùng thanh chế độ để chứng minh Double Booking) | Tóm tắt trade-off CAP, thừa nhận trung thực giới hạn với $N=4$ ($\text{quorum}=3/4$): 2 máy sập hoặc phân mảnh `2–2` tự khóa an toàn, và PostgreSQL dùng chung. |

Nếu chỉ có 5 phút: Check kết nối → 4 máy cùng bấm đặt A05 (`STRICT_RA`) → 1 máy bất kỳ bấm `💀 DEAD` (thấy treo `2/3`) → Laptop 5 chuyển `FD_LEASE` + Reset → 1 máy bất kỳ bấm `💀 DEAD` (thấy tự loại về `x/2`) → bấm `🔄 Tái gia nhập` (thấy lên lại `x/3`) → Kết luận.

## 3. Lời dẫn khi 4 máy cùng đặt vé

"Các máy đang chọn cùng ghế A05. Khi bấm xác nhận, từng Node tăng đồng hồ logic, lưu timestamp của yêu cầu và gửi REQUEST cho ba máy còn lại. Mỗi Node tự so sánh ưu tiên và quyết định trả lời hay trì hoãn. Monitor chỉ hiển thị bản sao sự kiện. Node nhận đủ ba REPLY mới vào miền găng để đọc lại ghế và lưu vé. Sau khi commit, nó gửi các REPLY đã hoãn. Ba yêu cầu sau vào lần lượt nhưng phát hiện ghế đã bán. Vì vậy chỉ một vé được tạo."

## 4. Câu hỏi phản biện dự kiến

**Tại sao dùng RA thay vì database lock?** RA là đối tượng nghiên cứu, điều phối phân tán giữa 4 tiến trình. UNIQUE và transaction vẫn bảo vệ dữ liệu; sandbox + trace đo tác dụng RA độc lập.

**Laptop 5 vừa Monitor, vừa Storage Gateway, lại nhận đăng ký IP của 4 Node lúc kết nối — vậy có phải server trung tâm điều phối không?** Không! Kiến trúc tách bạch **Control Plane (100% phân tán P2P trên 4 Laptop đặt vé cổng `:8080`)** khỏi **Shared Resource Layer trên Laptop 5 (`:8090`)**. Laptop 5 đóng 3 vai trò hoàn toàn thụ động: (1) danh bạ Service Discovery nhẹ (`/internal/cluster/register`) giống DNS/Consul chỉ trao đổi IP lúc mới nối mạng; (2) `storage_api` chỉ thay việc mở cổng SQL `5432` ra LAN để đọc/ghi PostgreSQL `127.0.0.1`, tuyệt đối **không** giữ hàng đợi, **không** khóa lock, **không** cấp quyền CS hay gửi `REPLY`; (3) `collector` thu thập log (có thể tắt riêng qua `ingest-toggle` ở `TC11`). Bằng chứng rõ nhất là chế độ **`RA_OFF` / Sandbox (`TC17`/`TC18`)**: khi tắt RA, 4 máy gọi song song lên chính `storage_api` Laptop 5 vẫn xảy ra **Double Booking (`4/4` trùng ghế)** → chứng minh quyền loại trừ tương hỗ nằm hoàn toàn ở Ricart–Agrawala trên 4 máy!

**Tại sao 5 laptop nhưng N=4?** Laptop 5 không gửi/nhận REPLY để xin CS, nên chỉ có 4 participant; `2 × (4 - 1) = 6` thông điệp logic/lượt.

**Hai Node đều HELD có sai không?** Chỉ sai nếu cùng resource. Hai ghế hoặc hai suất khác nhau có thể HELD song song.

**Nếu timestamp bằng nhau?** So sánh Node ID duy nhất; ID nhỏ ưu tiên khi hai yêu cầu cạnh tranh cùng timestamp.

**Nếu một Node bị crash ở trạng thái RELEASED / WANTED / HELD hoặc chia mạng thì sao?** Trong chế độ RA nguyên bản (`STRICT_RA`, tắt Heartbeat), yêu cầu mới sẽ bị chặn ở `2/3 REPLY` (ưu tiên safety hơn availability). Để khắc phục 4 kịch bản A, B, C, D mà **không gây Split-Brain**, nhóm bổ sung chế độ **`FD_LEASE`** kết hợp: (1) **Outbox Timeout & Retry + `DecisionCache`** cho mất gói tin (D1); (2) **Heartbeat Failure Detector (chỉ bật trong `FD_LEASE`) + Majority Epoch ($\ge 3/4$)** để loại 1 nút chết một cách đồng thuận (A, C và Partition `3–1` ở D2 — cụm thiểu số tự khóa `PARTITION_BLOCKED`; nếu 2 máy sập hoặc phân mảnh `2–2` thì cả hai phía $< 3/4$ tự khóa an toàn theo định lý CAP); (3) **CS Lease TTL (`5s`) + Fencing Token tại PostgreSQL + `idle_in_transaction_session_timeout`** để thu hồi CS an toàn và chặn zombie write khi nút crash ngay trong CS (B); và (4) **Giao thức Tái gia nhập động 4 bước (`JOIN` → `JOIN_ACK` + gửi bù `REQUEST` khi `WANTED` → đồng bộ Lamport Clock $C_k = \max(C_k, C_i) + 1$ & `is_synced = true` khi đủ đa số → xử lý False Positive Timeout bằng hồi phục ngầm cùng epoch hoặc `REJOIN_REQUIRED` khác epoch)** để nút hồi sinh hòa nhập lại mà không chen ngang CS. Tuyệt đối không dùng timeout đơn lẻ trên 1 nút vì sẽ gây Split-Brain.

**Có phải hệ thống database phân tán?** Không; tính phân tán nằm ở điều phối RA. PostgreSQL dùng chung là giới hạn; replication và consensus là hướng mở rộng.

**RA có chống double booking tuyệt đối không?** Khi mọi writer tuân thủ RA, membership cố định, transaction đúng và không mất state giữa phiên, loại trừ tương hỗ theo resource. Database constraint là lớp phòng vệ bổ sung.

**Làm sao biết CS không overlap?** Test oracle kiểm soát được interval; LAN dùng trace nhân quả, matching message IDs và ENTER/EXIT. Thiếu log thì không kết luận chắc chắn.

**Tại sao Rust?** Tokio hỗ trợ async I/O, Rust có ownership và type safety giúp quản lý trạng thái đồng thời; tuy nhiên Rust không tự chứng minh protocol phân tán đúng.

## 5. Dàn ý báo cáo

1. Giới thiệu, mục tiêu và bài toán double booking.
2. Lý thuyết hệ phân tán, Lamport Clock, RA; giả định, safety/liveness, complexity.
3. Phân tích yêu cầu và kiến trúc 5 máy (4 Node + 1 Monitor), protocol, dữ liệu.
4. Thiết kế và hiện thực Rust/Frontend/Monitor.
5. Triển khai LAN, test matrix, phương pháp đo và kết quả thực tế.
6. Đánh giá: ưu/nhược, database tập trung, lỗi mạng, giới hạn telemetry.
7. Kết luận, hướng mở rộng và tài liệu tham khảo.

Phụ lục: config mẫu không chứa mật khẩu, API JSON, log/CSV, lệnh chạy, phân công nhóm.

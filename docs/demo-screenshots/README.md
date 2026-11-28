# Thư viện Hình ảnh Demo — Distributed Cinema (Ricart–Agrawala)

Bộ 17 ảnh chụp độ phân giải cao (`2880×1620`, tỉ lệ `16:9` 2x Retina, **nền sáng chuẩn in báo cáo — Print-Friendly Light Mode** để in màu lẫn in đen trắng đều sắc nét, không bết mực) từ giao diện `100vh` không cuộn trang [ui-demo-preview.html](../ui-demo-preview.html).

## Danh sách hình ảnh theo kịch bản

| # | Tệp ảnh | Nội dung & Trạng thái minh họa |
|---|---|---|
| 01 | `01-monitor-overview-idle.png` | **Laptop 5 (Monitor + Storage Gateway):** trạng thái cụm khởi tạo sạch (`4/4` Online, Full-Mesh `12/12`, Live Seat Map, đồ thị 2 tầng P2P `:8080` vs Storage `:8090` → PG `127.0.0.1`). |
| 02 | `02-booking-client-node1.png` | **Laptop 1–4 (Booking Client — Node 1):** chọn 3 suất chiếu kèm poster SVG offline, lưới ghế, tiến độ 3 chip `REPLY` peer, bảng `LocalRaLog` 4 cột và thanh tự giả lập sự cố cục bộ. |
| 03 | `03-cluster-5-laptops-live.png` | **Toàn cảnh 5 Laptop Live:** 4 máy Booking ngang hàng + 1 Laptop 5 Monitor & Storage Gateway. |
| 04 | `04-cs-lease-config-modal.png` | **Popup `⚙️ CS & Lease TTL`:** tự chỉnh thời gian giữ CS (`0s` tốc độ thật đến `60s`), chế độ giữ tay `MANUAL_HOLD`, `T_lease` và ghi đè riêng từng Node. |
| 05 | `05-tc01-single-booking-held.png` | **TC01 — 1 máy đặt ghế trống:** Node 1 gom đủ `3/3 REPLY`, vào `HELD` với gói xanh bay về Storage Gateway `:8090` → PG `127.0.0.1`. |
| 06 | `06-tc02-4-nodes-contention.png` | **TC02 — 4 máy bấm cùng lúc tranh 1 ghế:** máy có `(ts, id)` nhỏ nhất vào `HELD` (vòng xanh lá), 3 máy còn lại `WANTED` (vòng vàng xoay + nhãn `(ts,id)`), chuỗi ưu tiên & log `DEFER`. |
| 07 | `07-tc03-4-nodes-4-seats-parallel.png` | **TC03 — 4 máy đặt 4 ghế khác nhau (`D01–D04`):** cả 4 máy vào `HELD` song song chứng minh RA tách độc lập theo từng resource `(showtime_id, seat_id)`. |
| 08 | `08-scenario-a-crash-released-fd.png` | **Kịch bản A (`FD_LEASE`) — 1 máy sập khi `RELEASED`:** Heartbeat FD phát hiện `SUSPECTED_DEAD`, đa số `3/4 ≥ 3` tăng Epoch 2, đổi mẫu số `REPLY` thành `2/2` để đặt vé thông suốt. |
| 09 | `09-scenario-a-crash-released-strict.png` | **Kịch bản A (`STRICT_RA` đối chứng):** 1 máy sập khiến yêu cầu mới kẹt `BLOCKED` ở `2/3 REPLY` (chứng minh hạn chế của RA nguyên bản 1981). |
| 10 | `10-scenario-b-crash-held-fd.png` | **Kịch bản B (`FD_LEASE`) — Máy đang `HELD` bị sập:** hiển thị `CRASHED_HELD`, đồng hồ `CS Lease TTL` đếm ngược trước khi thu hồi CS + Fencing Token chống zombie write. |
| 11 | `11-scenario-c-crash-wanted-fd.png` | **Kịch bản C (`FD_LEASE`) — Máy đang `WANTED` bị sập:** loại máy sập qua Epoch 2 (`3/4 ≥ 3`), giải phóng máy đang bị hoãn (`2/2`) vào CS an toàn. |
| 12 | `12-scenario-d1-lag-packet-loss.png` | **Kịch bản D1 — Lag / Packet Loss:** kích hoạt Outbox Retry giữ nguyên `message_id` + `DecisionCache` chống đếm trùng. |
| 13 | `13-scenario-d2-partition-3-1-fd.png` | **Kịch bản D2 (`FD_LEASE`) — Chia mạng Partition `3–1`:** Full-Mesh còn `6/12`, cụm đa số `{N1,N2,N3}` (`3/4 ≥ 3`) sang Epoch 2 tiếp tục phục vụ (`2/2`), cụm thiểu số `{N4}` tự khóa `PART_LOCK` chống Split-Brain. |
| 14 | `14-scenario-e-dynamic-rejoin.png` | **Kịch bản E (`FD_LEASE`) — Dynamic Re-join 4 bước:** `JOIN` → `JOIN_ACK` (gửi bù `REQUEST` nếu đang `WANTED`) → nâng Epoch 3 & đồng bộ Lamport Clock (`3/3`) → bật `is_synced=true`. |
| 15 | `15-scenario-f-false-positive-lag.png` | **Kịch bản F (`FD_LEASE`) — False Positive Lag:** chặn gói `REQUEST` thuộc Epoch 1 cũ khi Epoch 2 đang `HELD`, trả `REJOIN_REQUIRED` ép đồng bộ lại. |
| 16 | `16-sandbox-tc17-ra-off-double-booking.png` | **Sandbox `TC17` (Tắt RA):** 4 máy gọi song song `/internal/storage/sandbox-book` gây **4/4 trùng ghế (Double Booking)** → chứng minh Laptop 5 chỉ lưu trữ thụ động, không khóa CS. |
| 17 | `17-manual-hold-booking-client.png` | **Chế độ `MANUAL_HOLD` trên Booking Client:** Node 1 đứng yên trong `HELD`, hiển thị nút `✅ Commit & Thoát CS`, 3 chip `N? ✓ REP` và bảng `LocalRaLog` chi tiết. |

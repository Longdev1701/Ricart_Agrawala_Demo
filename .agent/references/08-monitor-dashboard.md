# 08 — Monitoring Dashboard cho laptop 5

## 1. Bố cục màn hình chính

```text
┌─────────────────────────────────────────────────────────────────────┐
│ DISTRIBUTED CINEMA MONITOR | Run: demo-001 | LIVE | [Resource ▼]    │
├─────────────┬──────────────┬─────────────┬─────────────┬──────────────┤
│ Online 4/4  │ REQUEST 12   │ REPLY 9     │ HELD 1      │ Wait 3       │
├────────────────────────────────────┬────────────────────────────────┤
│ NETWORK TOPOLOGY (4 Node full mesh)│ NODE STATUS                    │
│          N1 ─────── N2             │ ID | Clock | TS | Reply |State│
│          │  \   /   │              │ N1 | ...   | ...| ...   |...  │
│          N4 ─────── N3             │ Pending / Deferred / IP       │
├────────────────────────────────────┴────────────────────────────────┤
│ CRITICAL SECTION / RESOURCE: SHOW101:A05                            │
│ N2 [HELD] → N4 [WAIT] → N1 [WAIT] → N3 [WAIT]                       │
│ (thứ tự ưu tiên quan sát, không phải hàng đợi điều phối)             │
├────────────────────────────────────┬────────────────────────────────┤
│ LIVE EVENT LOG                     │ BOOKING RESULTS / METRICS      │
│ N1 → N2 REQUEST (5,1)              │ 1 success / 3 waiting          │
│ N2 DEFER REPLY N1                  │ Mutual exclusion: Observing   │
└────────────────────────────────────┴────────────────────────────────┘
```

Có thể tách timeline và test controls thành tab riêng. Thiết kế bố cục gọn **Bento 3 cột trong đúng `100vh` (không cần cuộn trang)** khi chiếu lên máy chiếu hoặc màn hình `1366×768` (chỉ khung `Live Event Log` cuộn nội bộ); font chữ tối thiểu dễ đọc, màu sắc nhất quán với Booking Client.

## 2. Các panel và nguồn dữ liệu

| Panel | Thông tin cần hiển thị |
|---|---|
| Summary | số Node online (`4/4`), REQUEST/REPLY duy nhất, HELD theo resource, pending, kết quả |
| Live Seat Map (Storage DB + RA) | lưới ghế `A01–E08` của suất chiếu đang chọn: đổi màu realtime `Trống` → `WANTED` (liệt kê các Node đang tranh) → `HELD` (Node giữ CS) → `SOLD` (đẩy ngay qua WebSocket khi `storage_api` commit PostgreSQL nội bộ) |
| Cluster Connectivity Matrix | bảng kiểm tra kết nối 5 máy: `Monitor ↔ 4 Node` (hiện `CHỜ` khi máy chưa đăng ký, `ALIVE` + RTT `/health` + khớp `run_id` khi đã kết nối), `Storage API ↔ PG 127.0.0.1`, ma trận full-mesh `4×4` (12 hướng từ `peer_health`), nút copy **`📡 IP: <IP_LAN>:8090`** trên thanh trên cùng để 4 laptop kia kết nối vào, và nút **"Check"** |
| Topology | 4 Node, IP, trạng thái, mũi tên REQUEST/REPLY theo message ID |
| Node details | clock, request_ts, active ID, resource, 3 peer, deferred list, last heartbeat |
| Resource explorer | ghế/suất, Node đang giữ, yêu cầu đang chờ, cặp ưu tiên |
| Event log | loại event, sender/receiver, clock, node_seq, message_id, resource |
| Sequence diagram | 4 lifeline, nối SEND/RECEIVE theo message_id |
| CS timeline | ENTER/EXIT theo request_id và resource, thứ tự nhân quả |
| Booking results | request_id, Node, ghế, trạng thái, lý do |
| Metrics | wait time, CS duration, message count, số retry, success/reject/error |
| Demo Control & Reset | chọn 3 chế độ thống nhất toàn cụm (**⚡ Tắt RA `RA_OFF`** vs **📘 RA Thường `STRICT_RA`** vs **🛡️ RA + FD/Lease `FD_LEASE`**), nút **`⚙️ CS & Lease`** mở popup tự cấu hình `cs_mode` (`AUTO` với `cs_hold_ms` tự nhập từ `0s` chạy thật đến `60s`, hoặc `MANUAL_HOLD` giữ tay kèm nút **`✅ Commit & Thoát CS`** ngay trên thanh trạng thái CS), tự chỉnh `T_lease` (`lease_ttl_ms`) & cấu hình riêng cho từng Node, nút **"🔄 Áp dụng & Reset cụm (New Run ID)"** fan-out `POST /internal/demo/reset` tới 4 Node (không cần tắt mở terminal), export CSV/JSONL |

## 3. Màu sắc và tương tác

Xám = RELEASED, vàng = WANTED, xanh lá = HELD, đỏ = offline/lỗi, xanh dương = truyền REQUEST, tím = REPLY. Offline là tình trạng kết nối, không phải trạng thái RA. Không thay trạng thái HELD thành RELEASED chỉ vì heartbeat timeout. Chọn resource để tô đường truyền liên quan; filter theo Node, type và request ID; có pause hiển thị/replay để quan sát (không pause thuật toán).

## 4. Collector và WebSocket

- Node gửi event bất đồng bộ; Monitor gán `ingest_seq` để phân trang, dedup theo `event_id`. Lưu JSONL nguyên tử dưới `log_file_lock` (mỗi sự kiện trọn 1 dòng JSON hợp lệ, tránh chồng dòng khi 4 Node gửi song song) theo `run_id`.
- WebSocket gửi snapshot + delta (xử lý `RecvError::Lagged` bằng `continue` để không bao giờ treo im lặng khi tab lag); client reconnect dùng snapshot và watermark, tránh hiển thị event cũ như event mới. Khi Reset cụm (`POST /api/demo/reset`), Monitor khởi tạo `RunProjection` mới **trước** khi fan-out tới 4 Node để giữ trọn 4 dòng `DEMO_SESSION_RESET`.
- Heartbeat FD **tắt mặc định ở `STRICT_RA`/`RA_OFF` (`HB: OFF`) và chỉ khởi động khi chuyển sang `FD_LEASE`** (mỗi `1s`, sau `3–5s` không có heartbeat đánh dấu suspected offline, tự bật nút **`💓 HB: ON`** trên Live Event Log với buffer riêng 24 dòng gần nhất để không làm trôi log RA/DB; **không** tự đổi trạng thái `HELD` thành `RELEASED`). Ping `/health` riêng để phân biệt Monitor không nhận log với Node thực sự mất kết nối.
- Monitor tách rõ 2 module độc lập trên Laptop 5 (`:8090`): `collector` nhận telemetry (có thể bật/tắt riêng để test `TC11`) và `storage_api` nối nội bộ PostgreSQL `127.0.0.1` (stateless, không giữ hàng đợi hay khóa điều phối). Laptop 5 tuyệt đối không gửi `REPLY` và không cấp quyền CS.
- Có thể dùng synthetic delay 200–500ms cho message hoặc CS trong test mode. Không dùng animation UI làm bằng chứng tốc độ mạng thật.

## 5. Kiểm chứng loại trừ tương hỗ (thuật toán DAG Happens-Before)

Không dựa vào thứ tự event đến Monitor hoặc timestamp đồng hồ vật lý (`local_time`) giữa các laptop. Log có thể chậm, mất, hoặc đến sai thứ tự.

1. **Kiểm tra tính đầy đủ của trace:** kiểm tra `node_seq` liên tục (không gap `1..k` trên mỗi Node), không có `TELEMETRY_DROPPED`, `event_id` duy nhất, matching SEND/RECEIVE theo `message_id` và đủ cặp `ENTER_CS`/`EXIT_CS` cho mỗi `request_id` đã hoàn tất. Nếu thiếu log, thu thập bổ sung từ spool JSONL cục bộ; nếu vẫn thiếu → đánh dấu **`INCONCLUSIVE`**.
2. **Dựng đồ thị nhân quả có hướng (DAG):**
   - **Đỉnh (Node):** mỗi event xác định bằng cặp `(node_id, node_seq)`.
   - **3 loại cạnh có hướng:**
     1. *Cạnh nội bộ cùng Node:* `(n, s) -> (n, s + 1)` với mọi sự kiện liên tiếp trên cùng Node `n`.
     2. *Cạnh gửi REQUEST:* `REQUEST_SENT(msg_id) -> REQUEST_RECEIVED(msg_id)`.
     3. *Cạnh gửi REPLY:* `REPLY_SENT(msg_id) -> REPLY_RECEIVED(msg_id)`.
   - *Lưu ý quan trọng cho trường hợp không defer:* Nếu N1 thoát CS mà không có ai đang chờ, sau đó N2 mới xin vào CS, đường đi nhân quả vẫn tồn tại qua chuỗi: `EXIT_CS(N1) -> ... (node_seq tăng trên N1) -> REQUEST_RECEIVED(N1) -> REPLY_SENT(N1) -> REPLY_RECEIVED(N2) -> ENTER_CS(N2)`. Vì vậy Node bắt buộc phải phát đầy đủ `REQUEST_RECEIVED`, `REPLY_SENT`, `REPLY_RECEIVED`, `ENTER_CS`, `EXIT_CS` với `message_id` khớp nhau.
3. **Kiểm tra tuần tự hóa bằng BFS/DFS Reachability:**
   - Với mọi cặp phiên CS khác nhau `(A, B)` trên **cùng một `resource`**, chạy BFS/DFS trên DAG để kiểm tra:
     - Có đường đi `EXIT_CS(A) ~> ENTER_CS(B)` **HOẶC** `EXIT_CS(B) ~> ENTER_CS(A)` không?
   - Lưu ý: `clock(A) < clock(B)` **không** tự chứng minh happens-before; phải tồn tại đường đi thật trong DAG.
4. **Quy tắc kết luận trạng thái Dashboard:**
   - `OBSERVING`: phiên đang chạy hoặc còn CS chưa có `EXIT_CS`.
   - `PASS`: trace đầy đủ (không gap `node_seq`, không `TELEMETRY_DROPPED`) và mọi cặp CS cùng resource đều có đường đi nhân quả rõ ràng. *(PASS thực nghiệm không thay thế chứng minh lý thuyết.)*
   - `INCONCLUSIVE`: có gap `node_seq`, có `TELEMETRY_DROPPED`, thiếu cặp SEND/RECEIVE hoặc không đủ bằng chứng nối cạnh.
   - `FAIL`: trace đầy đủ hợp lệ nhưng phát hiện chu trình vi phạm hoặc hai CS cùng resource đồng thời có bằng chứng chồng lấn xác định (hoặc trong in-memory oracle có `max_concurrent_cs(resource) > 1`).

## 6. Chỉ số đo

- `wait_ms` = `mono_ms(ENTER_CS) - mono_ms(REQUEST_CREATED)` (đo bằng trường `mono_ms` monotonic của **cùng Node**, tuyệt đối không trừ `local_time` giữa 2 máy).
- `cs_ms` = `mono_ms(EXIT_CS) - mono_ms(ENTER_CS)` trên cùng Node.
- Logical count = số `message_id` RA duy nhất gửi, tách `REQUEST`/`REPLY`; retry count (cùng `message_id`) đo riêng.
- Latency: đo RTT HTTP hoặc round trip `REQUEST -> REPLY`; không gọi đó là độ trễ một chiều (`REPLY` có thể bị defer).
- Thống kê p50/p95 khi có đủ mẫu; lưu raw CSV/JSONL, số mẫu, cấu hình delay và `run_id`.

## 7. Nghiệm thu

- [ ] Monitor nhận event thật từ đủ 4 máy qua LAN.
- [ ] Panel **Live Seat Map** hiển thị chính xác ghế đổi trạng thái realtime (`Trống` → `WANTED` → `HELD` → `SOLD`) khi 4 máy cùng đặt vé.
- [ ] Panel **Cluster Connectivity Matrix** hiển thị đúng ma trận `4×4` (12/12 hướng), RTT `/health` và trạng thái `Node ↔ DB` của cả 4 máy.
- [ ] Filter theo resource, xem cặp ưu tiên và deferred đúng.
- [ ] Nhận log đảo thứ tự không làm báo vi phạm sai.
- [ ] Monitor down rồi bật lại: Node vẫn tiếp tục nếu DB còn; Dashboard chỉ rõ khoảng log bị thiếu.
- [ ] Export trace và kết quả phục vụ báo cáo.

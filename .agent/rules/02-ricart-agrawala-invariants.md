---
trigger: always_on
description: Các bất biến bắt buộc của thuật toán Ricart-Agrawala theo tài nguyên, Lamport Clock, mô hình đồng thời 2 lớp, dedup và xử lý lỗi trong Rust.
---

# Bất biến thuật toán Ricart–Agrawala & Đồng thời

Mọi mã nguồn liên quan đến `ra-core`, `node`, `transport`, `booking` và test harness phải tuân thủ tuyệt đối các bất biến sau.

## 1. Phạm vi tài nguyên & Thông điệp

- Một instance logic RA cho mỗi `ResourceId { showtime_id: i64, seat_id: i64 }`. Cả 4 Node thuộc mọi instance ($N = 4$).
- Mỗi lượt xin vào CS cần `2 * (N - 1) = 6` thông điệp logic (`3 REQUEST` + `3 REPLY`, không có thông điệp `RELEASE` riêng; thoát CS bằng cách gửi các `REPLY` đã trì hoãn).
- Không tính HTTP 2xx ACK, heartbeat, telemetry hay packet retry vào số thông điệp RA logic.
- Khác resource hoàn toàn độc lập: đang `HELD` ghế A05 vẫn trả lời `REPLY` ngay cho ghế A06 nếu đang `RELEASED` A06.

## 2. Lamport Clock & Ưu tiên

- Mỗi Node có **một** Lamport Clock `u64` chung toàn tiến trình, khởi đầu `0` khi mở phiên `run_id` mới.
- Sự kiện cục bộ / gửi: `clock += 1`. Nhận message mới hợp lệ: `clock = max(clock, msg.clock) + 1`.
- **Quy ước broadcast `REQUEST` (thống nhất duy nhất):** khi tạo local request, gọi `request_ts = tick()` **đúng một lần** và coi việc phát 3 `REQUEST` tới 3 peer là **một sự kiện gửi logic duy nhất** — cả 3 gói `REQUEST` và mọi lần retry đều mang chung `request_ts` và `clock = request_ts`. Không tăng `clock` riêng cho từng peer khi gửi cùng một yêu cầu và không ghi đè `request_ts`.
- So sánh ưu tiên theo cặp lexicographic `(request_ts, node_id)`: **cặp nhỏ hơn có ưu tiên cao hơn**. Tuyệt đối không dùng đồng hồ vật lý (wall clock) để cấp quyền.
- Cập nhật clock và chuyển trạng thái `RELEASED -> WANTED` phải **nguyên tử** dưới lock/actor của `EngineState`, không để handler `REQUEST` xen vào giữa.

## 3. Máy trạng thái & Quy tắc `should_defer`

Trạng thái mỗi resource: `RELEASED` (mặc định) → `WANTED` → `HELD` → `RELEASED`.

| Trạng thái cục bộ (cùng resource) | Điều kiện | Hành động khi nhận `REQUEST` |
|---|---|---|
| `RELEASED` | bất kỳ | Gửi `REPLY` ngay |
| `HELD` | cùng resource | `DEFER` (trì hoãn) |
| `WANTED` | `(own_ts, own_id) < (in_ts, in_id)` | `DEFER` |
| `WANTED` | `(in_ts, in_id) < (own_ts, own_id)` | Gửi `REPLY` ngay |

## 4. Đồng bộ 2 lớp & Tránh deadlock/race

1. **`EngineState` (ngắn hạn, không I/O):** chứa `clock`, `HashMap<ResourceId, ResourceState>`, decision cache và outbox logic. Bảo vệ bằng mutex ngắn hoặc actor duy nhất. **Tuyệt đối không `await` HTTP, DB hoặc Monitor khi đang giữ `EngineState` lock.** Các hàm `begin`, `on_request`, `on_reply`, `try_enter`, `finish` trả về `Vec<Action>` thuần để tầng ngoài thực thi.
2. **`local_gate[resource]` (`Arc<tokio::sync::Mutex<()>>`):** chỉ serialize các booking cục bộ cùng resource. Handler `/internal/ra/request` và `/internal/ra/reply` **tuyệt đối không** lấy `local_gate`.
3. **Tránh lost wakeup:** khi chờ đủ 3 `REPLY` (hoặc `len(active_nodes) - 1` ở `FD_LEASE`), dùng `watch`/`oneshot` hoặc kiểm tra điều kiện dưới lock trước khi await (vì `REPLY` có thể đến trước khi task bắt đầu chờ).

## 5. Deduplication, Identity & An toàn khi lỗi

- **Không dùng biến đếm nguyên đơn thuần cho REPLY:** phải lưu `pending: HashSet<NodeId>` (hoặc `received_replies: HashSet<NodeId>`). Chỉ vào `HELD` khi có đủ **3 peer khác nhau** (`len(active_nodes) - 1` ở `FD_LEASE`) khớp `run_id`, `resource` và `active_request_id`.
- **Decision cache:** cache theo `(run_id, sender_id, request_id, resource)` với giá trị `DecisionEntry::{Deferred(DeferredRequest), Granted(RaReply)}`. Khi quyết định `GRANTED` (ngay lập tức hoặc lúc thoát CS), lưu **nguyên bản `RaReply` gốc** (giữ cố định `message_id`, `clock`, `in_reply_to`). Khi nhận duplicate `REQUEST` (do retry), replay đúng bản `RaReply` đã lưu hoặc giữ `DEFERRED` — không tái đánh giá và không sinh `message_id` mới.
- **Retry giữ nguyên `message_id`:** HTTP 2xx từ `/internal/ra/request` chỉ là ACK tiếp nhận, **không bao giờ** tính là `REPLY`.
- **Timeout, Failure Detector (Heartbeat) & CS Lease (`FAULT_MODE`):**
  - **`RA_OFF` (Tắt RA — Sandbox `TC17`):** bỏ qua hoàn toàn vòng lặp RA và Heartbeat để đối chứng lỗi ghi trùng.
  - **`STRICT_RA` (RA nguyên bản):** **không chạy Heartbeat FD**; sau ngưỡng chờ (vd `5s`), cập nhật trạng thái nghiệp vụ thành `BLOCKED` nhưng **vẫn giữ `WANTED`** và tiếp tục retry; **không tự bỏ peer**, không vào CS khi thiếu `REPLY` (dùng để chứng minh điểm yếu Kịch bản A, B, C, D2).
  - **`FD_LEASE` (Chế độ chịu lỗi — Timeout + Heartbeat FD + Majority Epoch + Lease + Fencing Token):**
    1. **Outbox Timeout & Retry (D1 — Packet Loss):** timeout ngắn (`1.5s–2s`/lần) + retry giữ nguyên `message_id` + `DecisionCache` replay `RaReply` gốc.
    2. **Heartbeat Failure Detector (chỉ chạy khi bật `FD_LEASE`):** 4 Node trao đổi heartbeat định kỳ (`1s`/lần); quá `T_suspect` (vd `3s–4s`) không nhận được thì đánh dấu `SUSPECTED_DEAD`. **Tuyệt đối không cho 1 nút đơn phương bỏ peer khi hết timeout** (chống Split-Brain).
    3. **Majority Epoch / View Change ($\ge \lfloor N/2 \rfloor + 1 = 3/4$):** chỉ khi đạt **đa số $\ge 3$ nút sống** cùng xác nhận $P_k$ chết, cụm mới tăng `epoch += 1` và cập nhật `active_members` mới (loại $P_k$). Mọi gói tin mang `epoch` cũ bị từ chối ngay; cụm thiểu số ($< 3/4$, vd 1 máy bị tách ở Partition `3–1` hoặc cả hai phía ở Partition `2–2` / khi 2 máy sập) tự khóa `PARTITION_BLOCKED` để giữ Safety.
    4. **CS Lease (TTL) + Fencing Token (B — Sập khi `HELD`):** mỗi lượt `HELD` có thời hạn tối đa `T_lease` (vd `5s`) và mang `fencing_token = (epoch << 36) | (request_ts << 4) | node_id` (tăng nghiêm ngặt theo Total Order `(epoch, request_ts, node_id)`, không bao giờ trùng kể cả khi 2 máy trùng `request_ts` trong cùng `epoch`). Nếu nút nghi chết có thể đang `HELD`, cụm chờ tối đa `T_lease` hết hạn trước khi cấp CS ở `epoch` mới. PostgreSQL kiểm tra `fencing_token > last_fencing_token` để chặn tuyệt đối zombie write + đặt `idle_in_transaction_session_timeout = '5s'` tự rollback transaction treo.
- **Lỗi DB không rõ outcome khi COMMIT:** trong `STRICT_RA` không release mù; trong `FD_LEASE` nếu quá `T_lease` phải dừng ghi và để `fencing_token` bảo vệ toàn vẹn.
- **Rejoin sau Crash/Restart — Giao thức Tái gia nhập động (`Dynamic Re-join Protocol` trong `FD_LEASE`):**
  - Trong `STRICT_RA`: không cho Node vừa restart tự tham gia lại; phải dừng & reset phối hợp sang `run_id` mới.
  - Trong `FD_LEASE`, nút hồi sinh $P_k$ bắt buộc đi qua 4 bước:
    1. **Cô lập & `JOIN`:** khởi tạo `RELEASED`, xóa sạch `deferred_queue` cũ, đặt `is_synced = false` (cấm xin CS ngay), phát `JOIN(k)` tới toàn bộ danh sách peer cấu hình.
    2. **`JOIN_ACK` & gửi bù `REQUEST`:** mỗi nút sống $P_i$ thêm lại $k$ vào `active_nodes` (nâng `epoch`), nếu $P_i$ đang **`WANTED`** thì **gửi bù `REQUEST(req_ts_i, i)`** tới $P_k$ để $P_k$ không chen ngang CS, rồi trả `JOIN_ACK(i, epoch, clock_i, active_nodes)`.
    3. **Đồng bộ Clock & mở khóa:** $P_k$ cập nhật $C_k = \max(C_k, C_{\text{nhận\_được}}) + 1$, đồng bộ `active_nodes` & `epoch`, và chỉ bật **`is_synced = true`** khi đã nhận đủ `JOIN_ACK` từ **đa số thành viên sống** ($\ge \lfloor N/2 \rfloor + 1 = 3$ hoặc toàn bộ `active_nodes` hiện tại, chống split-brain khi mạng còn phân mảnh).
    4. **Vận hành động:** mọi nút tính số phiếu cần theo `len(active_nodes) - 1`. Vì $C_k$ đã bắt kịp, yêu cầu mới của $P_k$ luôn xếp hàng công bằng phía sau.
  - **Xử lý False Positive Timeout (mạng lag tạm thời):**
    - Nếu $P_k$ mới ở mức `SUSPECTED` (cùng `epoch` hiện tại) mà gói tin đến: tự động phục hồi `SUSPECTED -> ALIVE`; nếu $P_i$ đang `HELD` thì đưa $P_k$ vào `deferred_queue` bình thường.
    - Nếu $P_k$ đã bị loại ở `epoch` cũ (`msg.epoch < current_epoch`): $P_i$ **từ chối cấp `REPLY` cho `epoch` cũ** và trả `REJOIN_REQUIRED(current_epoch, clock_i, active_nodes)` để ép $P_k$ hủy yêu cầu cũ, quay về Bước 1 (`JOIN`) đồng bộ lại (và PG `resource_fencing` chặn mọi zombie write nếu $P_k$ ghi trễ).

# 03 — Thuật toán Ricart–Agrawala theo tài nguyên

## 1. Nguyên lý

RA nguyên bản là thuật toán loại trừ tương hỗ theo quyền, với REQUEST và REPLY. Đồ án áp dụng một instance logic RA cho mỗi `(showtime_id, seat_id)`; 4 Node đều là thành viên của mọi instance ($N = 4$). Đây là mở rộng phạm vi tài nguyên, không phải thuật toán đồng bộ nhiều ghế trong một giao dịch.

Mỗi lượt xin vào CS cần `2 × (N − 1)` thông điệp logic; N = 4 nên cần 3 REQUEST và 3 REPLY, tổng 6. Không có thông điệp RELEASE riêng: khi ra khỏi CS, gửi các REPLY đã trì hoãn. Không tính HTTP ACK, heartbeat, telemetry, retry.

## 2. Lamport Clock và thứ tự ưu tiên

- Một clock `u64` chung cho mỗi Node, bắt đầu 0 khi mở phiên mới.
- Sự kiện cục bộ/gửi: `clock += 1`; nhận message mới hợp lệ: `clock = max(clock, message.clock) + 1`.
- **Quy ước broadcast `REQUEST` (thống nhất duy nhất):** khi tạo yêu cầu, lấy `request_ts = tick()` đúng một lần và coi việc gửi 3 `REQUEST` tới 3 peer là **một sự kiện broadcast logic duy nhất** — cả 3 gói `REQUEST` và mọi lần retry đều mang chung `request_ts` và `clock = request_ts`. Không tăng `clock` riêng cho từng peer khi gửi cùng một yêu cầu và không thay đổi `request_ts`.
- So sánh lexicographic `(request_ts, node_id)`; cặp nhỏ hơn ưu tiên cao hơn. Không dùng đồng hồ Windows để cấp quyền.
- Serialize cập nhật clock và thay đổi trạng thái qua lock hoặc actor; không để handler REQUEST xen vào giữa việc lấy timestamp và đánh dấu WANTED.

## 3. Trạng thái mỗi Node / mỗi Resource ID

```mermaid
stateDiagram-v2
    [*] --> RELEASED
    RELEASED --> WANTED: tạo local request
    WANTED --> HELD: đủ 3 REPLY hợp lệ
    HELD --> RELEASED: hoàn tất DB và thoát CS
    WANTED --> RELEASED: hủy an toàn (mở rộng)
```

| Trạng thái | Ý nghĩa |
|---|---|
| RELEASED | Không tranh chấp tài nguyên |
| WANTED | Có request cục bộ đang chờ quyền |
| HELD | Đã đủ quyền, có thể thao tác DB |

Dữ liệu: active_request_id, request_ts, pending_peers, received_replies (set), deferred_requests (map theo request ID), reply decision cache (dedup).

## 4. Quy tắc nhận REQUEST

Truy xuất trạng thái của đúng resource. Cập nhật clock, sau đó:

| Trạng thái của mình | Điều kiện | Hành động |
|---|---|---|
| RELEASED | bất kỳ | REPLY ngay |
| HELD | cùng tài nguyên | DEFER |
| WANTED | ưu tiên của mình nhỏ hơn cặp đến | DEFER |
| WANTED | cặp đến nhỏ hơn | REPLY ngay |

Khác tài nguyên: quyết định dựa vào instance của tài nguyên đến, không phải trạng thái đang giữ của tài nguyên khác. Ví dụ đang HELD A05 nhưng RELEASED A06 thì trả lời A06 ngay.

```rust
// Minh họa hàm thuần; state được lấy theo đúng resource.
#[derive(Clone, Copy)]
enum State { Released, Wanted, Held }
fn should_defer(state: State, own: Option<(u64, u32)>, incoming: (u64, u32)) -> bool {
    match state {
        State::Released => false,
        State::Held => true,
        State::Wanted => own.expect("WANTED has active request") < incoming,
    }
}
```

## 5. Giả mã xử lý một lượt

```text
book(resource, request_id):
  acquire local per-resource gate (chỉ một local attempt/resource)
  atomically: tick; set WANTED; freeze request_ts; pending = all 3 peers
  enqueue 3 REQUEST (không giữ state lock khi gửi mạng)
  await pending empty (không bỏ peer nếu timeout)
  atomically validate active ID and set HELD, emit ENTER_CS
  run DB transaction; finalize commit/rollback
  atomically emit EXIT_CS; set RELEASED; drain deferred into reply outbox
  publish final booking status; release local gate

on_request(msg):
  validate membership, run_id, recipient, resource, ID
  under state lock:
    if duplicate in decision_cache:
      if cached == GRANTED(saved_reply): enqueue exact saved_reply (giữ nguyên message_id và clock gốc)
      else (cached == DEFERRED): keep deferred; no new decision
    else:
      update clock for new logical message
      if should_defer: cache DEFERRED; store request
      else:
        reply = build_reply(tick(), msg)
        cache GRANTED(reply); enqueue reply
  return HTTP ACK (not RA permission)

on_reply(msg):
  validate active request_id/resource/run_id and peer identity
  under state lock: update clock for new logical message
  remove sender from pending set only once
  signal waiter if all 3 are present
```

REPLY đến muộn hoặc trùng không cấp thêm quyền. Không giữ state lock xuyên qua HTTP, DB hoặc chờ đủ quyền. Outbox retry giữ nguyên message ID; `DecisionCache` lưu **nguyên bản `RaReply` gốc** (gồm `message_id`, `clock`, `in_reply_to`) khi `GRANTED` (dù trả lời ngay hay lúc thoát CS) để mọi lần replay sau duplicate `REQUEST` không sinh `message_id` mới làm sai số đếm thông điệp logic. Việc ghi cache và enqueue là một thay đổi trạng thái logic, tránh mất REPLY do race trong phiên chạy.

## 6. Ví dụ 4 Node cùng đặt A05

Giả sử cả 4 đã tạo WANTED trước khi xử lý các REQUEST cạnh tranh.

| Node | Timestamp | Cặp ưu tiên | Thứ tự |
|---|---:|---|---:|
| 1 | 5 | (5,1) | 3 |
| 2 | 3 | (3,2) | 1 |
| 3 | 7 | (7,3) | 4 |
| 4 | 3 | (3,4) | 2 |

Thứ tự Node 2 → 4 → 1 → 3. Sau khi mọi REQUEST được xử lý, Node 2 đủ 3 REPLY; Node 4 có 2; Node 1 có 1; Node 3 có 0. Node 2 lưu vé thành công, thoát CS và trả lời các yêu cầu đang hoãn. Ba Node còn lại lần lượt vào CS, đọc lại ghế, bị từ chối. Tổng 12 REQUEST và 12 REPLY (24 thông điệp logic) khi hoàn tất cả 4 lượt.

Không hứa thứ tự này cho mọi tình huống thực tế; thứ tự phụ thuộc các request đã được tạo và causal order. Node đang HELD không bị giành quyền bởi yêu cầu mới.

## 7. Lập luận tính đúng đắn

Giả sử hai Node A/B cùng HELD một resource. Mỗi Node phải nhận REPLY của Node kia. Với hai yêu cầu cạnh tranh, Node có cặp ưu tiên nhỏ hơn trì hoãn REPLY cho yêu cầu có cặp lớn hơn cho tới khi thoát CS; nếu đã trả lời trước khi tạo yêu cầu mới, Lamport Clock của yêu cầu mới lớn hơn timestamp đã nhận. Điều này loại trừ khả năng cả hai cùng được quyền cho cùng một lượt cạnh tranh. Lập luận yêu cầu tuân thủ protocol, membership cố định và không quên trạng thái sau crash.

Yêu cầu ưu tiên nhỏ nhất trong các yêu cầu đang chờ cuối cùng nhận được các REPLY khi các CS đang chạy kết thúc và mạng chuyển được thông điệp; không deadlock/starvation trong giả định hoạt động tin cậy, CS hữu hạn và lập lịch công bằng. Không suy diễn bảo đảm tiến triển khi crash hoặc partition.

## 8. Timeout, Failure Detector (Heartbeat), CS Lease & 4 Kịch bản lỗi (A, B, C, D)

Hệ thống hỗ trợ 3 chế độ cấu hình thống nhất (`FAULT_MODE`: `RA_OFF`, `STRICT_RA`, `FD_LEASE`) để đối chứng đầy đủ:

### 8.1. Chế độ `STRICT_RA` (RA nguyên bản 1981 — đối chứng)
**Không chạy Heartbeat FD.** Sau ngưỡng cảnh báo (vd `5s`), hiển thị `BLOCKED` ở tầng nghiệp vụ nhưng vẫn `WANTED`, giữ task và tiếp tục retry. Không cấp quyền thiếu peer, không tự bỏ peer sau timeout. Dùng để tái hiện rõ 4 tình huống treo ở Kịch bản A (sập `RELEASED`), B (sập `HELD`), C (sập `WANTED`), D2 (Partition).

### 8.2. Chế độ `FD_LEASE` (Timeout + Failure Detector Heartbeat + Majority Epoch + CS Lease + Fencing Token)

> **Nguyên tắc chống Split-Brain:** Không bao giờ cho **1 nút đơn lẻ** thấy timeout rồi tự coi peer đã `REPLY`. Việc loại một peer chết bắt buộc phải đi qua **đồng thuận đa số ($\ge \lfloor N/2 \rfloor + 1 = 3/4$)** để tăng `epoch`.

1. **Outbox Timeout & Retry (giải quyết Kịch bản D1 — Packet Loss):**
   - Mỗi lần gửi `REQUEST`/`REPLY` có timeout ngắn (`1.5s–2s`), retry backoff + jitter, giữ nguyên `message_id`. Bên nhận dùng `DecisionCache` để dedup và replay nguyên bản `RaReply` gốc → mất gói tin tạm thời tự hồi phục trong `< 1s` mà không cần đổi `epoch`.
2. **Failure Detector bằng Heartbeat (chỉ bật trong `FD_LEASE`) + Majority Epoch (giải quyết Kịch bản A, C và D2 Partition 3–1):**
   - Các Node gửi `HEARTBEAT` định kỳ (`1s`/lần) tới các peer. Quá `T_suspect` (`3s–4s`) không nhận heartbeat → đánh dấu peer là `SUSPECTED_DEAD`.
   - Nút phát hiện gửi `EPOCH_PROPOSE(new_epoch = epoch + 1, active_members = M \ {P_k})`. Khi nhận đủ **$\ge 3/4$ phiếu đồng ý** từ các nút sống, cụm chuyển sang `new_epoch`:
     - **Kịch bản A (sập `RELEASED`) & C (sập `WANTED` đang defer):** `active_members` mới còn 3 nút sống → nút đang chờ chỉ cần `2/2 REPLY` từ 2 peer sống còn lại → **thoát treo và vào CS bình thường!**
     - **Kịch bản D2 (Network Partition 3–1 `{N1,N2,N3}` vs `{N4}`):** Cụm 3 máy đủ đa số ($\ge 3/4$) chuyển sang `new_epoch` và hoạt động bình thường (`2/2 REPLY`); cụm 1 máy `{N4}` không đủ đa số ($< 3/4$) tự chuyển `PARTITION_BLOCKED` → **0% nguy cơ Split-Brain!** *(Nếu chia `2–2` hoặc 2 Node sập đồng thời thì cả 2 phía đều $< 3/4$ nên tự dừng an toàn theo định lý CAP.)*
   - Mọi `REQUEST`/`REPLY` mang `epoch < current_epoch` đều bị từ chối ngay.
3. **CS Lease (TTL) + Fencing Token (giải quyết Kịch bản B — Sập khi đang `HELD` trong CS):**
   - Quyền `HELD` chỉ có hiệu lực tối đa trong thời hạn **Lease `T_lease = 5s`** (đo bằng monotonic clock cục bộ) và được gắn **`fencing_token = (epoch << 36) | (request_ts << 4) | node_id`** (khớp Total Order `(epoch, request_ts, node_id)`, tăng nghiêm ngặt ngay cả khi 2 máy trùng `request_ts` trong cùng `epoch`).
   - Node giữ CS phải hoàn tất DB transaction trước khi hết `T_lease`; nếu hết `T_lease` mà chưa xong phải tự `ROLLBACK` và thoát CS.
   - Khi $P_k$ bị `SUSPECTED_DEAD` trong lúc đang (hoặc có thể đang) `HELD`: các nút sống đợi đủ **`T_suspect + T_lease`** (bảo đảm Lease của $P_k$ đã hết hạn) rồi mới tăng `epoch` và cấp CS mới với `fencing_token` lớn hơn.
   - Tại PostgreSQL: bật `idle_in_transaction_session_timeout = '5s'` để tự động `ROLLBACK` transaction treo của nút chết, và kiểm tra nguyên tử `fencing_token > last_fencing_token` tại bảng `resource_fencing` để **chặn đứng mọi lệnh ghi trễ (zombie write)** nếu $P_k$ chỉ bị treo mạng/GC rồi tỉnh lại!

### 8.3. Giao thức Tái gia nhập động (`Dynamic Re-join Protocol`) & Xử lý False Positive Timeout

Khi một nút $P_k$ đã bị loại khỏi `active_nodes` (đánh dấu `DEAD`) sau đó khởi động lại hoặc kết nối mạng lại, nó **không được phép âm thầm gửi `REQUEST` ngay** vì đồng hồ Lamport và danh sách thành viên đã lệch pha. Quy trình tái gia nhập an toàn gồm 4 bước:

1. **Bước 1 — Cô lập & Phát `JOIN(k)`:** $P_k$ bắt buộc khởi tạo `RELEASED`, xóa sạch `deferred_queue` cũ, đặt cờ **`is_synced = false`** (chặn mọi yêu cầu đặt vé cục bộ xin vào CS) và gửi `JOIN(k)` tới toàn bộ danh sách peer cấu hình.
2. **Bước 2 — Đồng bộ & Gửi bù `REQUEST` (`JOIN_ACK`):** Khi nút đang sống $P_i$ nhận `JOIN(k)`:
   - Thêm lại $k$ vào `active_nodes` (đồng thuận tăng `epoch` nếu cần).
   - **Nếu $P_i$ đang ở trạng thái `WANTED`:** bắt buộc gửi bù ngay một gói `REQUEST(req_clock_i, i)` cho $P_k$ để $P_k$ nắm được yêu cầu đang chờ và không chen ngang CS.
   - Gửi trả `JOIN_ACK(i, epoch, clock_i, active_nodes)` cho $P_k$.
3. **Bước 3 — Bắt nhịp Lamport Clock & Mở khóa tại $P_k$:**
   - Cập nhật đồng hồ: $C_k = \max(C_k, C_{\text{nhận\_được}}) + 1$ theo giá trị lớn nhất nhận được.
   - Cập nhật `active_nodes` và `epoch` mới nhất.
   - **Điều kiện mở khóa an toàn:** chỉ bật **`is_synced = true`** khi nhận đủ `JOIN_ACK` từ **đa số nút đang sống** (hoặc đủ các nút trong `active_nodes` đang hoạt động, tránh việc chỉ nhận 1 `JOIN_ACK` từ nút bị phân mảnh thiểu số gây Split-Brain).
4. **Bước 4 — Vận hành bình thường:** mọi nút tính số phiếu `REPLY` cần theo công thức động `len(active_nodes) - 1`. Vì $C_k$ đã lớn hơn hoặc bằng đồng hồ cụm, mọi yêu cầu mới của $P_k$ luôn xếp hàng công bằng phía sau.

**Xử lý tình huống đặc biệt — Mạng lag tạm thời (False Positive Timeout):**
- **Trường hợp 1 ($P_k$ mới ở mức `SUSPECTED`, cùng `epoch` hiện tại):** Khi $P_i$ nhận được `REQUEST`/`REPLY` hợp lệ từ $P_k$, $P_i$ lập tức phục hồi `SUSPECTED -> ALIVE`; nếu $P_i$ đang `HELD`, đưa $P_k$ vào `deferred_queue` như bình thường để giữ an toàn tuyệt đối cho CS.
- **Trường hợp 2 ($P_k$ đã bị loại ở `epoch` cũ, `msg.epoch < current_epoch`):** $P_i$ tuyệt đối không cấp `REPLY` cho gói tin `epoch` cũ (nếu đang `HELD` càng phải chặn); trả về **`REJOIN_REQUIRED(current_epoch, clock_i, active_nodes)`** buộc $P_k$ hủy trạng thái cũ và đi qua Bước 1 (`JOIN`) để đồng bộ sạch clock + `active_nodes` + `epoch` (kèm `resource_fencing` tại PostgreSQL chặn mọi zombie write).

```text
  [Khởi động / Hồi sinh]
            |
            v
  [SYNCING (is_synced=false)] --(Gửi JOIN)--> Nhận đủ JOIN_ACK (Đồng bộ Clock, Epoch, Active List)
            |                                                |
            +------------------------------------------------+
            v
      [ALIVE / SYNCED] <-------------------------------------+
       /            \                                        |
(Mất HB quá        (Nhận tin hợp lệ cùng Epoch               |
 T_suspect +        hoặc hoàn tất quy trình JOIN)            |
 Đa số loại)                                                 |
      v                                                      |
   [DEAD / EXCLUDED] ---(Nhận tin Epoch cũ -> REJOIN_REQUIRED)
 (Loại khỏi active_nodes; nhận JOIN mới để tái gia nhập)
```

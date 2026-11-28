# 10 — Kế hoạch kiểm thử và đánh giá thực nghiệm

## 1. Test matrix nghiệp vụ + RA

Mỗi case dùng ghế/suất chiếu mới, không dùng lại ghế đã bán trừ TC12. Giả sử tất cả yêu cầu hợp lệ và đi hết một lượt RA, không tính retry/telemetry. **Lưu ý về tính ngang hàng:** các tên `N1..N4` trong bảng chỉ là nhãn đại diện cho máy bất kỳ; ở kịch bản tranh chấp tự nhiên (`TC02`) và các tình huống lỗi (`TC20–TC26`) không sắp đặt máy nào bấm trước hay máy nào cố định thắng — mọi máy bấm cùng lúc, ai đủ điều kiện RA `(request_ts, node_id)` và gom đủ `REPLY` trước sẽ vào CS trước (chỉ riêng `TC06` dùng barrier kiểm soát để kiểm chứng tie-break khi 4 `request_ts` bằng nhau).

| ID | Thiết lập / thao tác | Kỳ vọng | RA messages |
|---|---|---|---:|
| TC01 | N1 đặt A05, 3 Node idle | 1 vé, 3 REPLY trước ENTER | 6 |
| TC02 | N1–N4 đồng thời A05 | 1 success, 3 seat_taken, CS tuần tự | 24 |
| TC03 | N1–N4 đặt A01–A04 khác nhau | 4 success; có thể overlap khác resource | 24 |
| TC04 | N1/N3 A05, N2/N4 A06 | 2 success, 2 từ chối | 24 |
| TC05 | Cùng ghế, 3 suất (N2/N4 cùng suất) | 3 success, 1 từ chối | 24 |
| TC06 | 4 request cùng TS, cùng resource, tạo trước delivery | N1→N2→N3→N4, chỉ N1 thành công | 24 |
| TC07 | N1 HELD A05, N2 gửi REQUEST A05 | N1 defer; N2 chờ, sau đó ghế đã bán | 12 |
| TC08 | Một request, N4 phản hồi trễ 3s | WANTED tới khi đủ 3 REPLY, 1 success | 6 |
| TC09 | N4 mất kết nối trước request, N1 xin quyền | Không ENTER nếu thiếu REPLY; blocked (`2/3`) | Chưa hoàn tất |
| TC10 | N1 nhận 2 job A05 và 1 job A06 | A05 tuần tự cục bộ, A06 có thể song song; 2 success | 18 |
| TC11 | Tắt Monitor ingest, DB vẫn chạy | Booking bình thường, log có thể thiếu | 6/lượt |
| TC12 | Đặt ghế đã bán | SEAT_TAKEN sau kiểm tra lại trong CS (MVP không short-circuit) | 6 |
| TC13 | Gửi REPLY trùng hoặc stale ID | Không tăng quyền giả, không ENTER sớm | Đếm duy nhất |
| TC14 | Duplicate REQUEST sau retry | Grant đã có được replay; không đếm hai lượt | Đếm duy nhất |
| TC15 | DB lỗi xác định và rollback | FAILED, release và gửi deferred | 6/lượt |
| TC16 | Crash một Node, thử join cùng run (`STRICT_RA`) | Không cho rejoin; dừng phiên, reset phối hợp | Không áp dụng |
| TC17 | Tắt RA (`RA_OFF`) trong sandbox có barrier | Có thể tạo 4 attempt trùng ghế, không ảnh hưởng bookings | 0 |
| TC18 | RA bật trên sandbox, 4 request | 1 attempt success, không overlap cùng resource | 24 |
| TC19 | Monitor nhận event đảo thứ tự/mất event | Reconstruct causal order hoặc INCONCLUSIVE | Không áp dụng |
| TC20 | **Kịch bản A** (N4 crash khi `RELEASED`, N1 xin A05) | `STRICT_RA`: treo `BLOCKED` (`2/3`); `FD_LEASE`: Heartbeat `T_suspect` → đa số `3/4` tăng `epoch=2` loại N4 → N1 nhận `2/2` và `SUCCESS` | 4 (epoch 2) |
| TC21 | **Kịch bản B** (N2 crash khi `HELD` A05, N1 chờ) | `STRICT_RA`: treo vĩnh viễn; `FD_LEASE`: chờ hết `T_suspect + T_lease` → `epoch=2` + `fencing_token` mới, PG tự rollback tx treo + chặn zombie write → N1 vào CS thành công | 4 (epoch 2) |
| TC22 | **Kịch bản C** (N2 crash khi `WANTED` đang defer N4) | `STRICT_RA`: N4 kẹt vĩnh viễn; `FD_LEASE`: Heartbeat phát hiện N2 chết → đa số `3/4` tăng `epoch=2` loại N2 → N4 nhận `2/2` từ các nút sống và vào CS | 4 (epoch 2) |
| TC23 | **Kịch bản D1** (Giả lập drop 30% gói `REQUEST`/`REPLY`) | Cả 2 chế độ RA: Outbox timeout + retry giữ `message_id` + `DecisionCache` replay → đặt vé thành công, không trùng đếm logic | 6 (logic) |
| TC24 | **Kịch bản D2** (Partition `3–1`: `{N1,N2,N3}` vs `{N4}`) | `STRICT_RA`: cả 2 cụm đóng băng; `FD_LEASE`: cụm `{N1,N2,N3}` đủ đa số `3/4` tăng `epoch=2` tiếp tục đặt vé (`2/2 REPLY`); cụm `{N4}` tự khóa `PARTITION_BLOCKED` (0 Split-Brain). *(Nếu chia `2–2`, cả 2 cụm $< 3/4$ tự khóa an toàn theo CAP.)* | 4 / lượt (cụm 3) |
| TC25 | **Dynamic Re-join** (N4 hồi sinh sau khi bị loại ở `epoch=2`, lúc N1 đang `WANTED`) | N4 khởi tạo `is_synced=false` gửi `JOIN(4)` → N1..N3 thêm N4 vào `active_nodes` (`epoch=3`), N1 đang `WANTED` gửi bù `REQUEST` cho N4, trả `JOIN_ACK` → N4 đồng bộ $C_4 = \max(C_4, C_i) + 1$, bật `is_synced=true`, xếp hàng công bằng phía sau N1 | 6 / lượt (epoch 3) |
| TC26 | **False Positive Lag** (N4 chỉ lag mạng, gói `REQUEST` cũ trễ tới khi N1 đang `HELD`) | Nếu cùng `epoch`: N1 chuyển `SUSPECTED -> ALIVE` & defer N4; nếu khác `epoch` (N4 đã bị loại): N1 giữ CS an toàn, trả `REJOIN_REQUIRED` buộc N4 chạy lại `JOIN` đồng bộ Clock/Epoch; PG `resource_fencing` chặn mọi zombie write | Không vi phạm CS |

## 2. Unit test RA core

- Clock tick/receive; timestamp ưu tiên không đổi khi gửi 3 REQUEST.
- So sánh tie-break, các trường hợp Released/Wanted/Held; resource A không tác động resource B.
- State machine: không ENTER khi thiếu quyền; duplicate sender không được đếm lại; reply sai resource/run/request bị loại.
- Exit phát đủ deferred, cache được cập nhật từ deferred sang granted.
- Interleaving begin/on_request và finish/on_request, không mất event hay REPLY.
- Outbox retransmit giữ nguyên IDs; waiter không lost wakeup.

## 3. Integration test in-memory và HTTP

Dựng 4 engine với fake transport, hàng đợi message có thể reorder, duplicate, delay. Oracle test quan sát trực tiếp ENTER/EXIT và assert không có hai HELD cùng resource. Dùng seeded random schedule để reproducible. Chạy thêm 4 process localhost (`127.0.0.1:8081..8084`) để kiểm tra API, sau đó chạy 5 laptop thật.

**Quy trình chuẩn cho `TC06` (4 Node cùng timestamp trên LAN thật):**
1. **Bắt buộc khởi tạo phiên `run_id` fresh** (không dùng phiên đã chạy `TC01–TC05` vì Lamport Clock 4 máy đã lệch nhau; tuyệt đối không reset Lamport Clock khi phiên đang chạy). Cả 4 Node khởi động với `clock = 0` và `TEST_MODE=true`.
2. Gọi `POST /internal/test/prepare` tới 4 Node với `barrier_hold_outbound: true`.
3. Gọi `POST /internal/test/start` (`action: "SUBMIT_BOOKING"`) tới 4 Node cho cùng `(showtime_id, seat_id)` mới — mỗi Node atomically chuyển sang `WANTED` với `request_ts = 1`, `clock = 1`, nhưng tầng transport tạm giữ các gói `REQUEST` ở barrier.
4. Khi xác nhận cả 4 Node đều đã ở `WANTED` (`ts = 1`), đồng loạt gửi `POST /internal/test/start` (`action: "RELEASE_BARRIER"`). Kỳ vọng thứ tự vào CS là `N1 → N2 → N3 → N4`, chỉ `N1` thành công.

**Quy trình cho `TC17` / `TC18` (Sandbox đối chứng):** dùng chế độ thống nhất `RA_OFF` hoặc endpoint `POST /internal/test/sandbox-book` ghi vào bảng `sandbox_attempts` (không đụng bảng `bookings`). `TC17` chạy `mode = "RA_OFF"` + `use_read_barrier = true` để tái hiện chắc chắn lỗi ghi trùng; `TC18` chạy `mode = "RA_ON"` + `use_read_barrier = false` (cấm đặt barrier trong CS vì sẽ deadlock). Lệnh phát test từ Monitor/script chỉ tạo workload, không cấp quyền.

## 4. Kế hoạch đo hiệu năng

Chạy mỗi kịch bản ít nhất 10 lần nếu đủ thời gian; tách warm-up. Ghi commit hash, cấu hình máy, Wi-Fi/LAN, số request, delay, run_id. Đề xuất thử delay 0, 100, 500, 1000 ms (giả lập) và workload 4/20/50 request; mỗi Node có queue cục bộ. Không khẳng định số đo trước khi chạy.

| Metric | Cách đo |
|---|---|
| Mutual exclusion | Oracle in-memory; causal trace đầy đủ trên LAN |
| Logical message count | Distinct message_id, theo loại và request_id |
| Wait time / CS time | Monotonic clock tại Node |
| Throughput | Số request kết thúc / thời gian chạy test, ghi cả success/reject |
| Double booking | SQL query và sandbox duplicate attempts |
| Availability | Số job blocked khi peer offline; thời gian phục hồi kết nối |

So sánh lý thuyết RA 6 vs Lamport mutual exclusion 9 thông điệp/lượt với 4 Node, giảm 1/3. Đây không phải so sánh thực nghiệm nếu chưa cài Lamport làm đối chứng. Với 50 lượt hoàn tất RA dự kiến 300 thông điệp logic.

## 5. Mẫu ghi kết quả

```csv
run_id,test_case,request_count,success,seat_taken,error,blocked,request_msgs,reply_msgs,retries,p50_wait_ms,p95_wait_ms,cs_check,notes
```

Đính kèm raw JSONL, ảnh màn hình, SQL check, commit ID. Đánh dấu PASS/FAIL/INCONCLUSIVE theo tiêu chí trước khi chạy. Mỗi lỗi phải có bước tái hiện và expected/actual, không sửa số liệu để khớp lý thuyết.

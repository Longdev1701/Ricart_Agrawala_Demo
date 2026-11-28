---
name: verify-and-benchmark
description: >-
  Use this skill when writing or running the 26-case test matrix (TC01-TC26), RA core unit tests,
  seeded in-memory 4-node oracle tests, controlled tie-break tests, RA on/off sandbox comparisons,
  double-booking SQL audits, or LAN performance benchmarks and CSV/JSONL evidence exports.
---

# Kiểm thử, Kiểm chứng & Đo hiệu năng (TC01–TC26)

## Tài liệu tham chiếu gốc

- [10-kiem-thu.md](../../references/10-kiem-thu.md) — Test matrix TC01–TC26, unit test, integration oracle, benchmark, mẫu CSV.
- [06-co-so-du-lieu.md](../../references/06-co-so-du-lieu.md) — Sandbox `sandbox_attempts` và truy vấn SQL kiểm tra double booking.
- [08-monitor-dashboard.md](../../references/08-monitor-dashboard.md) — Phương pháp kiểm chứng happens-before và định nghĩa metric.

## Quy trình kiểm thử 4 tầng

### Tầng 1: Unit Test `ra-core`
Đảm bảo có đủ test cho:
- `LamportClock`: `tick`, `on_receive`, `request_ts` bất biến qua 3 `REQUEST` và retry.
- `should_defer` & tie-break `(request_ts, node_id)` ở đủ 3 trạng thái `RELEASED`/`WANTED`/`HELD`.
- Độc lập giữa hai resource khác nhau.
- Không `ENTER_CS` khi thiếu quyền; duplicate sender không tăng quyền giả; từ chối `REPLY` sai `run_id`/`resource`/`request_id`.
- `finish` phát đủ deferred và cập nhật decision cache `DEFERRED -> GRANTED`.
- Interleaving `begin`/`on_request` và `finish`/`on_request`; outbox retry giữ nguyên `message_id`; không lost wakeup.

### Tầng 2: In-Memory 4-Node Oracle & Quy trình `TC06` / Sandbox
1. Dựng 4 instance `ra-core` với fake transport hỗ trợ reorder, duplicate, delay theo **seeded RNG** (tái lập được).
2. Gắn oracle quan sát trực tiếp mọi `ENTER_CS`/`EXIT_CS`, assert `max_concurrent_cs(resource) <= 1` xuyên suốt mọi schedule.
3. **Kiểm chứng `TC06` (4 Node cùng timestamp trên LAN thật):**
   - Bắt buộc khởi chạy phiên **`run_id` fresh** (cả 4 Node ở `clock = 0`, `TEST_MODE=true`; **không** reset Lamport Clock khi phiên đang chạy).
   - Gọi `POST /internal/test/prepare` với `barrier_hold_outbound: true`, rồi `POST /internal/test/start` (`SUBMIT_BOOKING`) để 4 Node đều vào `WANTED` ở `request_ts = 1, clock = 1` trong khi giữ các gói `REQUEST` ở barrier.
   - Sau khi đủ 4 `WANTED`, đồng loạt gửi `RELEASE_BARRIER`; xác nhận thứ tự `N1 -> N2 -> N3 -> N4` và chỉ `N1` thành công.
4. **Kiểm chứng `TC17`/`TC18` (Sandbox):** dùng chế độ `RA_OFF` hoặc `POST /internal/test/sandbox-book` ghi bảng `sandbox_attempts`; xác nhận API trả `400` nếu truyền `mode = "RA_ON"` kèm `use_read_barrier = true`.

### Tầng 3: Test Matrix 26 Kịch bản (Localhost 4-process & LAN 5-laptop)
Mỗi case dùng ghế/suất mới (trừ `TC12`), không tính retry/telemetry vào số thông điệp RA logic. Các tên `N1..N4` chỉ là nhãn đại diện — khi chạy tự nhiên (trừ `TC06` kiểm soát tie-break), các máy bấm cùng lúc, **không sắp đặt thứ tự máy thắng/thua**; máy nào đủ điều kiện RA và gom đủ `REPLY` trước sẽ vào CS trước:
- **Cơ bản & tranh chấp:** `TC01` (1 máy, 6 msg), `TC02` (4 máy cùng A05: 1 success / 3 seat_taken, 24 msg), `TC03` (4 ghế khác nhau: 4 success song song, 24 msg), `TC04` (2 máy A05 + 2 máy A06: 2 success / 2 reject, 24 msg), `TC05` (cùng ghế, 3 suất chiếu: 3 success / 1 reject, 24 msg).
- **Thuật toán & thứ tự:** `TC06` (cùng TS có kiểm soát, 24 msg), `TC07` (N1 đang HELD A05, N2 gửi REQUEST -> defer, 12 msg), `TC10` (N1 nhận 2 job A05 + 1 job A06 -> A05 tuần tự cục bộ, A06 song song, 18 msg), `TC12` (đặt ghế đã bán -> `SEAT_TAKEN` sau kiểm tra lại trong CS, 6 msg).
- **Lỗi mạng, trùng lặp & crash:** `TC08` (N4 trễ 3s -> chờ đủ 3 REPLY, 6 msg), `TC09` (N4 offline trước request -> `BLOCKED` `2/3`, không vào CS), `TC11` (tắt Monitor ingest, DB còn -> booking bình thường, 6 msg/lượt), `TC13` (REPLY trùng/stale -> bỏ qua), `TC14` (REQUEST trùng sau retry -> replay grant), `TC15` (DB rollback xác định -> `FAILED`, thoát CS + gửi deferred, 6 msg/lượt), `TC16` (Node crash thử rejoin cùng `run_id` ở `STRICT_RA` -> từ chối, reset phối hợp).
- **Đối chứng & giám sát:** `TC17` (tắt RA `RA_OFF` trên `sandbox_attempts` có barrier ép đọc trước ghi -> tạo duplicate attempt, 0 msg RA), `TC18` (bật RA trên `sandbox_attempts`, không dùng barrier trong CS -> 1 attempt success, 24 msg), `TC19` (Monitor nhận event đảo thứ tự/mất event -> reconstruct happens-before hoặc `INCONCLUSIVE`).
- **4 Kịch bản chịu lỗi `STRICT_RA` vs `FD_LEASE` (`TC20`–`TC26`):**
  - `TC20` (**Kịch bản A — Crash `RELEASED`**): `STRICT_RA` treo `2/3`; `FD_LEASE` Heartbeat `T_suspect` → đa số `3/4` tăng `epoch=2` loại N4 → N1 đủ `2/2` và `SUCCESS`.
  - `TC21` (**Kịch bản B — Crash `HELD`**): `STRICT_RA` treo vĩnh viễn; `FD_LEASE` chờ hết `T_suspect + T_lease` → `epoch=2` + `fencing_token` mới, PG tự rollback tx treo + chặn zombie write → N1 vào CS thành công.
  - `TC22` (**Kịch bản C — Crash `WANTED` đang defer**): `STRICT_RA` N4 kẹt vĩnh viễn; `FD_LEASE` đa số `3/4` loại N2 ở `epoch=2` → N4 đủ `2/2` và vào CS.
  - `TC23` (**Kịch bản D1 — Packet Loss 30%**): Outbox timeout + retry giữ `message_id` + `DecisionCache` replay → hoàn tất không tăng số thông điệp logic (`6` msg).
  - `TC24` (**Kịch bản D2 — Partition `3–1`: `{N1,N2,N3}` vs `{N4}`**): `STRICT_RA` đóng băng cả 2; `FD_LEASE` cụm `3` máy đủ đa số `3/4` tiếp tục đặt vé (`2/2`), cụm `1` máy tự khóa `PARTITION_BLOCKED` (0 Split-Brain). *(Partition `2–2` tự khóa cả hai phía theo CAP.)*
  - `TC25` (**Dynamic Re-join 4 bước**): N4 hồi sinh sau khi bị loại ở `epoch=2` đúng lúc N1 đang `WANTED` → gửi `JOIN(4)` (`is_synced=false`) → N1..N3 thêm N4 vào `active_nodes` (`epoch=3`), N1 gửi bù `REQUEST`, trả `JOIN_ACK` → N4 đồng bộ $C_4 = \max(C_4, C_i) + 1$, bật `is_synced=true`, xếp hàng công bằng phía sau N1.
  - `TC26` (**False Positive Lag**): Gói `REQUEST` cũ của N4 trễ tới khi N1 đang `HELD` → cùng `epoch`: hồi phục `SUSPECTED -> ALIVE` & đưa N4 vào `deferred_queue`; khác `epoch`: N1 giữ CS an toàn, trả `REJOIN_REQUIRED` buộc N4 re-sync qua `JOIN` + PG `resource_fencing` chặn zombie write.

### Tầng 4: Đo hiệu năng & Xuất bằng chứng
1. Chạy tối thiểu 10 lần/kịch bản (tách warm-up) trên delay giả lập `0, 100, 500, 1000 ms` và workload `4, 20, 50` request. Ghi rõ commit hash, cấu hình mạng Wi-Fi/LAN, `run_id`, delay.
2. Chạy SQL audit sau các đợt test trên `bookings`:
   ```sql
   SELECT showtime_id, seat_id, COUNT(*) AS n
   FROM bookings GROUP BY showtime_id, seat_id HAVING COUNT(*) > 1;
   -- Kỳ vọng: 0 dòng (lưu ý: chỉ xác nhận toàn vẹn DB, không thay thế chứng minh RA)
   ```
3. Xuất kết quả theo đúng header CSV chuẩn và đính kèm raw JSONL + ảnh chụp:
   ```csv
   run_id,test_case,request_count,success,seat_taken,error,blocked,request_msgs,reply_msgs,retries,p50_wait_ms,p95_wait_ms,cs_check,notes
   ```
4. Ghi nhãn `PASS` / `FAIL` / `INCONCLUSIVE` trung thực theo tiêu chí trước khi chạy; không sửa số liệu để khớp lý thuyết.

---
name: demo-and-defense
description: >-
  Use this skill when planning the 4-week / 6-member project schedule, checking delivery checklists,
  preparing the 10-12 minute live defense demo script, reviewing anticipated defense Q&A, or
  structuring the final academic report and references.
---

# Lộ trình nhóm, Kịch bản Demo & Bảo vệ đồ án

## Tài liệu tham chiếu gốc

- [01-pham-vi.md](../../references/01-pham-vi.md) — Yêu cầu chức năng F01–F10 và Definition of Done.
- [11-lo-trinh-phan-cong.md](../../references/11-lo-trinh-phan-cong.md) — Phân công 6 thành viên, mốc 4 tuần, backlog P01–P15, checklist bàn giao.
- [12-demo-bao-ve.md](../../references/12-demo-bao-ve.md) — Kịch bản trình chiếu 10–12 phút (và bản 5 phút), lời dẫn, 10 câu hỏi phản biện, dàn ý báo cáo.
- [13-tai-lieu-tham-khao.md](../../references/13-tai-lieu-tham-khao.md) — Tài liệu học thuật (Ricart–Agrawala 1981, Lamport 1978) và kỹ thuật.

## 1. Phân công 6 thành viên & Mốc 4 tuần

| Thành viên | Chủ trì | Deliverable chính |
|---|---|---|
| TV1 | RA Core | Lamport clock, state machine, chứng minh, unit test |
| TV2 | Network / Node | Axum internal API, Reqwest transport/outbox, retry, config |
| TV3 | Database & Booking | Migrations, seed, SQLx transaction, booking job API |
| TV4 | Booking UI | Phim, suất chiếu, sơ đồ ghế, progress, local node panel |
| TV5 | Monitor | Collector, WebSocket, dashboard, topology, causal verifier, metrics |
| TV6 | QA / DevOps & Báo cáo | Test harness, triển khai LAN, trace, demo, tổng hợp báo cáo |

- **Tuần 1:** Chốt API/schema + fixtures, workspace + Docker Postgres, `ra-core` (`clock==request_ts`, `DecisionCache` lưu `RaReply`) + in-memory 4-node oracle không overlap + tie-break đúng.
- **Tuần 2:** HTTP transport + peer health task, DB migration/seed idempotent (`max_connections=15`), booking job (`JobStore`), UI skeleton, Monitor collector, script chạy 4 Node localhost (`8081–8084`) → 1 success, 24 logical messages.
- **Tuần 3 (Cổng Go/No-Go P0 bắt buộc):** Booking UI hoàn chỉnh, Monitor live + topology + causal DAG cơ bản, script `gen-env.ps1` / `check-lan-health.ps1`, chạy thật 5 laptop LAN pass `TC01`–`TC10` (+ `TC11`–`TC15`, `TC20`–`TC26`).
- **Tuần 4 (Chỉ làm P1 sau khi đạt Gate Tuần 3):** Sandbox đối chứng (`TC17`/`TC18`), sequence diagram/timeline/replay, đo p50/p95 (`mono_ms`), đóng gói, rehearsal và quay video dự phòng (ghi rõ dự phòng, không giả live).
- **Quy tắc cắt giảm rủi ro:** Nếu cuối Tuần 3 chưa pass Gate P0 trên 5 laptop thật, dừng toàn bộ **P1** (animation, sequence diagram, replay, sandbox) để dồn 100% nguồn lực ổn định **P0**.

## 2. Checklist trước buổi bảo vệ

- [ ] Sạc đủ 5 laptop, **bắt buộc mang router Wi-Fi riêng hoặc điện thoại phát Hotspot nội bộ (không cần Internet)** đã thử trước; kiểm tra máy chiếu & độ phân giải `1366×768`.
- [ ] Chạy trực tiếp 5 laptop (Laptop 5 chạy `cargo run -p monitor --release`, Laptop 1–4 chạy `cargo run -p node --release` rồi chọn `Node 1..4` + nhập IP Laptop 5 ngay trên Web để tự ghép Full-Mesh `12/12`; vẫn có sẵn `scripts/gen-env.ps1` và `scripts/check-lan-health.ps1` dự phòng).
- [ ] Cùng 1 commit & bản build release trên 5 máy; toàn bộ poster/assets chạy offline.
- [ ] Xác minh `/health` đủ 4 Node online, mỗi Node thấy 3 peer, cùng `run_id`, DB sẵn sàng.
- [ ] Chuẩn bị sẵn nhiều suất chiếu trống riêng cho từng kịch bản; riêng `TC06` dùng `/internal/admin/shutdown` reset nhanh sang `run_id` fresh (`clock = 0`); đặt delay giả lập vừa đủ quan sát (và công bố rõ delay giả lập khi trình bày).

## 3. Kịch bản Demo "2 Hồi đối chứng" (11–12 phút — Tình huống chung, không sắp đặt máy nào bấm trước)

> **Nguyên tắc:** 4 máy ngang hàng, **không kịch bản sẵn máy nào bấm trước, thắng trước hay chết cố định**. Cả 4 máy bấm cùng lúc — máy nào đủ điều kiện RA `(request_ts, node_id)` và gom đủ `REPLY` trước sẽ tự vào CS trước; bất kỳ máy nào (kể cả do giảng viên chỉ định ngẫu nhiên) đều có thể bấm `💀 DEAD` / `🐢 Lag` / `✂️ Partition` / `🔄 Tái gia nhập`.

1. **Mở đầu (1p):** Giới thiệu topology 5 máy (4 Node + 1 Monitor); Laptop 5 bấm **"Kiểm tra kết nối ngay"** chiếu ma trận full-mesh `12/12`, `Node ↔ DB OK` và RTT HTTP thật trên LAN. Khẳng định Laptop 5 không gửi `REPLY`.
2. **Hồi 1 — Bản Tiêu chuẩn `STRICT_RA` (4p):**
   - Laptop 5 chọn **`STRICT_RA`** (Heartbeat tắt) → bấm **"Reset cụm (`demo-001`)"**.
   - Demo **1 máy bất kỳ đặt ghế**, **4 máy cùng bấm đặt chung A05 cùng lúc** (máy nào đủ `3/3 REPLY` trước theo `(request_ts, node_id)` thì vào CS trước; 1 vé / 3 `SEAT_TAKEN`, 24 msg), và **4 máy đặt 4 ghế khác nhau** (song song).
   - **Thử lỗi ngẫu nhiên:** 1 máy bất kỳ bấm **`💀 Giả lập DEAD`** ngay trên màn hình máy mình → các máy khác đặt ghế kẹt cứng ở `2/3 REPLY (BLOCKED)`.
3. **Hồi 2 — Bản Nâng cao `FD_LEASE` (6p):**
   - Laptop 5 chọn **`FD_LEASE`** (bật Heartbeat FD, đặt `cs_hold_ms=3000ms`) → bấm **"Reset cụm (`demo-002`)"** (reset sạch 4 máy trong 1 giây không đụng terminal).
   - **Tình huống sập khi rảnh / đang chờ (Kịch bản A & C):** 1 máy bất kỳ bấm **`💀 DEAD`** → sau `T_suspect=3s`, 3 máy sống đủ đa số `3/4` báo log `EPOCH_CHG`, mẫu số `REPLY` tự đổi **`x/3 → x/2`** và đặt vé bình thường.
   - **Tình huống máy đang giữ ghế bị sập (Kịch bản B):** Cả cụm đặt chung 1 ghế; **máy nào vừa thắng vào `HELD`** lập tức bấm **`💀 DEAD`** ngay trong CS → máy chiếu đếm ngược **CS Lease TTL**, PG tự rollback tx treo, cụm tăng `Epoch` + `Fencing Token`, máy chờ kế tiếp vào CS đặt vé thành công & chặn zombie write.
   - **Tình huống Dynamic Re-join 4 bước:** Máy vừa `DEAD` bấm **`🔄 Tắt lỗi & Tái gia nhập`** → hiện `SYNCING`, gửi `JOIN`, các máy sống + Monitor đồng loạt báo log `JOIN_ACK` (máy đang `WANTED` tự gửi bù `REQUEST`), mẫu số `REPLY` tự tăng lại **`x/2 → x/3`**, đồng bộ Clock rồi đặt vé công bằng.
   - **Tình huống Mất gói & Chia mạng (Kịch bản D1 & D2):** 1 máy bất kỳ bấm **`🐢 Lag / Packet Loss`** (Outbox Retry + `DecisionCache`) và **`✂️ Tách mạng 3–1`** (cụm đa số 3 máy tiếp tục đặt vé `2/2`, cụm thiểu số 1 máy tự khóa `PARTITION_BLOCKED` — 0 Split-Brain).
4. **Kết luận (1p):** So sánh `RA_OFF` vs `STRICT_RA` vs `FD_LEASE`, phân mảnh `2–2` / 2 máy sập (CAP, quorum `3/4`), DB tập trung.

*(Nếu chỉ có 5 phút: Check kết nối → 4 máy cùng bấm đặt A05 `STRICT_RA` → 1 máy bất kỳ bấm `💀 DEAD` thấy treo `2/3` → Laptop 5 chuyển `FD_LEASE` + Reset → 1 máy bất kỳ bấm `💀 DEAD` thấy loại về `x/2` → bấm `🔄 Tái gia nhập` thấy lên lại `x/3` → Kết luận.)*

## 4. Điểm nhấn phản biện & Dàn ý báo cáo

- **Những câu hỏi trọng tâm cần nắm chắc (chi tiết ở `12-demo-bao-ve.md`):**
  1. Tại sao dùng RA thay vì DB lock? (Nghiên cứu điều phối phân tán; DB constraint là lớp phòng vệ cuối.)
  2. Monitor có phải server trung tâm không? (Không cấp quyền/không gửi REPLY; tắt Monitor ingest, RA vẫn chạy nếu DB còn.)
  3. Tại sao 5 laptop nhưng `N = 4`? (Laptop 5 không phải participant → `2*(4-1) = 6` msg/lượt.)
  4. Hai Node cùng `HELD` có sai không? (Hợp lệ nếu khác `(showtime_id, seat_id)`.)
  5. Mất kết nối / crash xử lý ra sao? (`STRICT_RA` ưu tiên safety > availability; `FD_LEASE` dùng Heartbeat FD + Majority Epoch `>= 3/4` + CS Lease + PG Fencing Token + Dynamic Re-join 4 bước.)
  6. Làm sao chứng minh không overlap? (In-memory oracle + causal happens-before trace; thiếu log báo `INCONCLUSIVE`.)
- **Dàn ý báo cáo 7 chương:** (1) Bài toán double booking → (2) Lý thuyết Lamport & RA → (3) Yêu cầu & Kiến trúc 5 máy (4 Node + 1 Monitor) → (4) Thiết kế & hiện thực Rust/UI/Monitor → (5) Triển khai LAN, test matrix & đo thực nghiệm → (6) Đánh giá & giới hạn trung thực → (7) Kết luận, hướng mở rộng & tài liệu tham khảo + Phụ lục (config mẫu không mật khẩu, API JSON, log/CSV, phân công).

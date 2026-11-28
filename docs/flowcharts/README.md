# Bộ Sơ đồ Lưu đồ (Flowchart) & Tuần tự — Distributed Cinema

Bộ **12 sơ đồ lưu đồ / kiến trúc / tuần tự** xuất ảnh PNG độ phân giải cao (`2560px` chiều ngang, nền sáng chuẩn báo cáo Word & slide PowerPoint bảo vệ đồ án), bao phủ đầy đủ kiến trúc hệ thống, thuật toán Ricart–Agrawala và toàn bộ các kịch bản tranh chấp / chịu lỗi.

## Danh sách 12 Sơ đồ PNG

| # | Tệp ảnh PNG | Nội dung sơ đồ |
|---|---|---|
| 01 | `01-kien-truc-2-tang-5-laptop.png` | **Kiến trúc 2 tầng trên 5 Laptop LAN (4 Node + 1 Monitor):** Control Plane 4 Peer P2P Full-Mesh 12 hướng (`:8080`) vs Laptop 5 Monitor + Stateless Storage Gateway (`:8090`) → PostgreSQL 18 nội bộ (`127.0.0.1`, đóng cổng `5432` ra LAN). |
| 02 | `02-luong-tong-the-dat-ve-ra.png` | **Lưu đồ Tổng thể quy trình đặt vé bằng Ricart–Agrawala:** từ `POST /api/bookings` → `local_gate` → `WANTED` → gửi `REQUEST` → `3/3 REPLY` (`6` msg/lượt) → `HELD` → Storage Gateway PG transaction → `EXIT_CS` xả `deferred_queue`. |
| 03 | `03-luu-do-quyet-dinh-nhan-request.png` | **Lưu đồ Xử lý khi nhận `REQUEST` (`should_defer` & `DecisionCache`):** kiểm tra token/epoch → `DecisionCache` replay nguyên bản → cập nhật Lamport Clock → rẽ nhánh `RELEASED` / `WANTED` / `HELD`. |
| 04 | `04-tc02-tranh-chap-4-may-1-ghe.png` | **Biểu đồ Tuần tự — `TC02` (4 máy tranh chấp cùng 1 ghế):** tie-break `(ts, id)`, `DEFER`, `N1` vào `HELD` ghi PG thành công, xả `deferred REPLY` tuần tự cho `N2..N4` nhận `SEAT_TAKEN` (tổng 24 gói logic). |
| 05 | `05-tc03-4-may-4-ghe-song-song.png` | **Lưu đồ — `TC03` (4 máy đặt 4 ghế khác nhau `D01–D04` song song):** chứng minh RA vận hành độc lập theo từng `ResourceId = (showtime_id, seat_id)`. |
| 06 | `06-kich-ban-a-sap-khi-released.png` | **Lưu đồ đối chứng — Kịch bản A (1 máy sập khi `RELEASED`):** so sánh trực tiếp `STRICT_RA` (kẹt `BLOCKED` ở `2/3 REPLY`, tắt Heartbeat) vs `FD_LEASE` (Heartbeat FD + Majority Epoch `3/4 ≥ 3` → `2/2 REPLY` thành công). |
| 07 | `07-kich-ban-b-sap-khi-held-lease-fencing.png` | **Lưu đồ — Kịch bản B (Máy đang `HELD` bị sập):** chờ hết `CS Lease TTL` + PG auto-rollback + nâng Epoch (`3/4 ≥ 3`) + lớp bảo vệ cuối `resource_fencing` với `fencing_token = (epoch<<36)\|(ts<<4)\|node_id` chặn zombie writer. |
| 08 | `08-kich-ban-c-sap-khi-wanted.png` | **Lưu đồ — Kịch bản C (Máy đang `WANTED` hoãn máy khác bị sập):** `STRICT_RA` đóng băng ghế ở `2/3` vs `FD_LEASE` tăng Epoch giải phóng máy bị hoãn (`2/2`) vào CS. |
| 09 | `09-kich-ban-d1-lag-packet-loss-retry.png` | **Lưu đồ — Kịch bản D1 (Mạng Lag / Rớt gói tin):** Outbox Retry giữ nguyên `message_id` + `DecisionCache` replay bản `RaReply` gốc + `HashSet<NodeId>` chống đếm trùng (`6` msg logic). |
| 10 | `10-kich-ban-d2-partition-3-1-quorum.png` | **Lưu đồ — Kịch bản D2 (Chia mạng Partition `3–1` & CAP):** cụm đa số `{N1,N2,N3}` (`3/4 ≥ 3`) sang Epoch 2 tiếp tục phục vụ (`2/2`) vs cụm thiểu số `{N4}` (`1/4 < 3`) tự khóa `PARTITION_BLOCKED` chống Split-Brain (cùng giới hạn `2–2` theo CAP). |
| 11 | `11-kich-ban-e-f-rejoin-va-false-positive.png` | **Lưu đồ — Kịch bản E (Dynamic Re-join 4 bước) & Kịch bản F (False Positive Lag):** cô lập `is_synced=false` → `JOIN` → gửi bù `REQUEST` nếu đang `WANTED` → `JOIN_ACK` đồng bộ Clock/Epoch (`3/3`); chặn gói Epoch cũ bằng `REJOIN_REQUIRED`. |
| 12 | `12-sandbox-tc17-tc18-va-dag-verifier.png` | **Lưu đồ — Sandbox `TC17` vs `TC18` & Kiểm chứng DAG Happens-Before:** chứng minh Laptop 5 không khóa CS (`4/4` trùng khi `RA_OFF` vs `1/4` khi `RA_ON`) và 3 loại cạnh DAG + BFS/DFS kết luận `PASS` / `INCONCLUSIVE` / `FAIL`. |

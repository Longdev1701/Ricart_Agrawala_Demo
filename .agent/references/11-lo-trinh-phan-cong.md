# 11 — Lộ trình thực hiện và phân công 6 thành viên

Lịch dưới đây là phương án đề xuất 4 tuần, chưa biết deadline thật hoặc năng lực từng thành viên. Có thể rút gọn theo MVP.

## 1. Phân công

| Thành viên | Chủ trì | Deliverable | Phối hợp |
|---|---|---|---|
| TV1 | RA core | clock, state machine, proof, unit tests | TV2, TV6 |
| TV2 | Networking/Node | Axum internal API, Reqwest, retry, config | TV1, TV5 |
| TV3 | Database & booking | migrations, seed, SQLx transaction, job API | TV2, TV4 |
| TV4 | Booking frontend | phim, ghế, job progress, local status | TV3 |
| TV5 | Monitor | collector, WebSocket, dashboard, topology, metrics | TV1, TV2 |
| TV6 | QA/DevOps + báo cáo | test harness, LAN deployment, trace, demo, báo cáo | tất cả |

Mỗi thành viên review ít nhất một module ngoài phần của mình. TV6 chủ trì tổng hợp nhưng mỗi người viết phần báo cáo tương ứng. Laptop 5 là máy Monitor khi demo, không bắt buộc người phát triển Monitor phải là người thuyết trình.

## 2. Mốc 4 tuần (khóa cứng cổng Go/No-Go P0 cuối Tuần 3)

| Tuần | Công việc chính | Điều kiện qua mốc (Gate) |
|---|---|---|
| 1 | **Pha 1A (Bản Tiêu chuẩn `STRICT_RA`):** Chốt API/schema + fixtures, Cargo workspace, Docker Postgres dev, `ra-core` + in-memory oracle, UI wireframe `100vh` | 4 engine in-memory cùng resource không overlap; tie-break & `DecisionCache` replay đúng |
| 2 | **Pha 1B (Node + DB + Demo Controls):** HTTP transport + outbox retry + middleware `Local Fault Injector` (`DEAD`/`LAG`/`DROP`/`PARTITION`) + `POST /internal/demo/reset`, DB migration/seed idempotent (`bookings` + `resource_fencing`), `JobStore`, Booking UI (`LocalRaLog` + `LocalFaultControls`), Monitor (`Live Seat Map` + `Connectivity Matrix 4×4` + nút Reset), script 4 Node localhost (`8081–8084`) | 4 process localhost chạy mượt `STRICT_RA`: đặt cùng ghế 1 success / 3 `SEAT_TAKEN`, 24 logical msg; Monitor reset được cả 4 máy không cần tắt terminal |
| 3 | **Pha 2 (Bản Nâng cao `FD_LEASE` + LAN 5 máy — Khóa P0):** Heartbeat FD (`1s`, `T_suspect=3s`, chỉ chạy khi bật `FD_LEASE`), Majority Epoch (`>=3/4`), CS Lease TTL (`5s`), PG `resource_fencing` + `idle_in_transaction_session_timeout`, Dynamic Re-join 4 bước (`/internal/fd/join`, `/internal/fd/join-ack`, `REJOIN_REQUIRED`), script sinh `.env` & ghép LAN 5 laptop thật | **Cổng Go/No-Go P0:** 5 laptop LAN chạy mượt cả 3 chế độ `RA_OFF`, `STRICT_RA` và `FD_LEASE`; pass `TC01–TC15` và `TC20–TC26` (A/B/C/D + Re-join + False Positive) |
| 4 | **Pha 3 (Chỉ làm P1 sau khi đạt Gate Tuần 3):** Sandbox đối chứng (`TC17`/`TC18`), sequence diagram/timeline/replay, đo p50/p95 (`mono_ms`), sửa lỗi, rehearsal kịch bản **"2 Hồi đối chứng"** & quay video dự phòng offline | Trace/CSV export đầy đủ, báo cáo hoàn chỉnh, rehearsal demo 12 phút mượt |

**Quy tắc cắt giảm rủi ro tiến độ:** Nếu cuối Tuần 3 chưa qua cổng Go/No-Go P0 trên 5 laptop thật, **dừng toàn bộ P1** (animation đẹp, sequence diagram tương tác, replay UI, sandbox nâng cao) để tập trung 100% hoàn thiện độ ổn định RA, DB và LAN cho buổi bảo vệ.

## 3. Backlog thực hiện

| ID | Task | Chủ trì | Phụ thuộc | Ưu tiên |
|---|---|---|---|---|
| P01 | Repo + Cargo workspace + Docker Postgres + CI fmt/test | TV6 | — | P0 |
| P02 | Shared DTO, `mono_ms`, test schema, API fixtures | TV2 | P01 | P0 |
| P03 | Lamport (`clock==request_ts`) + engine per-resource + `DecisionCache` | TV1 | P02 | P0 |
| P04 | In-memory 4 Node + oracle + controlled tie-break | TV1/6 | P03 | P0 |
| P05 | HTTP transport + outbox retry + peer health task | TV2 | P03 | P0 |
| P06 | DB migration + seed idempotent + pool limit (`max=15`) | TV3 | P01 | P0 |
| P07 | Job API (`JobStore` + `409` check) + RA + DB transaction | TV3 | P03/P05/P06 | P0 |
| P08 | Booking UI (offline assets, polling, idempotency) | TV4 | P02/P07 | P0 |
| P09 | Telemetry + collector + WS + causal DAG verifier | TV5 | P02/P03 | P0 |
| P10 | Topology, resource table, event log | TV5 | P09 | P0 |
| P11 | Localhost 4-node script + LAN `.env` generator + health/firewall scripts | TV6/2 | P05 | P0 |
| P12 | Integration tests (`TC01–TC16`) và fault test trên 5 laptop | TV6 | P07/P11 | P0 |
| P13 | Sequence diagram, CS timeline, replay UI | TV5/1 | P09 | P1 |
| P14 | Sandbox `sandbox_attempts` (`TC17–TC18`), p50/p95 metrics | TV3/6 | P07/P12 | P1 |
| P15 | Report, script, rehearsal & video dự phòng | tất cả | P12 | P0 |

P0 bắt buộc, P1 nên có. Nếu thiếu thời gian ưu tiên log thật, đúng thuật toán và LAN trước animation/đăng nhập/thanh toán.

## 4. Quy trình Git

`main` luôn có thể build, branch `feat/ra-core`, `feat/network`, `feat/booking`, `feat/ui`, `feat/monitor`, `test/lan`. Pull request nhỏ, review DTO thay đổi với các nhóm liên quan. Commit lockfile, `.env.example`, migration, fixtures; bỏ `.env`, credentials, target, node_modules. Mỗi PR chạy fmt/test/clippy và frontend build tương ứng. Gắn tag demo sau khi rehearsal.

## 5. Checklist bàn giao

- [ ] README chạy localhost và LAN, danh sách IP thực tế nội bộ.
- [ ] 4 binary cùng commit, 1 Monitor, static UI, migrations.
- [ ] Unit + integration tests, test matrix có actual result.
- [ ] File log từng Node và Monitor, CSV metrics, ảnh chụp demo.
- [ ] Báo cáo: lý thuyết, kiến trúc, thực nghiệm, giới hạn.
- [ ] Backup dataset và video demo thật đã ghi trước (dự phòng, không giả là live).

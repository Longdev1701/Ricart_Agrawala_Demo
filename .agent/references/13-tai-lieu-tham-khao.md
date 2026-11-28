# 13 — Tài liệu tham khảo

## Học thuật

1. Glenn Ricart, Ashok K. Agrawala (1981). *An optimal algorithm for mutual exclusion in computer networks*. Communications of the ACM, 24(1), 9–17. DOI: [10.1145/358527.358537](https://doi.org/10.1145/358527.358537). Căn cứ cho thuật toán REQUEST/REPLY và độ phức tạp 2(N−1). [Bản bài báo lưu tại UCF](https://www.cs.ucf.edu/courses/cop6614/fall2005/Ricart-Agrawala.pdf).
2. Leslie Lamport (1978). *Time, Clocks, and the Ordering of Events in a Distributed System*. Communications of the ACM, 21(7), 558–565. DOI: [10.1145/359545.359563](https://doi.org/10.1145/359545.359563). Căn cứ cho logical clock và happens-before.
3. [Distributed Mutual Exclusion and Leader Election — Rutgers University](https://people.cs.rutgers.edu/~pxk/classes/417/notes/mutex.html). Tài liệu hỗ trợ học và đối chiếu Lamport/RA.

## Kỹ thuật

- [The Rust Programming Language](https://doc.rust-lang.org/book/) — ownership, concurrency, errors.
- [Cargo Workspaces](https://doc.rust-lang.org/cargo/reference/workspaces.html) — tổ chức crate.
- [Tokio Tutorial](https://tokio.rs/tokio/tutorial) — async runtime.
- [Tokio Mutex](https://docs.rs/tokio/latest/tokio/sync/struct.Mutex.html) — đồng bộ async.
- [Axum](https://docs.rs/axum/latest/axum/) — HTTP API, WebSocket.
- [Reqwest](https://docs.rs/reqwest/latest/reqwest/) — HTTP client.
- [Serde](https://serde.rs/) — serialization.
- [SQLx](https://docs.rs/sqlx/latest/sqlx/) — pool, transaction, migrations.
- [PostgreSQL Documentation](https://www.postgresql.org/docs/current/) — constraints, transactions, pg_hba.conf.
- [React](https://react.dev/) và [Vite](https://vite.dev/) — frontend.
- [Mermaid](https://mermaid.js.org/) — sơ đồ trong tài liệu.

Khi viết báo cáo chính thức, ghi đúng version dependency đã cài, kết quả thực nghiệm nhóm tự thu thập và nguồn trích dẫn. Bộ plan áp dụng RA theo resource, thêm tầng transport retry, telemetry và database tập trung; đó là quyết định thiết kế của đồ án, không phải tất cả đều được quy định trong bài báo gốc.

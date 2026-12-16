-- Distributed Cinema — Idempotent Seed Data
-- Safe to run repeatedly; preserves stable IDs:
--   Showtimes: 101 (Interstellar, Room 1), 102 (Inception, Room 2), 103 (Dune: Part Two, Room 1)
--   Room 1 seats A01..E08 -> IDs 1..40 (A05 = seat_id 5)
--   Room 2 seats A01..E08 -> IDs 41..80 (A05 = seat_id 45)

-- poster_url is NULL because Booking UI renders crisp inline SVG posters offline
INSERT INTO movies (id, title, genre, duration_minutes, poster_url) VALUES
  (1, 'Interstellar', 'Khoa học viễn tưởng', 169, NULL),
  (2, 'Inception', 'Hành động / Tâm lý', 148, NULL),
  (3, 'Dune: Part Two', 'Viễn tưởng / Sử thi', 166, NULL)
ON CONFLICT DO NOTHING;

INSERT INTO rooms (id, name) VALUES
  (1, 'Phòng 1'),
  (2, 'Phòng 2')
ON CONFLICT DO NOTHING;

-- Generate deterministic seats for Room 1 (IDs 1..40) and Room 2 (IDs 41..80)
WITH rows AS (
  SELECT r, (ord - 1)::int AS r_idx
  FROM unnest(ARRAY['A', 'B', 'C', 'D', 'E']) WITH ORDINALITY AS t(r, ord)
),
cols AS (
  SELECT c
  FROM generate_series(1, 8) AS c
),
grid AS (
  SELECT
    r_idx * 8 + c AS local_id,
    r || lpad(c::text, 2, '0') AS label
  FROM rows CROSS JOIN cols
)
INSERT INTO seats (id, room_id, label)
SELECT local_id, 1, label FROM grid
UNION ALL
SELECT 40 + local_id, 2, label FROM grid
ON CONFLICT DO NOTHING;

INSERT INTO showtimes (id, movie_id, room_id, starts_at, price_vnd) VALUES
  (101, 1, 1, (CURRENT_DATE + interval '1 day' + interval '18 hours') AT TIME ZONE 'Asia/Ho_Chi_Minh', 85000),
  (102, 2, 2, (CURRENT_DATE + interval '1 day' + interval '19 hours 30 minutes') AT TIME ZONE 'Asia/Ho_Chi_Minh', 85000),
  (103, 3, 1, (CURRENT_DATE + interval '1 day' + interval '21 hours') AT TIME ZONE 'Asia/Ho_Chi_Minh', 95000)
ON CONFLICT DO NOTHING;

-- Synchronize identity sequences so future inserts never collide with seeded IDs
SELECT setval(pg_get_serial_sequence('movies', 'id'), COALESCE((SELECT MAX(id) FROM movies), 1), true);
SELECT setval(pg_get_serial_sequence('rooms', 'id'), COALESCE((SELECT MAX(id) FROM rooms), 1), true);
SELECT setval(pg_get_serial_sequence('seats', 'id'), COALESCE((SELECT MAX(id) FROM seats), 1), true);
SELECT setval(pg_get_serial_sequence('showtimes', 'id'), COALESCE((SELECT MAX(id) FROM showtimes), 1), true);

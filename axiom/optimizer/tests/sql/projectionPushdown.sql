-- Queries that read a narrow value from a wide column above a node it may be
-- computed below: a Window, a Sort, an Unnest, a GroupId, a UnionAll, and the
-- streaming EnforceDistinct and RowNumber.

-- A map lookup above a Window.
-- ordered
-- duckdb: VALUES (11, 1::BIGINT), (NULL, 2::BIGINT), (31, 3::BIGINT)
SELECT element_at(m, 'k') + 1 AS x, r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20])),
    (3, MAP(ARRAY['k', 'j'], ARRAY[30, 31]))) AS t(id, m))
ORDER BY r
----
-- A map lookup added to a Window's result.
-- duckdb: VALUES (210), (320), (NULL)
SELECT element_at(m, 'k') + next_v AS x
FROM (
  SELECT m, lead(v) OVER (ORDER BY id) AS next_v
  FROM (VALUES
    (1, 100, MAP(ARRAY['k'], ARRAY[10])),
    (2, 200, MAP(ARRAY['k'], ARRAY[20])),
    (3, 300, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, v, m))
----
-- A filter on a map lookup added to a Window's result.
-- duckdb: VALUES (2, 300)
SELECT id, next_v
FROM (
  SELECT id, m, lead(v) OVER (ORDER BY id) AS next_v
  FROM (VALUES
    (1, 100, MAP(ARRAY['k'], ARRAY[-250])),
    (2, 200, MAP(ARRAY['k'], ARRAY[20])),
    (3, 300, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, v, m))
WHERE element_at(m, 'k') + next_v > 0
----
-- A map lookup above a Sort.
-- ordered
-- duckdb: VALUES (10), (20), (30)
SELECT element_at(m, 'k') AS x
FROM (VALUES
  (3, MAP(ARRAY['k'], ARRAY[30])),
  (1, MAP(ARRAY['k'], ARRAY[10])),
  (2, MAP(ARRAY['k'], ARRAY[20]))) AS t(id, m)
ORDER BY id
----
-- A map lookup aggregated over grouping sets.
-- duckdb: VALUES (1, 10::BIGINT), (2, 30::BIGINT), (NULL, 40::BIGINT)
SELECT g, sum(element_at(m, 'k')) AS total
FROM (VALUES
  (1, MAP(ARRAY['k'], ARRAY[10])),
  (1, MAP(ARRAY['j'], ARRAY[20])),
  (2, MAP(ARRAY['k'], ARRAY[30]))) AS t(g, m)
GROUP BY ROLLUP(g)
----
-- A map lookup above a UnionAll: one leg holds the map in a Window, the other
-- reads it from its input.
-- duckdb: VALUES (10, 1::BIGINT), (NULL, 2::BIGINT), (30, 3::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
  UNION ALL
  SELECT m, BIGINT '3' AS r
  FROM (VALUES (MAP(ARRAY['k'], ARRAY[30]))) AS u(m))
----
-- A map lookup above a UnionAll of two Windows, with a filter that moves into
-- both legs.
-- duckdb: VALUES (10, 1::BIGINT), (40, 1::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT id, m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
  UNION ALL
  SELECT id, m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (3, MAP(ARRAY['k'], ARRAY[30])),
    (4, MAP(ARRAY['k'], ARRAY[40]))) AS u(id, m)
  WHERE id <> 3)
WHERE id IN (1, 4)
----
-- A map lookup above a Project over a UnionAll whose one leg holds the map in a
-- Window.
-- duckdb: VALUES (10, 1::BIGINT, true), (NULL, 2::BIGINT, true), (30, 3::BIGINT, true)
SELECT element_at(m, 'k') AS x, r, z >= 0 AS p
FROM (
  SELECT m, r, rand() AS z
  FROM (
    SELECT m, row_number() OVER (ORDER BY id) AS r
    FROM (VALUES
      (1, MAP(ARRAY['k'], ARRAY[10])),
      (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
    UNION ALL
    SELECT m, BIGINT '3' AS r
    FROM (VALUES (MAP(ARRAY['k'], ARRAY[30]))) AS u(m)))
----
-- A map lookup above a Window over a UnionAll whose leg is a Project over
-- another UnionAll with a Window in a leg.
-- duckdb: VALUES (10, 1::BIGINT, true), (NULL, 2::BIGINT, true), (30, 3::BIGINT, true), (40, 4::BIGINT, true), (35, 5::BIGINT, true), (45, 6::BIGINT, true)
SELECT element_at(m, 'k') AS x, s, z >= 0 AS p
FROM (
  SELECT m, z, row_number() OVER (ORDER BY r) AS s
  FROM (
    SELECT m, r, rand() AS z
    FROM (
      SELECT m, row_number() OVER (ORDER BY id) AS r
      FROM (VALUES
        (1, MAP(ARRAY['k'], ARRAY[10])),
        (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
      UNION ALL
      SELECT m, r
      FROM (VALUES
        (MAP(ARRAY['k'], ARRAY[30]), BIGINT '3'),
        (MAP(ARRAY['k'], ARRAY[35]), BIGINT '5')) AS u(m, r))
    UNION ALL
    SELECT m, r, DOUBLE '1'
    FROM (VALUES
      (MAP(ARRAY['k'], ARRAY[40]), BIGINT '4'),
      (MAP(ARRAY['k'], ARRAY[45]), BIGINT '6')) AS w(m, r)))
----
-- A map lookup added to a non-deterministic column, below a Window, over a
-- UnionAll whose one leg holds the map in a Window.
-- duckdb: VALUES (11, 1::BIGINT), (NULL, 2::BIGINT), (31, 3::BIGINT), (NULL, 4::BIGINT)
SELECT element_at(m, 'k') + IF(z >= 0, 1, 0) AS a, s
FROM (
  SELECT m, z, row_number() OVER (ORDER BY r) AS s
  FROM (
    SELECT m, r, rand() AS z
    FROM (
      SELECT m, row_number() OVER (ORDER BY id) AS r
      FROM (VALUES
        (1, MAP(ARRAY['k'], ARRAY[10])),
        (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
      UNION ALL
      SELECT m, r
      FROM (VALUES
        (MAP(ARRAY['k'], ARRAY[30]), BIGINT '3'),
        (MAP(ARRAY['j'], ARRAY[35]), BIGINT '4')) AS u(m, r))))
----
-- A map lookup that both a Window and a value above the Window read, where
-- the value also reads a non-deterministic column from below the Window.
-- duckdb: VALUES (11, 1::BIGINT), (21, 2::BIGINT), (31, 3::BIGINT)
SELECT element_at(m, 'k') + IF(z >= 0, 1, 0) AS a, r
FROM (
  SELECT m, z, row_number() OVER (ORDER BY element_at(m, 'k')) AS r
  FROM (
    SELECT m, rand() AS z
    FROM (VALUES
      (MAP(ARRAY['k'], ARRAY[30])),
      (MAP(ARRAY['k'], ARRAY[10])),
      (MAP(ARRAY['k'], ARRAY[20]))) AS t(m)))
----
-- An element of an array looked up in a map that an Unnest repeats, at the
-- Unnest's ordinality, below a Window.
-- duckdb: SELECT k, e, k * 1000 + e AS x, lead(e) OVER (PARTITION BY k ORDER BY e) AS next_e FROM range(1, 9) AS t(k), range(1, 9) AS u(e)
WITH t AS (
  SELECT k,
    MAP(ARRAY[BIGINT '7', BIGINT '218'],
        ARRAY[sequence(BIGINT '1', BIGINT '8'),
              transform(sequence(BIGINT '1', BIGINT '8'), y -> k * 1000 + y)]) AS m
  FROM UNNEST(sequence(BIGINT '1', BIGINT '8')) AS t(k)
), u AS (
  SELECT k, e, element_at(element_at(m, 218), n) AS x
  FROM t
  CROSS JOIN UNNEST(element_at(m, 7)) WITH ORDINALITY AS u(e, n)
)
SELECT k, e, x,
  lead(e) OVER (PARTITION BY k ORDER BY e) AS next_e
FROM u
----
-- A map lookup as a grouping key above a Window.
-- duckdb: VALUES (10, 3::BIGINT), (NULL, 2::BIGINT), (30, 4::BIGINT)
SELECT element_at(m, 'k') AS g, max(r) AS max_r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20])),
    (3, MAP(ARRAY['k'], ARRAY[10])),
    (4, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, m))
GROUP BY 1
----
-- A map lookup as a join key above a Window.
-- duckdb: VALUES (1::BIGINT), (3::BIGINT)
SELECT w.r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20])),
    (3, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, m)) w
JOIN (VALUES (10), (30)) AS u(x) ON element_at(w.m, 'k') = u.x
----
-- A map lookup added to a scalar subquery with a LIMIT, which asserts the
-- subquery returns at most one row.
-- duckdb: VALUES (110), (NULL), (330)
SELECT element_at(m, 'k') + (
  SELECT u.x FROM (VALUES (1, 100), (3, 300)) AS u(y, x) WHERE u.y = t.id LIMIT 2) AS s
FROM (VALUES
  (1, MAP(ARRAY['k'], ARRAY[10])),
  (2, MAP(ARRAY['j'], ARRAY[20])),
  (3, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, m)
----
-- A map lookup above a Window over a join.
-- duckdb: VALUES (10, 1::BIGINT), (30, 2::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT t.m, row_number() OVER (ORDER BY t.id) AS r
  FROM (VALUES
    (1, MAP(ARRAY['k'], ARRAY[10])),
    (2, MAP(ARRAY['j'], ARRAY[20])),
    (3, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, m)
  JOIN (VALUES (1), (3)) AS u(y) ON t.id = u.y)
----
-- A map lookup above a Window over a UNION ALL.
-- duckdb: VALUES (10, 1::BIGINT), (NULL, 2::BIGINT), (30, 3::BIGINT), (40, 4::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (
    SELECT * FROM (VALUES
      (1, MAP(ARRAY['k'], ARRAY[10])),
      (2, MAP(ARRAY['j'], ARRAY[20]))) AS t(id, m)
    UNION ALL
    SELECT * FROM (VALUES
      (3, MAP(ARRAY['k'], ARRAY[30])),
      (4, MAP(ARRAY['k'], ARRAY[40]))) AS u(id, m)))
----
-- A map lookup above a Window over an aggregation.
-- duckdb: VALUES (10, 1::BIGINT), (NULL, 2::BIGINT), (30, 3::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT m, row_number() OVER (ORDER BY id) AS r
  FROM (
    SELECT id, arbitrary(m) AS m
    FROM (VALUES
      (1, MAP(ARRAY['k'], ARRAY[10])),
      (2, MAP(ARRAY['j'], ARRAY[20])),
      (3, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, m)
    GROUP BY id))
----
-- A map lookup added to a Window's result, read through a projection that
-- also computes rand(), with a filter on the rand() value.
-- duckdb: VALUES (210), (320), (NULL)
SELECT element_at(m, 'k') + next_v AS x
FROM (
  SELECT m, next_v, rand() AS z
  FROM (
    SELECT m, lead(v) OVER (ORDER BY id) AS next_v
    FROM (VALUES
      (1, 100, MAP(ARRAY['k'], ARRAY[10])),
      (2, 200, MAP(ARRAY['k'], ARRAY[20])),
      (3, 300, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, v, m)))
WHERE z < 2
----
-- The same query without the filter on the rand() value.
-- duckdb: VALUES (210), (320), (NULL)
SELECT x
FROM (
  SELECT element_at(m, 'k') + next_v AS x, z
  FROM (
    SELECT m, next_v, rand() AS z
    FROM (
      SELECT m, lead(v) OVER (ORDER BY id) AS next_v
      FROM (VALUES
        (1, 100, MAP(ARRAY['k'], ARRAY[10])),
        (2, 200, MAP(ARRAY['k'], ARRAY[20])),
        (3, 300, MAP(ARRAY['k'], ARRAY[30]))) AS t(id, v, m))))
----
-- Map lookups in an IF whose condition reads a Window's result, and outside
-- it, above another Window.
-- duckdb: VALUES (1, 3), (12, 1), (23, 2)
SELECT IF(n2 > 0, element_at(m, 'k'), 0) + element_at(m, 'j') AS x, r
FROM (
  SELECT m, r, lead(v) OVER (ORDER BY id) AS n2
  FROM (
    SELECT id, v, m, row_number() OVER (ORDER BY v) AS r
    FROM (VALUES
      (1, 10, MAP(ARRAY['k', 'j'], ARRAY[10, 2])),
      (2, 20, MAP(ARRAY['k', 'j'], ARRAY[20, 3])),
      (3, 30, MAP(ARRAY['k', 'j'], ARRAY[30, 1]))) AS t(id, v, m)))
----
-- array_min(arr) read by stacked Windows: as one Window's function argument
-- and as another's order key, above a Window that partitions differently.
-- duckdb: VALUES ('x', 4, 0::BIGINT, 1), ('x', NULL, 1::BIGINT, 1), ('x', NULL, 0::BIGINT, 2)
WITH t AS (
  SELECT * FROM (VALUES
    ('x', 1, 7, 5, ARRAY[3, 9]),
    ('x', 2, 7, NULL, ARRAY[1, 4]),
    ('x', 3, 8, 6, ARRAY[2, 2])) AS t(a, b, c, d, arr)
), u AS (
  SELECT a, b, c, d, array_min(arr) AS mn, array_max(arr) AS mx
  FROM t
), v AS (
  SELECT *,
    min(mn) OVER (PARTITION BY a, c) AS lo,
    lag(mx) OVER (PARTITION BY a, c ORDER BY mn, mx) AS prev,
    sum(IF(d IS NULL, 1, 0)) OVER (PARTITION BY a, b) AS n
  FROM u
)
SELECT a, prev, n, lo FROM v
----
-- A map lookup read above two Windows, and inside a Window function argument
-- that also calls rand(), between them.
-- duckdb: VALUES (3, 3::BIGINT, 1::BIGINT), (4, 7::BIGINT, 2::BIGINT)
SELECT element_at(m, 'k') AS x, s, r1
FROM (
  SELECT m, r1,
    sum(element_at(m, 'k') + CAST(rand() * 0 AS BIGINT)) OVER (ORDER BY v) AS s
  FROM (
    SELECT m, v, row_number() OVER (ORDER BY id) AS r1
    FROM (VALUES
      (1, 10, MAP(ARRAY['k'], ARRAY[3])),
      (2, 20, MAP(ARRAY['k'], ARRAY[4]))) AS t(id, v, m)))
----
-- A map lookup above a Window, over a projection that also computes rand(),
-- over an Unnest that repeats the map.
-- duckdb: VALUES (3, 1::BIGINT, true), (3, 2::BIGINT, true), (4, 3::BIGINT, true)
SELECT element_at(m, 'k') AS x, r, z < 2 AS ok
FROM (
  SELECT m, z, row_number() OVER (ORDER BY e) AS r
  FROM (
    SELECT m, e, rand() AS z
    FROM (VALUES
      (MAP(ARRAY['k'], ARRAY[3]), ARRAY[5, 6]),
      (MAP(ARRAY['k'], ARRAY[4]), ARRAY[7])) AS t(m, a)
    CROSS JOIN UNNEST(a) AS u(e)))
----
-- A map lookup returned both on its own and in an IF branch whose condition
-- reads a Window's result, above two Windows.
-- duckdb: VALUES (1, 2e0, 0.5e0, 2::BIGINT, 5e0, 0e0), (1, 5e0, 0e0, 1::BIGINT, 5e0, 0e0)
SELECT *, IF(r <= 5, 0.0, y) AS z
FROM (
  SELECT *,
    row_number() OVER (PARTITION BY k ORDER BY x DESC) AS r,
    max(x) OVER (PARTITION BY k) AS mx
  FROM (
    SELECT k, element_at(m, 6) AS x, COALESCE(element_at(m, 7), 0e0) AS y
    FROM (VALUES
      (1, MAP(ARRAY[6, 7], ARRAY[2e0, 0.5e0])),
      (1, MAP(ARRAY[6], ARRAY[5e0]))) AS t(k, m)))
----
-- A filter above a Window reads an expression that a projection below the
-- Window also computes, over a second Window that computes it for its own
-- function and filter.
SELECT a
FROM (
  SELECT t.*, min(h) OVER (PARTITION BY k) AS s
  FROM (
    SELECT a, k, IF(g, 3, v) AS h
    FROM (
      SELECT u.*, min(IF(g, 3, v)) OVER (PARTITION BY k) AS f
      FROM (VALUES (1, 1, true, 5), (2, 1, false, 1), (3, 2, false, 7)) AS u(a, k, g, v))
    WHERE IF(g, 3, v) = f) AS t)
WHERE h = s
----
-- A map lookup below two Windows, each with an IF over the result of the one
-- below.
-- duckdb: VALUES (1::BIGINT), (NULL)
SELECT IF(c = 0, row_number() OVER (PARTITION BY c ORDER BY a), NULL)
FROM (
  SELECT *, IF(r <= 6, 0, 1) AS c
  FROM (
    SELECT *, IF(d, row_number() OVER (ORDER BY a), NULL) AS r
    FROM (
      SELECT a, m[1] = 1 AS d
      FROM (VALUES (1, MAP(ARRAY[1], ARRAY[1])), (2, MAP(ARRAY[2], ARRAY[2]))) AS t(a, m))))
----
-- A map lookup below three Windows, each with an IF over the result of the one
-- below.
-- duckdb: VALUES (1::BIGINT), (NULL)
SELECT IF(c = 0, row_number() OVER (ORDER BY a), NULL)
FROM (
  SELECT *, IF(q <= 9, 0, 1) AS c
  FROM (
    SELECT *, IF(r <= 9, row_number() OVER (PARTITION BY r <= 9 ORDER BY a), NULL) AS q
    FROM (
      SELECT *, IF(d, row_number() OVER (ORDER BY a), NULL) AS r
      FROM (
        SELECT a, m[1] = 1 AS d
        FROM (VALUES (1, MAP(ARRAY[1], ARRAY[1])), (2, MAP(ARRAY[1], ARRAY[0]))) AS t(a, m)))))
----
-- Two map lookups, each below a chain of Windows with IFs over the results of
-- the ones below, under an Unnest and two more Windows.
-- duckdb: VALUES (1, 1::BIGINT, 1::BIGINT), (2, NULL, NULL)
SELECT a, u1, u2
FROM (
  SELECT *,
    IF(x = 0, row_number() OVER (ORDER BY a), NULL) AS u1,
    IF(y = 0, row_number() OVER (ORDER BY a), NULL) AS u2
  FROM (
    SELECT *, IF(g = 1, 0, 1) AS x, IF(h = 1, 0, 1) AS y
    FROM (
      SELECT *,
        IF(o IS NOT NULL, row_number() OVER (ORDER BY a), NULL) AS g,
        IF(w IS NOT NULL, row_number() OVER (PARTITION BY w IS NOT NULL ORDER BY a), NULL) AS h
      FROM (
        SELECT *,
          IF(d, row_number() OVER (ORDER BY a), NULL) AS o,
          IF(p, row_number() OVER (ORDER BY a), NULL) AS w
        FROM (
          SELECT a, m[1] = 1 AS d, m[2] = 1 AS p
          FROM (VALUES (1, MAP(ARRAY[1, 2], ARRAY[1, 1])), (2, MAP(ARRAY[1, 2], ARRAY[0, 0]))) AS t(a, m)))))
  CROSS JOIN UNNEST(ARRAY[1]) AS u(e))
----
-- A map lookup above a row_number() without ORDER BY.
-- duckdb: VALUES (5, 1::BIGINT), (6, 1::BIGINT)
SELECT element_at(m, 'k') AS x, r
FROM (
  SELECT m, row_number() OVER (PARTITION BY k) AS r
  FROM (VALUES (1, MAP(ARRAY['k'], ARRAY[5])), (2, MAP(ARRAY['k'], ARRAY[6]))) AS t(k, m))
----
-- A map lookup combined with a scalar subquery that has a LIMIT.
-- duckdb: VALUES (15), (26)
SELECT element_at(m, 'k') + (
  SELECT u.x
  FROM (VALUES (1, 10), (2, 20)) AS u(y, x)
  WHERE u.y = t.v
  LIMIT 2)
FROM (VALUES (1, MAP(ARRAY['k'], ARRAY[5])), (2, MAP(ARRAY['k'], ARRAY[6]))) AS t(v, m)

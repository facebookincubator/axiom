-- setup_file: common_setup.sql
-- setup
-- A graph without cycles: 1 reaches 2, 3, 4 and 5; 6 reaches 7.
CREATE TABLE edges AS
  SELECT * FROM (VALUES
    (1, 2),
    (1, 3),
    (2, 4),
    (3, 4),
    (4, 5),
    (6, 7)
  ) AS v(src, dst)
-- end_setup

-- The functions are logical_plan::test::TestTableFunctions.

-- Arguments bind by position. above_then_all reads its table twice.
-- duckdb: SELECT a AS k FROM t WHERE a > 1 UNION ALL SELECT a FROM t
SELECT * FROM TABLE(above_then_all(TABLE(SELECT a AS k FROM t), 1))
----
-- Arguments bind by name, and an omitted one takes its default.
-- duckdb: SELECT a AS k FROM t WHERE a > 0 UNION ALL SELECT a FROM t
SELECT * FROM TABLE(above_then_all(input => TABLE(SELECT a AS k FROM t)))
----
-- An INTEGER column and an INTEGER constant are coerced to BIGINT.
-- duckdb: SELECT a AS k FROM t WHERE a > 2 UNION ALL SELECT a FROM t
SELECT * FROM TABLE(above_then_all(
  threshold => 2, input => TABLE(SELECT CAST(a AS INTEGER) AS k FROM t)))
----
-- A table of unnamed fields receives the argument's columns by position.
-- columns
-- duckdb: SELECT b + a AS total FROM t
SELECT * FROM TABLE(row_sum(TABLE(SELECT b, a FROM t)))
----
-- A type variable binds to the column's type, which the output's array has.
-- The count is a constant.
-- duckdb: SELECT [CAST(a AS VARCHAR), CAST(a AS VARCHAR)] AS k FROM t
SELECT * FROM TABLE(repeat(TABLE(SELECT CAST(a AS VARCHAR) AS k FROM t), 2))
----
-- The count is a column of the input, which the other signature takes.
-- duckdb: SELECT list_transform(range(a), x -> b) AS k FROM t
SELECT * FROM TABLE(repeat(TABLE(SELECT b AS k, CAST(a AS INTEGER) AS count FROM t)))
----
-- A function of constants only, with two signatures: the call binds to the
-- one its arguments match.
-- columns
-- duckdb: SELECT range AS sequential_number FROM range(1, 6)
SELECT * FROM TABLE(sequence(5))
----
-- duckdb: SELECT range AS sequential_number FROM range(3, 6)
SELECT * FROM TABLE(sequence(3, 5))
----
-- duckdb: SELECT range AS sequential_number FROM range(1, 11, 3)
SELECT * FROM TABLE(sequence(start => 1, stop => 10, step => 3))
----
-- A function that expands into a recursive loop.
-- duckdb: WITH RECURSIVE r(vertex) AS (
--   SELECT 1
--   UNION ALL
--   SELECT e.dst FROM r JOIN edges e ON r.vertex = e.src
--  )
--  SELECT DISTINCT vertex FROM r
SELECT * FROM TABLE(reachable(TABLE(edges), source => 1))
----
-- A call's result composes with the rest of the query.
-- duckdb: SELECT k, count(*)
--   FROM (SELECT a AS k FROM t WHERE a > 1 UNION ALL SELECT a FROM t) x
--   JOIN t ON x.k = t.a
--   GROUP BY k
SELECT k, count(*)
FROM TABLE(above_then_all(TABLE(SELECT a AS k FROM t), 1)) x
JOIN t ON x.k = t.a
GROUP BY k
----
-- Two loops in one query: the vertices reachable from both 2 and 3.
-- duckdb: WITH RECURSIVE
--   r2(vertex) AS (
--     SELECT 2 UNION SELECT e.dst FROM r2 JOIN edges e ON r2.vertex = e.src),
--   r3(vertex) AS (
--     SELECT 3 UNION SELECT e.dst FROM r3 JOIN edges e ON r3.vertex = e.src)
--  SELECT vertex FROM r2 INTERSECT SELECT vertex FROM r3
SELECT x.vertex
FROM TABLE(reachable(TABLE(edges), 2)) x
JOIN TABLE(reachable(TABLE(edges), 3)) y ON x.vertex = y.vertex
----
-- Each vertex with the smallest vertex of its component, 1 for the first five
-- and 6 for 6 and 7. The edges with a null endpoint are ignored. Nothing is
-- broadcast, so the state stays partitioned.
-- session: optimizer.broadcast_size_limit = 0B
-- duckdb: WITH RECURSIVE
--   u(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
--   r(v, w) AS (SELECT a, a FROM u UNION SELECT r.v, u.b FROM r JOIN u ON r.w = u.a)
--  SELECT v AS vertex, min(w) AS label FROM r GROUP BY v
SELECT *
FROM TABLE(connected_components(TABLE(
  SELECT src, dst FROM edges
  UNION ALL
  SELECT * FROM (VALUES (CAST(8 AS BIGINT), CAST(NULL AS BIGINT)),
                        (CAST(NULL AS BIGINT), CAST(1 AS BIGINT))) AS v(src, dst))))
----
-- The same labels when the jump join is forced to ship its keys.
-- session: optimizer.broadcast_size_limit = 0B
-- duckdb: WITH RECURSIVE
--   u(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
--   r(v, w) AS (SELECT a, a FROM u UNION SELECT r.v, u.b FROM r JOIN u ON r.w = u.a)
--  SELECT v AS vertex, min(w) AS label FROM r GROUP BY v
SELECT *
FROM TABLE(connected_components(
  TABLE(edges),
  hints => MAP(ARRAY['force_ship_keys'], ARRAY['true'])))
----
-- A call's table argument is itself a call.
-- duckdb: SELECT range * 11 AS total FROM range(1, 4)
SELECT *
FROM TABLE(row_sum(TABLE(
  SELECT sequential_number, sequential_number * 10
  FROM TABLE(sequence(3)))))
----
-- A call in an IN subquery.
-- duckdb: SELECT a, b FROM t WHERE a IN (SELECT range FROM range(2, 4))
SELECT a, b
FROM t
WHERE a IN (SELECT sequential_number FROM TABLE(sequence(2, 3)))
----
-- A call in a CTE that the query reads twice.
-- duckdb: WITH s AS (SELECT range AS n FROM range(1, 5))
--  SELECT x.n, y.n FROM s x JOIN s y ON x.n + 1 = y.n
WITH s AS (SELECT sequential_number AS n FROM TABLE(sequence(4)))
SELECT x.n, y.n
FROM s x
JOIN s y ON x.n + 1 = y.n
----
-- A call's array output unnested.
-- duckdb: SELECT a AS x FROM t, range(3)
SELECT x
FROM TABLE(repeat(TABLE(SELECT a AS k FROM t), 3))
CROSS JOIN UNNEST(k) AS u(x)
----
-- A call over an aggregation, sorted and limited.
-- ordered
-- duckdb: SELECT k
--  FROM (
--    SELECT k FROM (SELECT max(b) AS k FROM t GROUP BY a) WHERE k > 50
--    UNION ALL
--    SELECT max(b) FROM t GROUP BY a)
--  ORDER BY k DESC
--  LIMIT 3
SELECT k
FROM TABLE(above_then_all(TABLE(SELECT max(b) AS k FROM t GROUP BY a), 50))
ORDER BY k DESC
LIMIT 3

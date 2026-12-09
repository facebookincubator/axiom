-- setup_file: common_setup.sql

-- UNION ALL queries. Uses table t(a BIGINT, b BIGINT, c DOUBLE) with 15
-- rows across 3 splits (a in {1,2,3}). See sql/set.sql for the full data.
--
-- ROW subfield access in UNION ALL with positional subscript.
-- duckdb: VALUES (1), (3)
SELECT x[1] FROM (SELECT ROW(1, 2) AS x UNION ALL SELECT ROW(3, 4))
----
-- ROW subfield access in UNION ALL with named field.
-- duckdb: VALUES (1), (3)
SELECT x.a FROM (SELECT ROW(1 AS a, 2 AS b) AS x UNION ALL SELECT ROW(3 AS a, 4 AS b))
----
-- A row built in each leg and read through one field.
-- duckdb: SELECT a FROM t WHERE a = 1 UNION ALL SELECT b FROM t WHERE a = 2
SELECT x[1]
FROM (
  SELECT ROW(a, b, c) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, a, c) FROM t WHERE a = 2
)
----
-- A field read only by a join condition.
-- duckdb: SELECT v.p, u.c FROM (SELECT a AS p, b AS q, c AS r FROM t WHERE a = 1 UNION ALL SELECT b, a, c FROM t WHERE a = 2) v JOIN t u ON v.q = u.b
SELECT v.x[1], u.c
FROM (
  SELECT ROW(a, b, c) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, a, c) FROM t WHERE a = 2
) v
JOIN t u ON v.x[2] = u.b
----
-- A row with named fields.
-- duckdb: SELECT b FROM t WHERE a = 1 UNION ALL SELECT a FROM t WHERE a = 2
SELECT x.g
FROM (
  SELECT ROW(a AS f, b AS g, c AS h) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b AS f, a AS g, c AS h) FROM t WHERE a = 2
)
----
-- ORDER BY a field of an output row column named like a leg's table alias.
-- duckdb: VALUES (100)
SELECT x
FROM (
  SELECT ROW(10 - x AS x) AS t, x FROM (VALUES 1, 2, 3) t(x)
  UNION ALL
  SELECT ROW(0 AS x), 100
  ORDER BY t.x
  LIMIT 1
)
----
-- A field beside the whole row, which a comparison reads.
-- duckdb: SELECT p, p = 1 AND q = 10 AND r = 1.5 FROM (SELECT a AS p, b AS q, c AS r FROM t WHERE a = 1 UNION ALL SELECT b, a, c FROM t WHERE a = 2)
SELECT x[1], x = ROW(1, 10, 1.5)
FROM (
  SELECT ROW(a, b, c) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, a, c) FROM t WHERE a = 2
)
----
-- One leg builds the same row for two positions, read through different fields.
-- duckdb: SELECT p, q FROM (SELECT a AS p, b AS q FROM t WHERE a = 1 UNION ALL SELECT b, b FROM t WHERE a = 2)
SELECT x[1], y[2]
FROM (
  SELECT ROW(a, b, c) AS x, ROW(a, b, c) AS y FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, a, c), ROW(a, b, c) FROM t WHERE a = 2
)
----
-- Two fields with one name and different types, the second read by position.
-- duckdb: SELECT c FROM t WHERE a IN (1, 2)
SELECT x[2]
FROM (
  SELECT ROW(a AS f, c AS f) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b AS f, c AS f) FROM t WHERE a = 2
)
----
-- A nested row read whole through a field, beside a field of it.
-- duckdb: SELECT p = 1 AND q = 10, q FROM (SELECT a AS p, b AS q, c AS r FROM t WHERE a = 1 UNION ALL SELECT b, a, c FROM t WHERE a = 2)
SELECT x[1] = ROW(1, 10), x[1][2]
FROM (
  SELECT ROW(ROW(a, b), c) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(ROW(b, a), c) FROM t WHERE a = 2
)
----
-- Nested rows, read through one field of each.
-- duckdb: SELECT a, b FROM t WHERE a = 1 UNION ALL SELECT b, a FROM t WHERE a = 2
SELECT x[1][1], x[2][2]
FROM (
  SELECT ROW(ROW(a, b), ROW(a, b)) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(ROW(b, a), ROW(b, a)) FROM t WHERE a = 2
)
----
-- Repeated arguments, read through the second field.
-- duckdb: SELECT a FROM t WHERE a = 1 UNION ALL SELECT b FROM t WHERE a = 2
SELECT x[2]
FROM (
  SELECT ROW(a, a) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, b) FROM t WHERE a = 2
)
----
-- Arguments of ARRAY, MAP and ROW type that no reader takes.
-- duckdb: SELECT a FROM t WHERE a = 1 UNION ALL SELECT b FROM t WHERE a = 2
SELECT x[1]
FROM (
  SELECT ROW(a, ARRAY[b], MAP(ARRAY[a], ARRAY[c]), ROW(b, c)) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, ARRAY[a], MAP(ARRAY[b], ARRAY[c]), ROW(a, c)) FROM t WHERE a = 2
)
----
-- A nondeterministic argument that no reader takes.
-- duckdb: SELECT a FROM t
SELECT x[1] FROM (SELECT ROW(a, rand(), c) AS x FROM t)
----
-- An argument that no reader takes is not evaluated, so its error does not fail
-- the query.
-- duckdb: SELECT a FROM t WHERE a = 1 UNION ALL SELECT b FROM t WHERE a = 2
SELECT x[1]
FROM (
  SELECT ROW(a, b / 0) AS x FROM t WHERE a = 1
  UNION ALL
  SELECT ROW(b, a) FROM t WHERE a = 2
)
----
-- UNION ALL mixing EXCEPT (multi-task) with Values (single-task).
SELECT * FROM (SELECT a FROM t EXCEPT SELECT a FROM t WHERE a > 2) UNION ALL SELECT 42
----
-- UNION ALL mixing INTERSECT (multi-task, semi-join) with Values
-- (single-task). INTERSECT goes through a different code path than EXCEPT
-- (semi-join vs anti-join).
SELECT * FROM (
  SELECT a FROM t WHERE a <= 2
  INTERSECT
  SELECT a FROM t WHERE a = 1
) UNION ALL SELECT 42
----
-- UNION ALL with a multi-task input (EXCEPT) and multiple single-task
-- inputs. Exercises grouping of multiple kSingle legs into one wrap.
SELECT * FROM (
  SELECT a FROM t WHERE a <= 2
  EXCEPT
  SELECT a FROM t WHERE a = 1
) UNION ALL SELECT 42 UNION ALL SELECT 99
----
-- UNION ALL mixing DISTINCT subquery with scan.
SELECT * FROM (SELECT DISTINCT a FROM t) UNION ALL (SELECT a FROM t)
----
-- A repeated output remains valid when one leg is an empty DISTINCT.
WITH empty_values AS (
  SELECT
    CAST(NULL AS VARCHAR) AS a,
    CAST(NULL AS VARCHAR) AS b,
    CAST(NULL AS INTEGER) AS x
  WHERE false
),
distinct_empty AS (
  SELECT DISTINCT a, b, x FROM empty_values
),
values_leg(a, b, x) AS (
  VALUES ('p', 'q', 1), ('r', 's', 2)
)
SELECT a, b, x, x AS y FROM distinct_empty
UNION ALL
SELECT a, b, x, x AS y FROM values_leg
----
-- UNION ALL of DISTINCT (kFixed N) and Values (kSingle).
SELECT a FROM (
  SELECT DISTINCT a FROM t UNION ALL SELECT 42
)
----
-- UNION ALL of DISTINCT (kFixed N) and global aggregation (kSingle).
SELECT a FROM (
  SELECT DISTINCT a FROM t UNION ALL SELECT COUNT(*) AS a FROM t
)
----
-- UNION ALL of DISTINCT (kFixed N) and LIMIT (kSingle). LIMIT 3 without
-- ORDER BY is non-deterministic, so verify row count only.
-- 3 distinct + 3 from LIMIT = 6 rows total.
-- count 6
SELECT a FROM (
  SELECT DISTINCT a FROM t
  UNION ALL
  SELECT a FROM (SELECT a FROM t LIMIT 3)
)
----
-- ORDER BY over UNION ALL of scan + Values. Verifies the gather above the
-- union and the merging exchange feeding ORDER BY.
SELECT * FROM (
  SELECT a FROM t
  UNION ALL SELECT 42
) ORDER BY 1
----
-- GROUP BY over UNION ALL where both legs are independently sorted on the
-- grouping key.
SELECT a, count(*) c FROM (
  (SELECT a FROM t ORDER BY a)
  UNION ALL
  (SELECT a FROM t ORDER BY a)
) GROUP BY a
----
-- Projecting the same source column twice (once aliased, once raw) inside
-- a CTE must not produce duplicate output column names downstream.
WITH
  t1 AS (
    SELECT b AS x, b, "row_number"() OVER () c
    FROM (VALUES (100)) AS _(b)
  ),
  u AS (
    SELECT y AS x, null b, null c
    FROM (VALUES (100)) AS _(y)
  )
SELECT * FROM t1 WHERE c = 1
UNION ALL
SELECT * FROM u WHERE c = 1
----
-- Projecting the same source column twice where one alias equals the
-- source column's own name (`b`) must not produce duplicate output
-- column names downstream.
WITH
  v AS (
    SELECT b AS bb, b, "row_number"() OVER (ORDER BY b) c FROM t
  ),
  u AS (
    SELECT null bb, null b, null c
  )
SELECT * FROM v WHERE c = 1
UNION ALL
SELECT * FROM u
----
-- A window function with a compound partition key (a + b), as a direct UNION
-- ALL leg, projects the correct columns.
SELECT * FROM (
  SELECT a, b, "row_number"() OVER (PARTITION BY a + b) AS r FROM t
)
UNION ALL
SELECT a, b, a AS r FROM t WHERE a = 999
----
-- A UNION ALL of a joined leg and a leg that unnests an array.
SELECT u.a
FROM (VALUES (1)) u(a)
JOIN (VALUES (1)) v(b) ON u.a = v.b
UNION ALL
SELECT w.x FROM (VALUES (ARRAY[1])) v(arr) CROSS JOIN UNNEST(arr) AS w(x)
----
-- UNION ALL of a grouped leg and a single-task leg whose EXISTS subquery
-- reads the table. The subquery matches, so the leg emits its row alongside
-- the grouped rows.
SELECT a FROM t GROUP BY a
UNION ALL
SELECT 42 WHERE EXISTS (SELECT 1 FROM t)
----
-- The same with NOT EXISTS. Its subquery matches nothing, so that leg also
-- emits its row.
SELECT a FROM t GROUP BY a
UNION ALL
SELECT 42 WHERE NOT EXISTS (SELECT 1 FROM t WHERE a > 100)

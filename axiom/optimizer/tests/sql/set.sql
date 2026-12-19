-- setup_file: common_setup.sql

-- Table t(a BIGINT, b BIGINT, c DOUBLE) with 15 rows across 3 splits:
--   a |   b |    c
--  ---+-----+------
--   1 |  10 |  1.5
--   2 |  20 |  2.5
--   3 |  30 |  3.5
--   1 |  40 |  4.5
--   2 |  50 |  5.5
--   3 |  60 |  6.5
--   1 |  70 |  7.5
--   2 |  80 |  8.5
--   3 |  90 |  9.5
--   1 | 100 | 10.5
--   2 | 110 | 11.5
--   3 | 120 | 12.5
--   1 | 130 | 13.5
--   2 | 140 | 14.5
--   3 | 150 | 15.5
--
-- DuckDB 0.8.1 silently ignores the ALL keyword in EXCEPT ALL / INTERSECT ALL
-- and returns DISTINCT results. Use '-- duckdb: VALUES(...)' to hardcode
-- expected results until DuckDB is upgraded.
--
-- Partial duplicate removal: the right side removes some but not all copies.
-- Left (a < 3): {1x5, 2x5}, Right (a <= 1 AND b <= 40): {1x2}
-- EXCEPT ALL: 5-2=3 ones, 5-0=5 twos = {1x3, 2x5} = 8 rows.
-- EXCEPT would give {2} = 1 row (removes all ones).
-- duckdb: VALUES (1), (1), (1), (2), (2), (2), (2), (2)
SELECT a FROM t WHERE a < 3
EXCEPT ALL
SELECT a FROM t WHERE a <= 1 AND b <= 40
----
-- EXCEPT ALL followed by grouping, with multiple copies of each result key.
-- duckdb: VALUES (1, 3), (2, 5)
SELECT a, count(*) FROM (
  SELECT a FROM t WHERE a < 3
  EXCEPT ALL
  SELECT a FROM t WHERE a <= 1 AND b <= 40
) GROUP BY a
----
-- Same query with EXCEPT (DISTINCT).
-- duckdb: VALUES (2)
SELECT a FROM t WHERE a < 3
EXCEPT
SELECT a FROM t WHERE a <= 1 AND b <= 40
----
-- Partial duplicate retention.
-- Left (a < 3): {1x5, 2x5}, Right (a <= 1 AND b <= 40): {1x2}
-- INTERSECT ALL: min(5,2)=2 ones, min(5,0)=0 twos = {1x2} = 2 rows.
-- INTERSECT would give {1} = 1 row.
-- duckdb: VALUES (1), (1)
SELECT a FROM t WHERE a < 3
INTERSECT ALL
SELECT a FROM t WHERE a <= 1 AND b <= 40
----
-- Same query with INTERSECT (DISTINCT).
-- duckdb: VALUES (1)
SELECT a FROM t WHERE a < 3
INTERSECT
SELECT a FROM t WHERE a <= 1 AND b <= 40
----
-- Right side has more copies than left: EXCEPT ALL returns empty.
-- Left (a = 1 AND b <= 70): {1x3}, Right (a = 1): {1x5}
-- count 0
SELECT a FROM t WHERE a = 1 AND b <= 70
EXCEPT ALL
SELECT a FROM t WHERE a = 1
----
-- Right side has more copies than left: INTERSECT ALL keeps left count.
-- Left (a = 1 AND b <= 70): {1x3}, Right (a = 1): {1x5}
-- INTERSECT ALL: min(3,5)=3 ones.
-- duckdb: VALUES (1), (1), (1)
SELECT a FROM t WHERE a = 1 AND b <= 70
INTERSECT ALL
SELECT a FROM t WHERE a = 1
----
-- No matching keys.
-- EXCEPT ALL: all left rows pass through.
-- duckdb: VALUES (1), (1), (1), (1), (1)
SELECT a FROM t WHERE a = 1
EXCEPT ALL
SELECT a FROM t WHERE a = 2
----
-- No matching keys: INTERSECT ALL returns empty.
-- count 0
SELECT a FROM t WHERE a = 1
INTERSECT ALL
SELECT a FROM t WHERE a = 2
----
-- Empty right side: EXCEPT ALL returns all left rows.
-- duckdb: SELECT a, b FROM t
SELECT a, b FROM t
EXCEPT ALL
SELECT a, b FROM t WHERE false
----
-- Empty right side: INTERSECT ALL returns empty.
-- count 0
SELECT a, b FROM t
INTERSECT ALL
SELECT a, b FROM t WHERE false
----
-- Multiple columns.
-- Each (a, b) pair is unique, so ALL and DISTINCT behave the same.
-- duckdb: SELECT a, b FROM t WHERE a = 2
SELECT a, b FROM t WHERE a <= 2
EXCEPT ALL
SELECT a, b FROM t WHERE a = 1
----
-- duckdb: SELECT a, b FROM t WHERE a = 1
SELECT a, b FROM t WHERE a <= 2
INTERSECT ALL
SELECT a, b FROM t WHERE a = 1
----
-- Chained EXCEPT ALL with 3 inputs.
-- {1x5, 2x5, 3x5} minus {1x5} minus {2x5} = {3x5}.
-- duckdb: VALUES (3), (3), (3), (3), (3)
SELECT a FROM t
EXCEPT ALL
SELECT a FROM t WHERE a = 1
EXCEPT ALL
SELECT a FROM t WHERE a = 2
----
-- Chained INTERSECT ALL with 3 inputs.
-- {1x5, 2x5, 3x5} intersect {1x5, 2x5} intersect {1x5} = {1x5}.
-- duckdb: VALUES (1), (1), (1), (1), (1)
SELECT a FROM t
INTERSECT ALL
SELECT a FROM t WHERE a <= 2
INTERSECT ALL
SELECT a FROM t WHERE a = 1
----
-- Chained EXCEPT with a filter on the output.
-- Rows of the first input that pass it: (1, 10), (2, 50), (1, 70), (2, 110),
-- (1, 130). The other inputs remove (2, 110), (1, 130) and (1, 10).
SELECT x, y FROM (
  SELECT a AS x, b AS y FROM t WHERE a < 3
  EXCEPT
  SELECT a, b FROM t WHERE b > 100
  EXCEPT
  SELECT a, b FROM t WHERE b <= 20
) WHERE y % 20 = 10
----
-- Expression in SELECT: a + 1 is projected before the join.
-- Left: a + 1 for all rows = {2x5, 3x5, 4x5}.
-- Right: a for a = 2 = {2x5}.
-- EXCEPT ALL: {2x5} - {2x5} = {}, keep {3x5, 4x5} = 10 rows.
-- duckdb: VALUES (3), (3), (3), (3), (3), (4), (4), (4), (4), (4)
SELECT a + 1 as x FROM t
EXCEPT ALL
SELECT a as x FROM t WHERE a = 2
----
-- Expression in SELECT: INTERSECT ALL.
-- Left: a + 1 = {2x5, 3x5, 4x5}, Right: a = {2x5}.
-- INTERSECT ALL: min(5, 5) = 5 twos.
-- duckdb: VALUES (2), (2), (2), (2), (2)
SELECT a + 1 as x FROM t
INTERSECT ALL
SELECT a as x FROM t WHERE a = 2
----
-- NULL handling: set operations use IS NOT DISTINCT FROM semantics where
-- NULL = NULL.
--
-- EXCEPT with mix of null and non-null rows.
-- Left: (1, null), (2, 3), (null, null). Right: (1, null), (null, null).
-- (1, null) and (null, null) cancel out; (2, 3) has no match.
-- duckdb: VALUES (2, 3)
SELECT * FROM (VALUES (1, null), (2, 3), (null, null)) t(x, y)
EXCEPT
SELECT * FROM (VALUES (1, null), (null, null)) t(x, y)
----
-- INTERSECT with mix of null and non-null rows.
-- Left: (1, null), (2, 3), (null, null). Right: (1, null), (null, null), (4, 5).
-- (1, null) and (null, null) match; (2, 3) and (4, 5) don't.
-- duckdb: VALUES (1, null::int), (null::int, null::int)
SELECT * FROM (VALUES (1, null), (2, 3), (null, null)) t(x, y)
INTERSECT
SELECT * FROM (VALUES (1, null), (null, null), (4, 5)) t(x, y)
----
-- EXCEPT ALL with nulls: count-based subtraction.
-- Left: (1, null) x2, (2, 3). Right: (1, null) x1.
-- (1, null): 2-1=1 remains. (2, 3): no match.
-- duckdb: VALUES (1, null::int), (2, 3)
SELECT * FROM (VALUES (1, null), (1, null), (2, 3)) t(x, y)
EXCEPT ALL
SELECT * FROM (VALUES (1, null)) t(x, y)
----
-- INTERSECT ALL with nulls: count-based intersection.
-- Left: (1, null) x2, (2, 3). Right: (1, null) x1, (2, 3) x1.
-- (1, null): min(2,1)=1. (2, 3): min(1,1)=1.
-- duckdb: VALUES (1, null::int), (2, 3)
SELECT * FROM (VALUES (1, null), (1, null), (2, 3)) t(x, y)
INTERSECT ALL
SELECT * FROM (VALUES (1, null), (2, 3)) t(x, y)
----
-- Multi-column: nulls match but non-null column differs — should NOT cancel.
-- duckdb: VALUES (1, null::int, 'a')
SELECT * FROM (VALUES (1, null, 'a')) t(x, y, z)
EXCEPT
SELECT * FROM (VALUES (1, null, 'b')) t(x, y, z)
----
-- Multi-column INTERSECT: nulls match but non-null column differs — no match.
-- count 0
SELECT * FROM (VALUES (1, null, 'a')) t(x, y, z)
INTERSECT
SELECT * FROM (VALUES (1, null, 'b')) t(x, y, z)
----
-- UNION DISTINCT with an outer filter that pushes into the legs and
-- reduces the constant leg to zero rows; dedup still applies.
SELECT k FROM (SELECT 1 AS k UNION SELECT a AS k FROM t) WHERE k > 1
----
-- UNION of DISTINCT inputs that share rows, within and across inputs.
SELECT DISTINCT a, b % 3 FROM t
UNION
SELECT DISTINCT a + 1, b % 2 FROM t
----
-- UNION ALL where each leg filters on a column absent from the output: the
-- filter-only column is pruned from every leg, including the first.
SELECT a FROM t WHERE b > 50
UNION ALL
SELECT a FROM t WHERE b > 100
----
-- A filter above UNION ALL on one of two names for the same column, next to a
-- constant leg.
SELECT y FROM (
  SELECT a AS x, a AS y FROM t
  UNION ALL
  SELECT 2, 3
) WHERE x > 1
----
-- INTERSECT where each leg filters on a column absent from the output.
SELECT a FROM t WHERE b > 50
INTERSECT
SELECT a FROM t WHERE b < 100
----
-- INTERSECT ALL where a leg filters on an aggregate absent from the output.
SELECT k FROM (SELECT a AS k, count(*) AS n FROM t GROUP BY 1) WHERE n > 2
INTERSECT ALL
SELECT a FROM t WHERE b < 40
----
-- INTERSECT where both legs project the same constant.
SELECT 1 AS num FROM t
INTERSECT
SELECT 1 FROM t
----
-- UNION ALL reconciles nested row field names that differ in capitalization.
-- duckdb: VALUES (ROW(1)), (ROW(2))
SELECT ROW(1 AS x)
UNION ALL
SELECT ROW(2 AS "X")
----
-- A leg that selects one column under two names.
SELECT a AS x, a AS y FROM t WHERE a = 1 AND b = 10
EXCEPT
SELECT a, b FROM t WHERE a = 1 AND b = 40
----
-- The same, where the other leg holds the same pair of values.
SELECT a AS x, a AS y FROM t WHERE a = 1 AND b = 10
INTERSECT
SELECT a, a FROM t WHERE a = 1 AND b = 40
----
-- Multi-column INTERSECT ALL with NULLs on both sides.
SELECT p, q FROM (VALUES (1, null), (1, null), (1, 10)) AS v(p, q)
INTERSECT ALL
SELECT r, s FROM (VALUES (1, null), (1, 10), (1, 10), (2, 2), (3, 3), (4, 4))
  AS w(r, s)
----
-- Multi-column INTERSECT ALL as an input to a join, projecting both
-- intersected columns and one from the joined table.
SELECT i.a, i.b, t.c FROM (
  SELECT a, b FROM t WHERE a < 3
  INTERSECT ALL
  SELECT a, b FROM t WHERE b <= 50
) i JOIN t ON t.b = i.b WHERE i.a = 1
----
-- Equal constants from every UNION ALL leg remain fixed above the union.
SELECT CASE WHEN x = 1 THEN 10 ELSE y END FROM (
  SELECT a AS x, b AS y FROM t WHERE a = 1
  UNION ALL
  SELECT a, b FROM t WHERE a = 1)
----
-- A constant from either INTERSECT input holds for every output row.
SELECT CASE WHEN x = 1 THEN 10 ELSE y END FROM (
  SELECT a AS x, b AS y FROM t
  INTERSECT
  SELECT a, b FROM t WHERE a = 1)
----
-- EXCEPT output is a subset of its left input.
SELECT CASE WHEN x = 1 THEN 10 ELSE y END FROM (
  SELECT a AS x, b AS y FROM t WHERE a = 1
  EXCEPT
  SELECT a, b FROM t WHERE b > 100)
----
-- A column from the empty side of an outer join is NULL on every row, in each
-- set operation.
SELECT v.x FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
UNION
SELECT 1
----
-- duckdb: SELECT CAST(NULL AS BIGINT) FROM t
SELECT v.x FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
EXCEPT ALL
SELECT 1
----
SELECT v.x FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
INTERSECT ALL
SELECT NULL
----
SELECT v.x FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
INTERSECT
SELECT NULL
----
-- INTERSECT compares NULL keys as values.
SELECT CAST(NULL AS BIGINT) AS x FROM t
INTERSECT
SELECT CAST(NULL AS BIGINT) AS x FROM t
----
-- A constant absent from the other INTERSECT leg matches nothing.
-- count 0
SELECT 100 INTERSECT SELECT a FROM t
----
-- A constant present in the other EXCEPT leg cancels.
-- count 0
SELECT 1 EXCEPT SELECT a FROM t
----
-- EXCEPT compares NULL as a value, so a NULL constant cancels against NULL.
-- count 0
SELECT CAST(NULL AS BIGINT) EXCEPT SELECT CAST(NULL AS BIGINT) FROM t
----
-- A constant present in the other INTERSECT leg survives.
-- duckdb: VALUES (1)
SELECT 1 INTERSECT SELECT a FROM t
----
-- A constant absent from the other EXCEPT leg survives.
-- duckdb: VALUES (100)
SELECT 100 EXCEPT SELECT a FROM t
----
-- An EXCEPT whose other leg is one constant removes that value and keeps the
-- NULL row.
SELECT nullif(a, 2) FROM t EXCEPT SELECT CAST(1 AS BIGINT)
----
-- A UNION whose inputs all give each output the same constant returns one row
-- when an input has rows and none otherwise.
-- count 0
SELECT 1 FROM t WHERE a > 5 UNION SELECT 1 FROM t WHERE b > 1000
----
SELECT CAST(NULL AS BIGINT), 'x' FROM t WHERE a > 5
UNION SELECT CAST(NULL AS BIGINT), 'x' FROM t WHERE a > 2
----
-- A UNION with an empty input returns each distinct row of the other input
-- once.
SELECT 1 FROM t WHERE a > 0 UNION SELECT a FROM t WHERE false
----
SELECT a % 2 FROM t WHERE b > 0 UNION SELECT a FROM t WHERE false
----
SELECT a FROM (VALUES (1), (2)) AS u(a)
UNION SELECT a FROM (VALUES (3)) AS v(a) WHERE false
----
-- A constant UNION whose inputs reference an outer column is not supported.
-- error: Correlated reference inside a UnionAll branch is not supported yet
SELECT count(*) FROM t AS u
WHERE EXISTS (
  SELECT 1 FROM t WHERE t.a = u.a AND t.b > 1000
  UNION
  SELECT 1 FROM t WHERE t.a = u.a AND t.b > 1000)
----
-- EXCEPT applies its inputs left to right, then the filter above it.
WITH n(k, r) AS (VALUES (10, 1), (20, 2), (30, 3))
SELECT k, r + 1 AS rk
FROM (
  SELECT k, r FROM n WHERE k < 21
  EXCEPT
  SELECT k, r FROM n WHERE k > 16
  EXCEPT
  SELECT k, r FROM n WHERE k <= 5)
WHERE r + 1 IN (1, 2, 4, 5)

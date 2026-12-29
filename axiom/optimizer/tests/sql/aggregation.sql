-- setup_file: common_setup.sql
-- setup
-- 'v' has the primary key (k1, k2).
CREATE TABLE v (k1 BIGINT, k2 BIGINT, g BIGINT, PRIMARY KEY (k1, k2))
----
INSERT INTO v SELECT a, b, a + b FROM t
-- end_setup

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
-- Aggregation queries.

-- Dedup: duplicate grouping key expressions and aggregate calls.
SELECT a + b AS x, a + b AS y, count(1) AS c1, count(1) AS c2 FROM t GROUP BY 1, 2
----
-- Dedup: grouping keys that differ only in operand order group as one key, so
-- p equals q on every row and there is one row per distinct a.
SELECT a + 1 AS p, 1 + a AS q FROM t GROUP BY 1, 2
----
-- A constant grouping key is preserved in the output.
SELECT a, 'foo', count(*) FROM t GROUP BY a, 'foo'
----
-- Multiple constant grouping keys over non-empty input produce one group.
SELECT 'foo', 'bar', count(*) FROM t GROUP BY 'foo', 'bar'
----
-- Multiple constant grouping keys over empty input produce no groups.
-- count 0
SELECT 'foo', 'bar', count(*) FROM t WHERE false GROUP BY 'foo', 'bar'
----
-- Grouping keys that include a primary key make each row its own group.
SELECT k1, k2, g, count(*) AS n FROM v GROUP BY k1, k2, g
----
-- A filter that makes a primary key column constant leaves the rest of the key
-- unique, so grouping by it and another column makes each row its own group.
SELECT k2, g, count(*) AS n FROM v WHERE k1 = 1 GROUP BY k2, g
----
-- Dedup: column used in both GROUP BY and aggregate.
SELECT a + b AS x, a + b AS y, count(a + b) AS z FROM t GROUP BY 1, 2
----
-- Dedup: identical FILTER masks.
SELECT sum(a) FILTER (WHERE b > 0), sum(a) FILTER (WHERE b < 0), sum(a) FILTER (WHERE b > 0) FROM t
----
-- Constant-true FILTER masks nothing.
SELECT sum(a) FILTER (WHERE true), count(a) FILTER (WHERE true) FROM t
----
-- FILTER with an expression that evaluates to true masks nothing.
SELECT sum(a) FILTER (WHERE 1 = 1) FROM t
----
-- Constant-false FILTER: aggregate sees the empty set (count 0, sum null).
SELECT count(a) FILTER (WHERE false), sum(a) FILTER (WHERE false) FROM t
----
-- Aggregates whose result over the empty set is not NULL: entropy is 0 and
-- classification functions return an empty array.
-- duckdb: SELECT 0.0::DOUBLE, []::DOUBLE[], []::DOUBLE[]
SELECT
  entropy(a) FILTER (WHERE false),
  classification_precision(2, b > 30, c / 100) FILTER (WHERE false),
  classification_thresholds(2, b > 30, c / 100) FILTER (WHERE false)
FROM t
----
-- The same for a scalar subquery with no matching rows.
-- duckdb: SELECT 0.0::DOUBLE, []::DOUBLE[]
SELECT
  (SELECT entropy(a) FROM t WHERE t.b = o.k),
  (SELECT classification_recall(2, t.b > 30, t.c / 100) FROM t WHERE t.b = o.k)
FROM (VALUES 1) AS o(k)
----
-- FILTER with an expression that evaluates to false: empty-set aggregate.
SELECT count(a) FILTER (WHERE 1 = 0), sum(a) FILTER (WHERE 1 = 0) FROM t
----
-- Constant-null FILTER behaves like false: empty-set aggregate.
SELECT count(a) FILTER (WHERE cast(null AS boolean)) FROM t
----
-- An unmatched LEFT JOIN makes the aggregate's FILTER null.
SELECT t.a, min(u.x) FILTER (WHERE u.y), count(u.x) FILTER (WHERE u.y),
  sum(t.b) FILTER (WHERE u.y IS NULL)
FROM t
LEFT JOIN (SELECT a AS x, c > 0 AS y FROM t_no_stats WHERE a = 2) u ON t.a = u.x
WHERE t.a = 1
GROUP BY 1
----
-- A global aggregate with null FILTERs returns one row of empty-input results.
SELECT min(u.x) FILTER (WHERE u.y), count(u.x) FILTER (WHERE u.y)
FROM t
LEFT JOIN (SELECT a AS x, c > 0 AS y FROM t_no_stats WHERE a = 2) u ON t.a = u.x
WHERE t.a = 1
----
-- Null FILTERs preserve both the keyed group and the global grouping set.
SELECT t.a, count(u.x) FILTER (WHERE u.y), sum(t.b) FILTER (WHERE u.y IS NULL)
FROM t
LEFT JOIN (SELECT a AS x, c > 0 AS y FROM t_no_stats WHERE a = 2) u ON t.a = u.x
WHERE t.a = 1
GROUP BY GROUPING SETS ((t.a), ())
----
-- A predicate fixes the FILTER to false for every remaining group.
SELECT b, count(a) FILTER (WHERE a = 2), sum(a) FILTER (WHERE a = 2)
FROM t WHERE a = 1 GROUP BY b
----
-- A predicate fixes one FILTER to false and leaves the other aggregate active.
SELECT count(a) FILTER (WHERE a = 2), sum(b) FILTER (WHERE a = 1)
FROM t WHERE a = 1
----
-- Empty-set FILTER with GROUP BY: one row per group, count 0 each.
SELECT b, count(a) FILTER (WHERE false) FROM t GROUP BY b
----
-- Mixed: an unmasked aggregate alongside an empty-set one.
SELECT sum(a), count(a) FILTER (WHERE 1 = 0) FROM t
----
-- Dedup: column ORDER BY keys within aggregates.
SELECT array_agg(a ORDER BY a, a), array_agg(b ORDER BY b, a, b, a) FROM t
----
-- Dedup: expression ORDER BY keys within aggregates.
SELECT array_agg(a ORDER BY a + b, a + b DESC, c), array_agg(c ORDER BY b * 2, b * 2) FROM t
----
-- Dedup: identical aggregates with same ORDER BY and FILTER combinations.
SELECT array_agg(a ORDER BY a, a, a), array_agg(a ORDER BY a DESC), array_agg(a ORDER BY a, a), array_agg(a ORDER BY a), sum(a) FILTER (WHERE b > 0), sum(a) FILTER (WHERE b < 0), sum(a) FILTER (WHERE b > 0), array_agg(a ORDER BY a) FILTER (WHERE b > 0), array_agg(a ORDER BY a DESC) FILTER (WHERE b > 0), array_agg(a ORDER BY a) FILTER (WHERE b > 0) FROM t
----
-- ORDER BY forces single-step aggregation even in distributed mode.
SELECT a, array_agg(b ORDER BY c), sum(b) FROM t GROUP BY a
----
-- Aggregation without ORDER BY uses partial + final.
SELECT a, sum(b) FROM t GROUP BY a
----
-- Nested aggregation: partition keys subset of grouping keys (no extra shuffle).
SELECT a, b, a + b AS d FROM (SELECT a, b FROM t GROUP BY a, b) GROUP BY 1, 2, 3
----
-- Nested aggregation: partition keys not subset (extra shuffle needed).
SELECT a, b FROM (SELECT a, b, c FROM t GROUP BY a, b, c) GROUP BY a, b
----
-- Lambda aggregate function.
-- duckdb: SELECT sum(a) FROM t
SELECT reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2) FROM t
----
-- duckdb: SELECT b, sum(a) FROM t GROUP BY 1
SELECT b, reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2) FROM t GROUP BY 1
----
-- Lambda aggregate with FILTER.
-- duckdb: SELECT sum(a) FROM t WHERE b > 50
SELECT reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2) FILTER (WHERE b > 50) FROM t
----
-- Lambda aggregate with GROUP BY on VALUES (single step).
-- duckdb: VALUES (3), (7)
SELECT reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2) FROM (VALUES (1, 'x'), (2, 'x'), (3, 'y'), (4, 'y')) AS t(a, k) GROUP BY k
----
-- Multiple lambda aggregates in same query.
-- duckdb: VALUES (10, 24)
SELECT reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2), reduce_agg(a, 1, (s, x) -> s * x, (s1, s2) -> s1 * s2) FROM (VALUES (1), (2), (3), (4)) AS t(a)
----
-- Lambda aggregate functions with lambda captures are not supported.
-- error: Lambda captures are not supported in aggregate functions
SELECT reduce_agg(a, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2 + b) FROM t GROUP BY b
----
-- DISTINCT applied on top of a GROUP BY, ordered by the grouping key.
-- ordered
SELECT DISTINCT a, COUNT(*) AS cnt FROM t GROUP BY a ORDER BY a
----
-- Aggregate alias collides with a GROUP BY key name.
-- duckdb: SELECT max(b) FROM t GROUP BY b
SELECT MAX(b) AS b FROM t GROUP BY b
----
-- Aggregations over DISTINCT rows, where the input has duplicate rows.
SELECT a, max(c), count(DISTINCT c)
FROM (SELECT DISTINCT a, b % 30 AS c FROM t)
GROUP BY a
----
SELECT a, sum(c)
FROM (SELECT DISTINCT a, b % 30 AS c FROM t)
GROUP BY a
----
-- ORDER BY over a global aggregation: the sort key resolves to the aggregate
-- output, whether written as the aggregate expression or the SELECT alias.
SELECT count(*) AS c FROM t ORDER BY count(*) DESC
----
SELECT count(*) AS c FROM t ORDER BY c DESC
----
-- Global aggregation with HAVING and ORDER BY together.
SELECT count(*) AS c FROM t HAVING count(*) > 1 ORDER BY count(*)
----
-- An aggregate in HAVING forms a global aggregation on its own.
SELECT 1 AS x FROM t HAVING sum(a) > 10
----
-- An aggregate in ORDER BY forms a global aggregation on its own.
SELECT 1 AS x FROM t ORDER BY sum(a)
----
-- HAVING with no aggregate filters rows like WHERE; DuckDB rejects it.
-- duckdb: SELECT a FROM t WHERE b > 140
SELECT a FROM t HAVING b > 140
----
-- FILTER masks one aggregate but not the other.
SELECT sum(b) FILTER (WHERE b > 50), avg(a) FROM t
----
-- An aggregate with ORDER BY over its input.
SELECT a, array_agg(b ORDER BY b DESC) FROM t GROUP BY a
----
-- FILTER and ORDER BY on the same aggregate.
SELECT a, array_agg(b ORDER BY b) FILTER (WHERE b < 100) FROM t GROUP BY a
----
-- Conditional aggregate inputs, including an existing FILTER and an aggregate
-- for which NULL is a value rather than a skipped row.
-- duckdb: SELECT sum(IF(b > 50, a, NULL)), sum(IF(b > 50, c, NULL)), sum(IF(b > 100, a, NULL)) FILTER (WHERE a <> 3), array_agg(IF(b > 140, a, NULL) ORDER BY b) FROM t
SELECT
  sum(IF(b > 50, a)),
  sum(IF(b > 50, c)),
  sum(IF(b > 100, a, NULL)) FILTER (WHERE a <> 3),
  array_agg(IF(b > 140, a, NULL) ORDER BY b)
FROM t
----
-- The division by zero at a = 1 raises an error only when IF selects it.
SELECT max(IF(a > 1, 10 / (a - 1), NULL)) FROM t
----
-- error: division by zero
SELECT max(IF(a < 3, 10 / (a - 1), NULL)) FROM t
----
-- sum and count do not depend on input order, so the ORDER BY has no effect.
SELECT sum(b ORDER BY a), count(c ORDER BY b) FROM t
----
-- A CASE whose only WHEN condition is NULL is NULL, and an aggregate in it
-- still makes the query an aggregation.
SELECT CASE WHEN NULL THEN count(*) END FROM t
----
-- An aggregate FILTER that is NULL keeps no rows.
SELECT count(*) FILTER (WHERE NULL), count(*) FILTER (WHERE a > 1) FROM t
----
-- A filtered grouping key remains fixed above an aggregation.
SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END FROM t WHERE a = 1 GROUP BY a
----
-- A filtered key remains fixed when every grouping set contains it.
SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END
FROM t WHERE a = 1 GROUP BY GROUPING SETS ((a, b), (a))
----
-- A grouping set that omits the filtered key emits NULL for that key.
SELECT CASE WHEN a = 1 THEN 10 ELSE 20 END
FROM t WHERE a = 1 GROUP BY GROUPING SETS ((a), ())
----
-- Grouping on a key unique on one side of a join that repeats that side's rows:
-- one row per key.
SELECT x.k, count(*), sum(u.b)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
JOIN t u ON x.v / 10 % 3 = u.a % 3
GROUP BY x.k
----
-- The same side padded by a RIGHT join.
SELECT x.k, count(*), sum(u.b)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
RIGHT JOIN t u ON x.v / 10 % 3 = u.a % 3 AND u.b > 100
GROUP BY x.k
----
-- Grouping on the key of the side a LEFT join pads.
SELECT y.m, count(*), sum(u.b)
FROM t u
LEFT JOIN (SELECT a AS m, max(b) AS w FROM t GROUP BY a) y
ON u.b = y.w
GROUP BY y.m
----
-- A window partitioned by the key.
SELECT x.k, u.b, sum(u.b) OVER (PARTITION BY x.k)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
JOIN t u ON x.v / 10 % 3 = u.a % 3
----
-- An ordered and a distinct aggregate by the key.
SELECT x.k, array_agg(u.b ORDER BY u.b), count(DISTINCT u.b % 40)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
JOIN t u ON x.v / 10 % 3 = u.a % 3
GROUP BY x.k
----
-- A scalar subquery per row of the side.
SELECT x.k, (SELECT u.a FROM t u WHERE u.b = x.v)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
----
-- The same where a row matches several rows: the single-row check fails.
-- error: Scalar sub-query has returned multiple rows
SELECT x.k, (SELECT u.b FROM t u WHERE u.a = x.k)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
----
-- A scalar subquery with a LIMIT per row of the side.
SELECT x.k, (SELECT u.a FROM t u WHERE u.b = x.v LIMIT 2)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
----
-- A grouped subquery per row of the side, with one group per row.
SELECT x.k, (SELECT count(*) FROM t u WHERE u.b < x.v GROUP BY u.b < 0)
FROM (SELECT a AS k, max(b) AS v FROM t GROUP BY a) x
----
-- A GROUP BY on a subset of the keys of the aggregation below it.
SELECT a, count(*) FROM (SELECT DISTINCT a, b % 30 AS m FROM t) GROUP BY a
----
-- A GROUP BY on a computed key of the aggregation below it.
SELECT m, count(*) FROM (SELECT DISTINCT a, b % 30 AS m FROM t) GROUP BY m
----
-- A GROUP BY on a subset of the columns of a UNION DISTINCT.
SELECT a, count(*)
FROM (SELECT a, b % 20 AS m FROM t UNION SELECT a + 1, b % 30 FROM t)
GROUP BY a
----
-- A GROUP BY on a key unique on one join input and a column of the other.
SELECT x.k, t.c, count(*)
FROM (SELECT a AS k, max(b) AS m FROM t GROUP BY a) x
JOIN t ON x.m = t.b
GROUP BY x.k, t.c

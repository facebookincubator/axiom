-- setup_file: common_setup.sql
-- setup
CREATE TABLE d (a BIGINT, b BIGINT, c BIGINT)
----
INSERT INTO d VALUES (1, 10, 1), (1, NULL, 9), (2, 20, 9)
----
INSERT INTO d VALUES (1, 10, 9), (2, 20, 1), (2, NULL, 1)
----
INSERT INTO d VALUES (1, 10, 1), (2, 30, 9)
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
-- Table d(a BIGINT, b BIGINT, c BIGINT) with 8 rows across 3 splits, one per
-- line. b and c repeat across splits, and b has NULLs:
--   (1, 10, 1), (1, NULL, 9), (2, 20, 9)
--   (1, 10, 9), (2, 20, 1), (2, NULL, 1)
--   (1, 10, 1), (2, 30, 9)
--
-- Distinct aggregation queries.

-- DISTINCT: global aggregation with multiple aggregates on same column set.
SELECT count(DISTINCT c), covar_pop(DISTINCT c, c) FROM t
----
-- DISTINCT: with grouping key.
SELECT a, count(DISTINCT c) FROM t GROUP BY a
----
-- DISTINCT: multiple aggregates on same column set with grouping key.
SELECT a, count(DISTINCT c), covar_pop(DISTINCT c, c) FROM t GROUP BY a
----
-- DISTINCT: expression-based grouping keys and distinct args.
SELECT a + 1, count(DISTINCT CAST(b AS DOUBLE) + c), sum(DISTINCT CAST(b AS DOUBLE) + c) FROM t GROUP BY 1
----
-- DISTINCT: same args in different order across aggregates.
SELECT a, covar_pop(DISTINCT CAST(b AS DOUBLE), c), covar_samp(DISTINCT c, CAST(b AS DOUBLE)) FROM t GROUP BY a
----
-- DISTINCT: argument overlap with grouping keys (c is both grouping key and DISTINCT arg).
SELECT c, covar_pop(DISTINCT c, CAST(b AS DOUBLE)) FROM t GROUP BY c
----
-- DISTINCT: mixed column and literal args (literals differ across aggregates).
SELECT a, covar_pop(DISTINCT c, 1.0), covar_samp(DISTINCT c, 2.0) FROM t GROUP BY a
----
-- DISTINCT: all arguments are literals.
SELECT a, count(DISTINCT 1), count(DISTINCT 2) FROM t GROUP BY a
----
-- DISTINCT with ORDER BY and literal args.
SELECT a, max_by(DISTINCT b, 1 ORDER BY b), min_by(DISTINCT b, 2 ORDER BY b) FROM t GROUP BY a
----
-- DISTINCT with ORDER BY where ORDER BY keys are subset of distinct args.
SELECT c, max_by(DISTINCT a, CAST(b AS DOUBLE) ORDER BY a), min_by(DISTINCT a, CAST(b AS DOUBLE) ORDER BY CAST(b AS DOUBLE)) FROM t GROUP BY c
----
-- DISTINCT: multiple aggregates with different argument sets.
SELECT a, count(DISTINCT c), sum(DISTINCT CAST(b AS DOUBLE)) FROM t GROUP BY a
----
-- DISTINCT: multi-argument aggregates with different argument sets.
SELECT a, covar_pop(DISTINCT c, CAST(b AS DOUBLE)), covar_samp(DISTINCT CAST(b AS DOUBLE), CAST(b AS DOUBLE)) FROM t GROUP BY a
----
-- DISTINCT: mix of DISTINCT and non-DISTINCT aggregates.
SELECT a, count(DISTINCT c), sum(CAST(b AS DOUBLE)) FROM t GROUP BY a
----
-- DISTINCT: mixed aggregates after a join expands pre-grouped input.
SELECT q.a, count(DISTINCT u.b), sum(u.c)
FROM (SELECT a FROM t GROUP BY a) q
LEFT JOIN t u ON q.a >= u.a
GROUP BY q.a
----
-- DISTINCT: global aggregation with multiple DISTINCT sets.
SELECT count(DISTINCT c), sum(DISTINCT CAST(b AS DOUBLE)) FROM t
----
-- DISTINCT: ORDER BY with multiple DISTINCT sets forces single-step aggregation.
SELECT a, array_agg(DISTINCT c ORDER BY c), array_agg(DISTINCT CAST(b AS DOUBLE) ORDER BY CAST(b AS DOUBLE)), array_agg(c ORDER BY c) FROM t GROUP BY a
----
-- DISTINCT: aggregates sharing a key set (same non-grouping-key args after dedup).
SELECT c, count(DISTINCT CAST(b AS DOUBLE)), covar_pop(DISTINCT c, CAST(b AS DOUBLE)) FROM t GROUP BY c
----
-- DISTINCT: args overlapping with grouping keys.
SELECT a, count(DISTINCT a), sum(DISTINCT c) FROM t GROUP BY a
----
-- DISTINCT: all args are grouping keys, no markers needed.
SELECT a, count(DISTINCT a), sum(DISTINCT a) FROM t GROUP BY a
----
-- DISTINCT: mixed column and literal args (literals differ across aggregates).
SELECT a, covar_pop(DISTINCT c, 1.0), covar_samp(DISTINCT c, 2.0) FROM t GROUP BY a
----
-- DISTINCT: literal in args alongside different DISTINCT column sets.
SELECT a, count(DISTINCT c), covar_pop(DISTINCT CAST(b AS DOUBLE), 1.0) FROM t GROUP BY a
----
-- DISTINCT+FILTER: same key set, different filters.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), count(DISTINCT b) FILTER (WHERE c < 10) FROM t GROUP BY a
----
-- DISTINCT+FILTER: different distinct key sets, different filters.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), sum(DISTINCT c) FILTER (WHERE b > 50) FROM t GROUP BY a
----
-- DISTINCT+FILTER: global aggregation.
SELECT count(DISTINCT b) FILTER (WHERE c > 0) FROM t
----
-- DISTINCT+FILTER: same args and same filter, different agg functions.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), sum(DISTINCT b) FILTER (WHERE c > 5) FROM t GROUP BY a
----
-- DISTINCT+FILTER: filtered and unfiltered on the same args.
SELECT a, count(DISTINCT b), count(DISTINCT b) FILTER (WHERE c > 5) FROM t GROUP BY a
----
-- DISTINCT+FILTER+ORDER BY.
SELECT a, array_agg(DISTINCT b ORDER BY b) FILTER (WHERE c > 0) FROM t GROUP BY a
----
-- DISTINCT+FILTER: non-distinct FILTER alongside distinct FILTER.
SELECT a, sum(b) FILTER (WHERE c > 5), count(DISTINCT b) FILTER (WHERE c < 10) FROM t GROUP BY a
----
-- DISTINCT with FILTER + DISTINCT without filter on different columns.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 0), sum(DISTINCT c) FROM t GROUP BY a
----
-- DISTINCT+FILTER: distinct args equal grouping keys.
SELECT a, count(DISTINCT a) FILTER (WHERE c > 5) FROM t GROUP BY a
----
-- DISTINCT+FILTER: all-literal DISTINCT with FILTER alongside column-args DISTINCT.
SELECT a, count(DISTINCT b), count(DISTINCT 1) FILTER (WHERE c > 5) FROM t GROUP BY a
----
-- DISTINCT: combination of distinct on literal args and on grouping keys.
SELECT a, count(DISTINCT 1), count(DISTINCT a), count(DISTINCT b) FROM t GROUP BY a
----
-- DISTINCT: global aggregation mixing column DISTINCT and all-literal DISTINCT.
SELECT count(DISTINCT c), count(DISTINCT 1) FROM t
----
-- DISTINCT: the first MarkDistinct key is a subset of the second, hence no shuffle between multiple MarkDistincts.
SELECT a, count(DISTINCT b), covar_pop(DISTINCT b, c) FROM t GROUP BY a
----
-- DISTINCT: single argument set with ROLLUP.
SELECT b, count(DISTINCT a) FROM t GROUP BY ROLLUP(b)
----
-- DISTINCT: multiple argument sets with ROLLUP.
SELECT a, count(DISTINCT b), count(DISTINCT c) FROM t GROUP BY ROLLUP(a)
----
-- DISTINCT: GROUPING SETS without a global set.
SELECT a, b, count(DISTINCT c) FROM t GROUP BY GROUPING SETS ((a), (b))
----
-- DISTINCT: ORDER BY with GROUPING SETS, without a global set.
SELECT a, b, array_agg(DISTINCT c ORDER BY c) FROM t GROUP BY GROUPING SETS ((a), (b))
----
-- DISTINCT: ORDER BY with a global grouping set.
SELECT a, array_agg(DISTINCT b ORDER BY b) FROM t GROUP BY ROLLUP(a)
----
-- DISTINCT: ORDER BY with a global grouping set over empty input.
SELECT a, array_agg(DISTINCT b ORDER BY b) FROM t WHERE a > 1000 GROUP BY ROLLUP(a)
----
-- DISTINCT: aggregates that ignore duplicates, requested both with and
-- without DISTINCT and with a mask.
SELECT
  bool_and(DISTINCT a % 2 = 0),
  bool_or(DISTINCT a % 2 = 0),
  bool_and(a % 2 = 0),
  bool_and(DISTINCT a % 2 = 0) FILTER (WHERE b > 50)
FROM t
----
-- DISTINCT: grouped by an expression that the SELECT list repeats.
SELECT a % 2, count(DISTINCT c) FROM t GROUP BY a % 2
----
-- DISTINCT: the same, with a second aggregate and a wider expression.
SELECT CAST(a AS VARCHAR), count(*), count(DISTINCT c) FROM t GROUP BY CAST(a AS VARCHAR)
----
-- DISTINCT: an expression grouping key with two distinct argument sets, which
-- dedups through MarkDistinct rather than a native distinct aggregation.
SELECT a % 2, count(DISTINCT c), count(DISTINCT b) FROM t GROUP BY a % 2
----
-- Keys from the empty side of an outer join are NULL on every row.
SELECT v.x, count(*) AS c
FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
GROUP BY v.x
----
SELECT DISTINCT v.x
FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
----
SELECT count(DISTINCT v.x) AS x, count(DISTINCT t.a) AS a
FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
----
-- DISTINCT values that repeat across splits, and a NULL argument that count
-- ignores and array_agg keeps.
-- duckdb: VALUES (1, 1, 2), (2, 2, 3)
SELECT a, count(DISTINCT b), cardinality(array_agg(DISTINCT b))
FROM d
GROUP BY a
----
-- DISTINCT: global aggregation over input that no row passes.
SELECT count(DISTINCT b), sum(DISTINCT b) FROM d WHERE a * c < 0
----
-- DISTINCT of a literal over input that no row passes.
SELECT count(DISTINCT 1) FROM d WHERE a * c < 0
----
-- DISTINCT with ROLLUP over input that no row passes: the global set's row
-- has a NULL array.
SELECT a, array_agg(DISTINCT b) FROM d WHERE a * c < 0 GROUP BY ROLLUP(a)
----
-- DISTINCT+FILTER: no row passes the filter, and each group keeps its row.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 100) FROM d GROUP BY a
----
-- DISTINCT with ORDER BY over values that repeat across splits.
-- duckdb: SELECT a, array_agg(DISTINCT b ORDER BY b NULLS LAST) FROM d GROUP BY a
SELECT a, array_agg(DISTINCT b ORDER BY b) FROM d GROUP BY a
----
-- DISTINCT with ROLLUP and grouping().
SELECT a, count(DISTINCT b), grouping(a) FROM d GROUP BY ROLLUP(a)
----
-- DISTINCT over a table with no statistics.
SELECT a, count(DISTINCT b) FROM t_no_stats GROUP BY a
----
-- DISTINCT aggregates whose other arguments are lambdas.
-- duckdb: SELECT count(DISTINCT b), sum(DISTINCT b) FROM d
SELECT count(DISTINCT b), reduce_agg(DISTINCT b, 0, (s, x) -> s + x, (s1, s2) -> s1 + s2)
FROM d
----
-- DISTINCT grouped by a key that the WHERE clause fixes, with a lambda that
-- holds the key's value.
-- duckdb: VALUES (2, 54)
SELECT a, reduce_agg(DISTINCT b, CAST(0 AS BIGINT), (s, x) -> s + x + 2, (s1, s2) -> s1 + s2)
FROM d
WHERE a = 2
GROUP BY a
----
-- DISTINCT+FILTER over values that repeat across splits, with a second
-- argument set.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), count(DISTINCT c)
FROM d
GROUP BY a
----
-- DISTINCT alongside a non-DISTINCT aggregate that reads every row.
SELECT a, count(DISTINCT b), sum(c) FROM d GROUP BY a
----
-- DISTINCT: global aggregation with two argument sets whose values repeat
-- across splits.
SELECT count(DISTINCT b), count(DISTINCT c) FROM d
----
-- DISTINCT+FILTER whose condition is NULL where b is NULL.
SELECT a, count(DISTINCT c) FILTER (WHERE b * c < 0) FROM d GROUP BY a
----
-- DISTINCT+FILTER: two filters on the same argument, each passed by rows of
-- different splits.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), count(DISTINCT b) FILTER (WHERE c < 5)
FROM d
GROUP BY a
----
-- DISTINCT+FILTER with two argument sets and ROLLUP over input that no row
-- passes.
SELECT a, count(DISTINCT b) FILTER (WHERE c > 5), count(DISTINCT c)
FROM d
WHERE a * c < 0
GROUP BY ROLLUP(a)
----
-- DISTINCT over a grouping key and a literal, grouped by a key with a NULL
-- group, which count ignores and array_agg keeps.
-- duckdb: VALUES (10, 1, 1, 10, [10]), (20, 1, 1, 20, [20]), (30, 1, 1, 30, [30]),
--   (NULL, 1, 0, NULL, [NULL::BIGINT])
SELECT b, count(DISTINCT 1), count(DISTINCT b), sum(DISTINCT b), array_agg(DISTINCT b)
FROM d
GROUP BY b
----
-- DISTINCT of a literal and of NULL, grouped by a key with a NULL group.
SELECT b, count(DISTINCT 1), count(DISTINCT NULL) FROM d GROUP BY b
----
-- DISTINCT over a grouping key that the WHERE clause fixes.
SELECT a, count(DISTINCT a), count(DISTINCT 1) FROM d WHERE a = 1 GROUP BY a
----
-- The same over input that no row passes.
-- count 0
SELECT a, count(DISTINCT a), count(DISTINCT 1)
FROM d
WHERE a = 1 AND a * c < 0
GROUP BY a
----
-- DISTINCT grouped by a key that the WHERE clause fixes, with a bucket count
-- that equals the key's value and must be constant.
-- duckdb: VALUES (3, MAP {3::bigint: 1::bigint})
SELECT a, approx_most_frequent(DISTINCT 3, a, 100)
FROM t
WHERE a = 3
GROUP BY a
----
-- DISTINCT of a literal over grouped input that no row passes.
-- count 0
SELECT a, count(DISTINCT 1) FROM d WHERE a * c < 0 GROUP BY a
----
-- DISTINCT of a literal with ROLLUP.
SELECT a, count(DISTINCT 1) FROM d GROUP BY ROLLUP(a)
----
-- DISTINCT of a literal with ROLLUP over input that no row passes: the global
-- set's row counts 0.
SELECT a, count(DISTINCT 1) FROM d WHERE a * c < 0 GROUP BY ROLLUP(a)
----
-- DISTINCT over a grouping key with ORDER BY.
SELECT a, array_agg(DISTINCT a ORDER BY a) FROM d GROUP BY a
----
-- The same beside an aggregate that reads every row.
SELECT a, array_agg(DISTINCT a ORDER BY a), count(*) FROM d GROUP BY a
----
-- The same beside a DISTINCT aggregate over another column.
SELECT a, array_agg(DISTINCT a ORDER BY a), count(DISTINCT b) FROM d GROUP BY a
----
-- The same with a FILTER, where one group has no row that passes.
SELECT a, array_agg(DISTINCT a ORDER BY a) FILTER (WHERE b > 10) FROM d GROUP BY a
----
-- DISTINCT of a literal beside aggregates that read every row.
SELECT a, count(DISTINCT 1), count(*), sum(c) FROM d GROUP BY a
----
-- DISTINCT+FILTER of a literal, where one group has no row that passes.
SELECT a, count(DISTINCT 1) FILTER (WHERE b > 10) FROM d GROUP BY a
----
-- DISTINCT aggregates with the same key set and different arguments, where b
-- has NULLs.
SELECT a, sum(DISTINCT b), max_by(DISTINCT a, b) FROM d GROUP BY a

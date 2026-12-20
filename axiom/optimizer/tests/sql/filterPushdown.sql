-- The WHERE predicate removes the a = 0 row before the scalar-subquery
-- expression divides by a. The remaining a = 1 row satisfies HAVING.
WITH
t AS (SELECT * FROM (VALUES (0), (1)) AS _(a)),
u AS (SELECT * FROM (VALUES (10)) AS _(b))
SELECT (SELECT max(b) FROM u) / a AS pt
FROM t WHERE a <> 0 GROUP BY 1
HAVING (SELECT max(b) FROM u) / a > 1
----
-- The base-column predicate 1/a > 7 is pushed onto t, so it evaluates on the
-- a = 0 row before the join predicate can remove that row.
-- error: division by zero
WITH
t AS (SELECT * FROM (VALUES 0, 1) AS _(a)),
u AS (SELECT * FROM (VALUES 1, 2) AS _(b))
SELECT * FROM t, u WHERE a >= b AND 1/a > 7
----
-- Nested Boolean filters spanning both join inputs preserve branch
-- correlations.
WITH
t(k, a) AS (VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 2), (6, 3)),
u(k, x, y) AS (
  VALUES
    (1, 10, 100),
    (2, 20, 200),
    (3, 30, 300),
    (4, 40, 400),
    (5, 30, 400),
    (6, 10, 100)
)
SELECT t.k
FROM t JOIN u ON t.k = u.k
WHERE
  (t.a = 1 AND ((u.x = 10 AND u.y = 100) OR (u.x = 20 AND u.y = 200)))
  OR
  (t.a = 2 AND ((u.x = 30 AND u.y = 300) OR (u.x = 40 AND u.y = 400)))
----
-- duckdb: VALUES (1, true, NULL, true, true, true), (2, false, NULL, NULL, false, true), (3, NULL, NULL, NULL, NULL, true), (4, false, false, NULL, NULL, NULL), (5, NULL, NULL, NULL, NULL, NULL), (6, false, false, NULL, false, NULL)
-- Row-valued IN preserves three-valued semantics when a row field or list
-- element is NULL.
WITH t(id, a, b) AS (
  VALUES
    (1, 1, 2),
    (2, 1, 3),
    (3, 1, NULL),
    (4, 2, NULL),
    (5, NULL, 2),
    (6, 2, 2)
)
SELECT
  id,
  (a, b) IN ((1, 2)),
  (a, b) IN ((1, NULL)),
  (a, b) IN ((1, 2), NULL),
  (a, b) IN ((1, 2), (2, 3)),
  ROW(a) IN (ROW(1), NULL)
FROM t
----
-- A BETWEEN of one value is an equality, for NULL and other values too.
WITH t(a) AS (VALUES ('x'), ('y'), (CAST(NULL AS VARCHAR)))
SELECT a, a BETWEEN 'x' AND 'x'
FROM t
----
-- A filter on a BETWEEN of one value keeps the rows equal to it.
WITH t(a, b) AS (VALUES ('x', 1), ('y', 2), (CAST(NULL AS VARCHAR), 3))
SELECT a, b
FROM t
WHERE a BETWEEN 'x' AND 'x'
----
-- IS DISTINCT FROM NULL keeps every non-NULL value.
WITH t(a) AS (
  VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT))
)
SELECT a
FROM t
WHERE a IS DISTINCT FROM NULL
----
-- IS NOT DISTINCT FROM NULL keeps only NULL.
WITH t(a) AS (
  VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT))
)
SELECT a
FROM t
WHERE a IS NOT DISTINCT FROM NULL
----
-- IS DISTINCT FROM a non-NULL value keeps NULL and unequal values.
WITH t(a) AS (
  VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT))
)
SELECT a
FROM t
WHERE a IS DISTINCT FROM 1
----
-- IS NOT DISTINCT FROM a non-NULL value keeps only equal values.
WITH t(a) AS (
  VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT))
)
SELECT a
FROM t
WHERE a IS NOT DISTINCT FROM 1
----
-- count 0
WITH t(a) AS (
  VALUES (CAST(1 AS BIGINT)), (CAST(2 AS BIGINT)), (CAST(NULL AS BIGINT))
)
SELECT a
FROM t
WHERE a IS NOT DISTINCT FROM NULL AND a > 1
----
-- A conjunct held above a join whose input is empty selects no rows.
-- count 0
WITH
t AS (SELECT * FROM (VALUES (1, 10), (3, 20)) AS _(a, b)),
u AS (SELECT * FROM (VALUES (1, 10), (3, 20)) AS _(x, y))
SELECT b
FROM t
WHERE ((a = 1 AND a = 2 AND b = 10) OR (a = 3 AND a = 4))
  AND (b IN (SELECT y FROM u) OR a > 100)
----
-- A predicate on a grouping key filters the aggregation input; a predicate on
-- an aggregate filters its output.
WITH t(k, v) AS (VALUES (1, 150.0), (1, 100.0), (2, 50.0), (200, 500.0))
SELECT *
FROM (SELECT k, sum(v) AS s FROM t GROUP BY k)
WHERE k < 100 AND s > 200.0
----
-- A filter on one join key applies to the key it equals.
WITH
t(a) AS (VALUES (1), (2)),
u(x) AS (VALUES (1), (2), (2))
SELECT count(*)
FROM t, u
WHERE t.a = u.x AND t.a = 2
----
-- A filter on one join key applies to every key a chain of equalities makes
-- equal to it.
WITH
t(a) AS (VALUES (1), (2)),
u(x) AS (VALUES (1), (2), (2)),
v(k) AS (VALUES (1), (2), (2), (3))
SELECT count(*)
FROM t, u, v
WHERE t.a = u.x AND u.x = v.k AND t.a = 2
----
-- The same holds when the last join of the chain is an outer join.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(x) AS (VALUES (1), (2), (3)),
v(k) AS (VALUES (1), (2), (2))
SELECT *
FROM (SELECT * FROM t, u WHERE t.a = u.x AND t.a IN (2, 3))
LEFT JOIN v ON x = k
----
-- A filter on the null-producing side of a LEFT JOIN does not reach the
-- preserved side, whatever chain of equalities links them.
WITH
t(a) AS (VALUES (1), (2), (5)),
u(x) AS (VALUES (2), (5)),
v(k) AS (VALUES (2), (5))
SELECT *
FROM t
LEFT JOIN (SELECT * FROM u, v WHERE u.x = v.k AND v.k = 5) ON a = x
----
-- Two equalities that share a key both restrict the join.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(x, y) AS (VALUES (1, 1), (2, 3), (3, 3))
SELECT count(*)
FROM t, u
WHERE t.a = u.x AND t.a = u.y

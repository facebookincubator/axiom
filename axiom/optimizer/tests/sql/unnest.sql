-- setup
CREATE TABLE arrays AS
SELECT * FROM (VALUES
  (7, ARRAY[10, 20, 30], ARRAY[1, 2], ARRAY[ARRAY[1, 2], ARRAY[3]]),
  (8, ARRAY[30, 10], ARRAY[5], ARRAY[ARRAY[4]]),
  (9, ARRAY[40], ARRAY[6, 7, 8], ARRAY[ARRAY[5, 6]])
) AS _(x, ys, zs, nested)
----
CREATE TABLE elements AS
SELECT * FROM (VALUES (10), (40)) AS _(v)
-- end_setup

-- DISTINCT over an UNNEST whose output it does not read keeps the rows with a
-- non-empty array.
-- duckdb: VALUES (1), (3)
SELECT DISTINCT k
FROM (VALUES (1, ARRAY[1, 2]), (2, ARRAY[]), (3, ARRAY[3])) AS _(k, a)
CROSS JOIN UNNEST(a)
----
-- One row per element of the unnested array; 'x' is replicated.
SELECT x, y FROM arrays CROSS JOIN UNNEST(ys) AS _(y)
----
-- The same where the aliased UNNEST is wrapped in parentheses and aliased
-- again. DuckDB rejects the syntax, so state the rows directly.
-- duckdb: VALUES (7, 10), (7, 20), (7, 30), (8, 30), (8, 10), (9, 40)
SELECT x, u.y FROM arrays CROSS JOIN (UNNEST(ys) AS _(y)) AS u
----
-- The outer alias's column list renames the unnested column.
-- duckdb: VALUES (7, 10), (7, 20), (7, 30), (8, 30), (8, 10), (9, 40)
SELECT x, u.z FROM arrays CROSS JOIN (UNNEST(ys) AS _(y)) AS u(z)
----
-- The unnested expression is computed before unnesting.
SELECT x, y FROM arrays CROSS JOIN UNNEST(array_distinct(ys)) AS _(y)
----
-- Unnest of the result of an unnest.
SELECT x, v FROM arrays
CROSS JOIN UNNEST(nested) AS _(y)
CROSS JOIN UNNEST(y) AS __(v)
----
-- Two arrays unnested together are zipped, and the shorter one is padded with
-- nulls. DuckDB unnests each list independently, so state the rows directly.
-- duckdb: VALUES (7, 10, 1), (7, 20, 2), (7, 30, NULL), (8, 30, 5), (8, 10, NULL), (9, 40, 6), (9, NULL, 7), (9, NULL, 8)
SELECT x, y, z FROM arrays CROSS JOIN UNNEST(ys, zs) AS _(y, z)
----
-- WITH ORDINALITY numbers the elements starting at 1. DuckDB has no such
-- clause.
-- duckdb: VALUES (7, 10, 1), (7, 20, 2), (7, 30, 3), (8, 30, 1), (8, 10, 2), (9, 40, 1)
SELECT x, y, o FROM arrays CROSS JOIN UNNEST(ys) WITH ORDINALITY AS _(y, o)
----
-- A single-step aggregation over a filter that reads the replicated array and
-- the ordinality, which the aggregation does not read. DuckDB has no WITH
-- ORDINALITY clause.
-- duckdb: VALUES (7, [20, 30]), (8, [30]), (9, [40])
SELECT x, array_sort(array_agg(y))
FROM arrays CROSS JOIN UNNEST(ys) WITH ORDINALITY AS _(y, o)
WHERE element_at(ys, o) > 15
GROUP BY x
----
-- Filter on a replicated column does not depend on the unnested one.
SELECT x, y FROM arrays CROSS JOIN UNNEST(ys) AS _(y) WHERE x > 7
----
-- Filter on an unnested column can only be evaluated after unnesting.
SELECT x, y FROM arrays CROSS JOIN UNNEST(ys) AS _(y) WHERE y > 15
----
-- GROUP BY a replicated column counts the elements of each array.
SELECT x, count(*) FROM arrays CROSS JOIN UNNEST(ys) AS _(y) GROUP BY 1
----
-- GROUP BY an unnested column groups across input rows.
SELECT y, count(*) FROM arrays CROSS JOIN UNNEST(ys) AS _(y) GROUP BY 1
----
-- ORDER BY a replicated column and an unnested one.
-- ordered
SELECT x, y FROM arrays CROSS JOIN UNNEST(ys) AS _(y) ORDER BY x, y
----
-- LIMIT applies to the unnest output, not to the input rows.
-- ordered
SELECT x, y FROM arrays CROSS JOIN UNNEST(ys) AS _(y) ORDER BY x, y LIMIT 3
----
-- Unnest of a subquery that produces a single input row.
SELECT x, y FROM (SELECT * FROM arrays WHERE x = 7) CROSS JOIN UNNEST(ys) AS _(y)
----
-- Join on a replicated column, with the unnest above the join.
SELECT a.x, u.k, y
FROM arrays a
JOIN (VALUES (7), (8)) AS u(k) ON u.k = a.x
CROSS JOIN UNNEST(a.ys) AS _(y)
----
-- The same rows with the unnest written below the join, where the join reads
-- no unnested column.
SELECT a.x, u.k, y
FROM arrays a
CROSS JOIN UNNEST(a.ys) AS _(y)
JOIN (VALUES (7), (8)) AS u(k) ON u.k = a.x
----
-- A self-join of an unnested relation on a replicated column and an unnested
-- one matches on both.
WITH v AS (
  SELECT a, array_agg(b) AS bs
  FROM (VALUES (1, 11), (1, 12), (2, 21)) AS t(a, b)
  GROUP BY a
),
u AS (
  SELECT a, x FROM v CROSS JOIN UNNEST(bs) AS _(x)
)
SELECT u1.a, u1.x
FROM u u1
JOIN u u2 ON u1.a = u2.a AND u1.x = u2.x
----
-- An unnest on the preserved side of a LEFT join commutes above the join for
-- multi-element, empty, and NULL arrays.
-- duckdb: VALUES (1, 10, 1), (1, 20, 1)
SELECT t.k, e, u.k
FROM (VALUES
  (1, ARRAY[10, 20]),
  (2, ARRAY[]),
  (3, NULL)
) AS t(k, items)
CROSS JOIN UNNEST(items) AS w(e)
LEFT JOIN (VALUES (1), (2), (3)) AS u(k) ON t.k = u.k
----
-- Preserved-side expansion commutes above a semi join.
SELECT t.k, e
FROM (VALUES
  (1, ARRAY[10, 20]),
  (2, ARRAY[]),
  (3, NULL)
) AS t(k, items)
CROSS JOIN UNNEST(items) AS u(e)
WHERE EXISTS (SELECT 1 FROM (VALUES (1), (2), (3)) AS s(k) WHERE s.k = t.k)
----
-- Preserved-side expansion commutes above an anti join.
SELECT t.k, e
FROM (VALUES
  (1, ARRAY[10, 20]),
  (2, ARRAY[]),
  (3, NULL),
  (4, ARRAY[30])
) AS t(k, items)
CROSS JOIN UNNEST(items) AS u(e)
WHERE NOT EXISTS (SELECT 1 FROM (VALUES (1)) AS s(k) WHERE s.k = t.k)
----
-- Join on an unnested column.
SELECT a.x, y
FROM arrays a
CROSS JOIN UNNEST(a.ys) AS _(y)
JOIN (VALUES (10), (40)) AS u(k) ON u.k = y
----
-- A join on an expression over an unnested column, with a WHERE that ORs an IN
-- subquery on a replicated column with another condition.
SELECT a.x, y, e.v
FROM arrays a
CROSS JOIN UNNEST(a.ys) AS _(y)
LEFT JOIN elements e ON e.v = abs(y)
WHERE a.x = 7 OR a.x IN (SELECT v / 5 FROM elements)
----
-- `alias.*` on an UNNEST relation whose alias carries no column list.
SELECT u.* FROM (VALUES (1, ARRAY[10, 20])) AS s(a, b) CROSS JOIN UNNEST(b) AS u
----
-- Join whose other side unnests a constant array.
SELECT a.x, s
FROM arrays a
JOIN (SELECT s FROM UNNEST(ARRAY[7, 8]) AS u(s)) ON a.x = s
----
-- The same, with the unnest on the null-padded side of an outer join.
SELECT a.x, s
FROM arrays a
LEFT JOIN (SELECT s FROM UNNEST(ARRAY[7, 8]) AS u(s)) ON a.x = s
----
-- A constant array expands once per group from its table input.
SELECT t.v
FROM elements t
JOIN (
  SELECT v.y
  FROM (SELECT 1 FROM arrays WHERE x = 7 GROUP BY 1) u
  CROSS JOIN UNNEST(ARRAY[10, 40]) v(y)
) u ON t.v = u.y
----
-- A constant array expands once per row from a nested UNNEST.
SELECT t.v
FROM elements t
JOIN (
  SELECT v.y
  FROM (
    SELECT 1
    FROM arrays
    CROSS JOIN UNNEST(array_distinct(ys)) u(z)
  ) u
  CROSS JOIN UNNEST(ARRAY[10, 40]) v(y)
) u ON t.v = u.y
----
-- A filter between an outer join and an inner join reads the unnested value
-- the outer join pads.
SELECT t.k
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (VALUES (1)) AS r(k) CROSS JOIN UNNEST(ARRAY[10]) AS u(e)
) ON t.k = r.k
JOIN (VALUES (1), (2)) AS s(k) ON s.k = t.k
WHERE u.e IS NULL
----
-- The same with the filter on the table's column and the join key on the
-- unnested value.
SELECT t.k
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (VALUES (1, ARRAY[10]), (2, ARRAY[20])) AS r(k, arr)
  CROSS JOIN UNNEST(r.arr) AS u(e)
) ON t.k * 10 = u.e
JOIN (VALUES (1), (2)) AS s(k) ON s.k = t.k
WHERE r.k IS DISTINCT FROM 2
----
-- An unnest that reads another unnest on an outer join's null-supplying side.
SELECT count(*)
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (VALUES (ARRAY[1])) AS r(arr)
  CROSS JOIN UNNEST(r.arr) AS u(e)
  CROSS JOIN UNNEST(ARRAY[e, e]) AS w(f)
) ON t.k = u.e
LEFT JOIN (VALUES (1)) AS z(c) ON u.e = z.c
----
-- The same for a FULL join.
SELECT count(*)
FROM (VALUES (1), (2)) AS t(k)
FULL JOIN (
  (VALUES (ARRAY[1])) AS r(arr)
  CROSS JOIN UNNEST(r.arr) AS u(e)
  CROSS JOIN UNNEST(ARRAY[e, e]) AS w(f)
) ON t.k = u.e
LEFT JOIN (VALUES (1)) AS z(c) ON u.e = z.c
----
-- An unnest that reads the unnested value an outer join pads.
SELECT count(*), count(w.f)
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (VALUES (ARRAY[1])) AS r(arr) CROSS JOIN UNNEST(r.arr) AS u(e)
) ON t.k = u.e
CROSS JOIN UNNEST(ARRAY[e, e]) AS w(f)
LEFT JOIN (VALUES (1)) AS z(c) ON z.c = w.f
----
-- An 'x' with no array of its own reads no elements, so it matches none and
-- keeps a NULL. Every other 'x' whose array holds a listed element reads its
-- own value back.
WITH keyed AS (
  SELECT a.x FROM arrays a, arrays b WHERE a.x = b.x
),
joined AS (
  SELECT keyed.x, s.ys
  FROM keyed LEFT JOIN (SELECT * FROM arrays WHERE x < 9) s ON s.x = keyed.x
),
matched AS (
  SELECT joined.x FROM joined
  CROSS JOIN UNNEST(joined.ys) AS _(y)
  INNER JOIN elements ON elements.v = y
)
SELECT joined.x, matched.x AS m
FROM joined LEFT JOIN matched ON joined.x = matched.x
----
-- A join on both a replicated column and an unnested one, projecting a column
-- from each side.
SELECT a.x, y, u.k
FROM arrays a
CROSS JOIN UNNEST(a.ys) AS _(y)
JOIN (VALUES (7, 10), (8, 30)) AS u(k, m) ON u.k = a.x AND u.m = y
----
-- An IN subquery whose source unnests a column of another relation.
SELECT a
FROM (VALUES ('x')) AS s(a)
WHERE a IN (
  SELECT e FROM (VALUES (ARRAY['x'])) AS m(data) CROSS JOIN UNNEST(data) AS t(e))
----
-- An EXISTS subquery whose source unnests a column, correlated only by a
-- comparison on the unnested column.
SELECT x
FROM arrays a
WHERE EXISTS (
  SELECT 1
  FROM (VALUES (ARRAY[8, 5])) AS m(data) CROSS JOIN UNNEST(data) AS t(e)
  WHERE e > a.x)
----
-- The projected subquery does not expose the unnested value, but NOT EXISTS
-- still observes whether UNNEST produces a row. A NULL collection produces no
-- row.
SELECT k
FROM (VALUES ('a'), ('b'), ('c')) AS u(k)
WHERE NOT EXISTS (
  SELECT 1
  FROM (
    SELECT trim(k) AS projected_k
    FROM (VALUES ('a', 'x,y'), ('b', NULL)) AS p(k, csv)
    CROSS JOIN UNNEST(split(csv, ',')) AS t(item)
  ) p
  WHERE p.projected_k = u.k)
----
-- NOT EXISTS over an UNNEST of an input with no rows keeps every outer row.
SELECT k
FROM (VALUES (1), (3)) AS u(k)
WHERE NOT EXISTS (
  SELECT 1
  FROM (VALUES (1, 10, 'x,y'), (3, 20, 'z')) AS p(k, n, csv)
  CROSS JOIN UNNEST(split(csv, ',')) AS t(item)
  WHERE p.k = u.k
    AND ((p.k = 1 AND p.k = 2 AND p.n = 10) OR (p.k = 3 AND p.k = 4)))
----
-- INTERSECT ALL counts the rows produced by UNNEST on both inputs.
-- duckdb: VALUES (1)
SELECT k
FROM (VALUES (1, ARRAY[10, 20])) AS t(k, items)
CROSS JOIN UNNEST(items)
INTERSECT ALL
SELECT k
FROM (VALUES (1, ARRAY[30])) AS u(k, items)
CROSS JOIN UNNEST(items)
----
-- Returns the innermost element that matches the joined value 1.
SELECT c
FROM arrays AS t
CROSS JOIN UNNEST(t.nested) AS n(b)
CROSS JOIN UNNEST(n.b) AS m(c)
JOIN (VALUES (1)) AS u(x) ON c = u.x
----
-- EXISTS over an UNNEST of the outer row's own array asks whether any element
-- matches. An outer row whose array has no matching element answers false.
SELECT x, EXISTS (SELECT 1 FROM UNNEST(ys) AS _(y) WHERE y > 25) FROM arrays
----
-- The same over an array that is empty or NULL for some rows: those answer
-- false rather than dropping out. DuckDB spells the empty array literal
-- differently, so state the rows directly.
-- duckdb: VALUES (1, true), (2, false), (3, false), (4, false)
SELECT k, EXISTS (SELECT 1 FROM UNNEST(a) AS _(e) WHERE e > 15)
FROM (VALUES
  (1, ARRAY[10, 20]),
  (2, ARRAY[10]),
  (3, CAST(ARRAY[] AS ARRAY(INTEGER))),
  (4, CAST(NULL AS ARRAY(INTEGER)))
) AS s(k, a)
----
-- NOT EXISTS over the outer row's array. Only the row whose array holds a
-- larger element is excluded.
SELECT x FROM arrays WHERE NOT EXISTS (SELECT 1 FROM UNNEST(ys) AS _(y) WHERE y > 35)
----
-- A LATERAL subquery unnesting the outer row's array, filtered on the
-- unnested column.
SELECT x, y FROM arrays, LATERAL (SELECT e AS y FROM UNNEST(ys) AS _(e) WHERE e > 25) AS l
----
-- IN over the outer row's array is null-aware: true when an element equals
-- the left side, unknown when a NULL element or a NULL left side could be
-- hiding a match, and false when the array holds nothing at all.
-- duckdb: VALUES (1, false), (2, true), (3, false), (4, NULL), (5, true), (6, NULL), (7, false)
SELECT k, v IN (SELECT e FROM UNNEST(a) AS _(e))
FROM (VALUES
  (1, 99, ARRAY[10, 20]),
  (2, 20, ARRAY[10, 20]),
  (3, 5, CAST(ARRAY[] AS ARRAY(INTEGER))),
  (4, 99, ARRAY[10, NULL]),
  (5, 20, ARRAY[NULL, 20]),
  (6, CAST(NULL AS INTEGER), ARRAY[10]),
  (7, CAST(NULL AS INTEGER), CAST(ARRAY[] AS ARRAY(INTEGER)))
) AS s(k, v, a)
----
-- IN over the outer row's array whose subquery predicate is unknown for some
-- elements. An element the predicate neither accepts nor rejects is not in the
-- subquery's result, so it cannot hide a match: the answer is unknown only when
-- an element the predicate accepts is NULL, or the left side is NULL and the
-- result holds anything at all. DuckDB unnests a single list only, so state the
-- rows directly.
-- duckdb: VALUES (1, true), (2, false), (3, NULL), (4, NULL), (5, false)
SELECT k, v IN (SELECT e FROM UNNEST(a, b) AS _(e, f) WHERE f > 0)
FROM (VALUES
  (1, 20, ARRAY[20], ARRAY[1]),
  (2, 20, ARRAY[20], CAST(ARRAY[NULL] AS ARRAY(INTEGER))),
  (3, 99, CAST(ARRAY[NULL] AS ARRAY(INTEGER)), ARRAY[1]),
  (4, CAST(NULL AS INTEGER), ARRAY[10], ARRAY[1]),
  (5, CAST(NULL AS INTEGER), ARRAY[10], CAST(ARRAY[NULL] AS ARRAY(INTEGER)))
) AS s(k, v, a, b)
----
-- The subquery's predicate reads the ordinality of the unnested element.
-- DuckDB does not implement WITH ORDINALITY, so state the rows directly.
-- duckdb: VALUES (1, true), (2, false)
SELECT k, EXISTS (SELECT 1 FROM UNNEST(a) WITH ORDINALITY AS _(e, o) WHERE o = 2)
FROM (VALUES (1, ARRAY[10, 20]), (2, ARRAY[30])) AS s(k, a)
----
-- Two arrays unnested together inside the subquery are zipped. DuckDB unnests
-- a single list only, so state the rows directly.
-- duckdb: VALUES (1, true), (2, false)
SELECT k, EXISTS (SELECT 1 FROM UNNEST(a, b) AS _(e, f) WHERE e > f)
FROM (VALUES (1, ARRAY[10, 20], ARRAY[5, 50]), (2, ARRAY[1], ARRAY[9])) AS s(k, a, b)

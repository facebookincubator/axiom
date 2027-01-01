-- setup_file: common_setup.sql
-- setup
-- A larger relation with a strict key subset gives joins a stable physical
-- orientation while retaining both matching and non-matching keys.
CREATE TABLE t_large AS
SELECT source.a AS k, source.b AS v
FROM t source CROSS JOIN t multiplier
WHERE source.a < 3
----
-- A relation much larger than 't'.
CREATE TABLE t_huge AS
SELECT l.k, l.v
FROM t_large l CROSS JOIN t multiplier
----
-- 't_huge' with a stored column equal to 'k + 1' on some rows only.
CREATE TABLE t_huge_x AS
SELECT k, if(v < 30, k + 1, k) AS x
FROM t_huge
----
-- Rows where b1 and b2 differ, so joining on one is not joining on the other.
CREATE TABLE v AS
SELECT * FROM (VALUES (1, 2, 1), (2, 2, 2), (1, 1, 2)) AS v(a, b1, b2)
-- end_setup

-- A join condition no row satisfies keeps every left row and reads NULL for
-- the right side.
SELECT t1.a, t2.b FROM t t1 LEFT JOIN t t2 ON t1.a = t2.a AND 1 = 2
----
-- The same condition on an inner join yields nothing.
-- count 0
SELECT t1.a FROM t t1 JOIN t t2 ON t1.a = t2.a AND 1 = 2
----
-- A WHERE reading the side that never matches sees the NULLs the outer join
-- pads with: an IS NULL keeps every row.
SELECT t1.a FROM t t1 LEFT JOIN t t2 ON t1.a = t2.a AND 1 = 2 WHERE t2.b IS NULL
----
-- A comparison against those NULLs keeps none.
-- count 0
SELECT t1.a FROM t t1 LEFT JOIN t t2 ON t1.a = t2.a AND 1 = 2 WHERE t2.b > 5
----
-- A join condition that reads no columns stays on the join it is written on.
-- The condition fails when evaluated, and no row reaches it: the inner join's
-- keys never match. The LEFT JOIN keeps every row of its preserved side.
SELECT count(*)
FROM t_huge h JOIN t ON h.k = t.a
LEFT JOIN (
  t u
  JOIN t v ON u.a = v.a + 10 AND 1 / 0 = 1
) ON t.a = u.a
----
-- A filter between two joins, kept out of both inputs by the outer join's
-- null padding, still lets the joins be reordered. Only a = 3 finds a match
-- above 140, so the surviving rows are the null-padded ones: pushing the
-- predicate into 'r' would keep a = 3 as well.
-- ordered
SELECT o.a, o.b
FROM t o
LEFT JOIN t r ON o.a = r.a AND r.b > 140
JOIN t s ON o.b = s.b
WHERE r.b IS NULL OR r.b > 200
ORDER BY o.a, o.b

----
-- The same shape over a full outer join. The predicate admits nulls on the
-- right side, so the rows the join pads there are kept.
SELECT count(*), count(o.a), count(r.b)
FROM t o
FULL OUTER JOIN t r ON o.a = r.a AND r.b > 140
LEFT JOIN t s ON o.b = s.b
WHERE r.b IS NULL OR r.b > 200
----
-- The same predicate on the left side, which a full outer join pads as well.
SELECT count(*), count(o.a), count(r.b)
FROM t o
FULL OUTER JOIN t r ON o.a = r.a AND r.b > 140
LEFT JOIN t s ON o.b = s.b
WHERE o.b IS NULL OR o.b > 200
----
-- An IS NULL filter on a column two nested left joins pad keeps only the row
-- the outer join pads.
SELECT t.k
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (VALUES (1)) AS u(k) LEFT JOIN (VALUES (1)) AS v(k) ON u.k = v.k
) ON t.k = u.k
JOIN (VALUES (1), (2)) AS w(k) ON w.k = t.k
WHERE v.k IS NULL
----
-- A filter above the joins that reads the side a LEFT join pads keeps the
-- padded rows, wherever the joins run it.
-- ordered
SELECT o.a, o.b
FROM t o
JOIN t s ON o.b = s.b
LEFT JOIN t r ON o.a = r.a AND r.b > 140
WHERE r.b IS NULL OR r.b > 200
ORDER BY o.a, o.b
----
-- The same over a FULL join, reading the right side.
SELECT count(*), count(o.a), count(r.b)
FROM t o
LEFT JOIN t s ON o.b = s.b
FULL OUTER JOIN t r ON o.a = r.a AND r.b > 140
WHERE r.b IS NULL OR r.b > 200
----
-- The same over a FULL join, reading the left side.
SELECT count(*), count(o.a), count(r.b)
FROM t o
LEFT JOIN t s ON o.b = s.b
FULL OUTER JOIN t r ON o.a = r.a AND r.b > 140
WHERE o.b IS NULL OR o.b > 200
----
-- The same over a RIGHT join, which pads its left side.
SELECT count(*), count(o.a), count(r.b)
FROM t o
JOIN t s ON o.b = s.b
RIGHT JOIN t r ON o.a = r.a AND o.b > 130
WHERE o.b IS NULL OR o.b > 145
----
-- A filter above the joins on a column two nested left joins pad.
SELECT t.k
FROM (VALUES (1), (2)) AS t(k)
JOIN (VALUES (1), (2)) AS w(k) ON w.k = t.k
LEFT JOIN (
  (VALUES (1)) AS u(k) LEFT JOIN (VALUES (1)) AS v(k) ON u.k = v.k
) ON t.k = u.k
WHERE v.k IS NULL
----
-- A filter above a cross join and a LEFT join whose condition reads both sides
-- of the cross join.
SELECT count(*)
FROM t t1
CROSS JOIN t t2
LEFT JOIN t t3 ON t3.a = t1.a AND t3.b > t2.b
WHERE coalesce(t3.c, 0) < t1.c
----
-- JOIN with UNION ALL subquery.
SELECT t1.a, t1.b
FROM t t1 JOIN (SELECT a FROM t WHERE a = 1 UNION ALL SELECT a FROM t WHERE a = 2) t2 ON t1.a = t2.a

----
-- LEFT JOIN with cardinality(coalesce(...)) in WHERE clause.
-- duckdb: SELECT a, 2, NULL FROM t
WITH s AS (SELECT a, ARRAY[a, b] AS numbers FROM t),
r AS (SELECT a, ARRAY[a, b] AS numbers FROM t WHERE false)
SELECT s.a, cardinality(coalesce(r.numbers, s.numbers)), cardinality(r.numbers)
FROM s LEFT JOIN r ON s.a = r.a WHERE cardinality(coalesce(r.numbers, s.numbers)) > 0

----
-- LEFT JOIN with element_at(coalesce(...)) in WHERE clause.
-- duckdb: SELECT a, b FROM t
WITH s AS (SELECT a, ARRAY[a, b] AS numbers FROM t),
r AS (SELECT a, ARRAY[a, b] AS numbers FROM t WHERE false)
SELECT s.a, element_at(coalesce(r.numbers, s.numbers), 2)
FROM s LEFT JOIN r ON s.a = r.a WHERE element_at(coalesce(r.numbers, s.numbers), 1) > 0

----
-- Both operand orders return the left key for matched and unmatched left rows.
SELECT coalesce(t_k, u_k), coalesce(u_k, t_k)
FROM (VALUES (1), (2), (NULL)) AS t(t_k)
LEFT JOIN (VALUES (1), (3)) AS u(u_k) ON t_k = u_k

----
-- Both operand orders return the right key for matched and unmatched right rows.
SELECT coalesce(t_k, u_k), coalesce(u_k, t_k)
FROM (VALUES (1), (2)) AS t(t_k)
RIGHT JOIN (VALUES (1), (3), (NULL)) AS u(u_k) ON t_k = u_k

----
-- An inner join with the smaller input written first returns all matching
-- rows and does not match NULL keys.
-- ordered
SELECT t_k, u_k
FROM (VALUES (1), (3), (NULL)) AS u(u_k)
JOIN (VALUES (1), (2), (3), (4), (NULL)) AS t(t_k) ON u_k = t_k
ORDER BY t_k, u_k

----
-- An inner join key is non-null in rows consumed by a subsequent outer join.
SELECT t.a, v.k
FROM (VALUES (NULL), (1)) AS t(a)
JOIN (VALUES (0), (1)) AS u(x) ON coalesce(t.a, 0) = u.x
LEFT JOIN (VALUES (0), (1), (2)) AS v(k) ON coalesce(u.x, 0) = v.k

----
-- A FULL join on a key computed from a column read nowhere else matches on
-- the computed value: a = 2 maps to 4, so those rows and the right rows with
-- a = 2 are both padded.
SELECT t2.a, count(*)
FROM t t1 FULL JOIN t t2 ON coalesce(nullif(t1.a, 2), 4) = t2.a
GROUP BY t2.a

----
-- Joins on the same computed key, with shuffled inputs.
-- session: optimizer.broadcast_size_limit = 0B
SELECT count(*), sum(x.b), sum(y.b), sum(z.b)
FROM t x
JOIN t y ON x.a + 1 = y.a
JOIN t z ON x.a + 1 = z.a
----
-- Joins of a much larger relation on the same computed key, which imply that
-- the other two relations' keys are equal.
SELECT count(*), sum(y.b), sum(z.b)
FROM t_huge x
JOIN t y ON x.k + 1 = y.a
JOIN t z ON x.k + 1 = z.a
----
-- Two joins on columns of a much larger relation, one through a computed key,
-- that the third join equates. A row whose 'x.x' differs from 'x.k + 1'
-- matches no row.
SELECT count(*), sum(y.b), sum(z.b)
FROM t_huge_x x
JOIN t y ON x.k + 1 = y.a
JOIN t z ON x.x = z.a AND z.a = y.a
----
-- Left joins on the same computed key of the preserved side, with shuffled
-- inputs.
-- session: optimizer.broadcast_size_limit = 0B
SELECT count(*), sum(x.b), sum(y.b), sum(z.b)
FROM t x
LEFT JOIN t y ON x.a + 1 = y.a
LEFT JOIN t z ON x.a + 1 = z.a
----
-- A join condition that repeats the computed key.
SELECT count(*), sum(x.b), sum(y.b)
FROM t x
JOIN t y ON x.a + 1 = y.a AND (x.a + 1) * 40 < y.b
----
-- A left join condition that repeats the computed key keeps the rows it does
-- not match.
SELECT count(*), sum(x.b), sum(y.b)
FROM t x
LEFT JOIN t y ON x.a + 1 = y.a AND (x.a + 1) * 40 < y.b
----
-- A join on a computed key with a condition on one side that stays in the join.
SELECT count(*), sum(x.b), sum(y.b)
FROM t x
JOIN t y ON x.a + 1 = y.a AND x.a + random() >= x.a
----
-- A semi join that projects a mark, under a join on the same computed key.
SELECT count(*), sum(x.b), sum(y.b)
FROM t x
JOIN t y ON x.a + 1 = y.a
WHERE x.a + 1 IN (SELECT a FROM t WHERE a < 3) OR x.b > 100
----
-- A computed key that is NULL-tolerant, on an inner join under a left join,
-- and joined on again above the left join, where the left join's padding
-- changes its value: padded rows match 'u.a = 1'.
SELECT count(*), sum(w.b), sum(u.b)
FROM t w
LEFT JOIN (t x JOIN t y ON coalesce(x.a + 1, 0) = y.a) ON w.b = x.b
JOIN t u ON coalesce(x.a + 1, 0) = u.a - 1
----
-- Two semi joins whose probe key is the same constant, under a join on a
-- computed key. The semi joins keep every row.
SELECT count(*), sum(x.b), sum(y.b)
FROM (SELECT a, b FROM t WHERE 1 IN (SELECT a FROM t)) x
JOIN (SELECT a, b FROM t WHERE 1 IN (SELECT a + 0 FROM t)) y
  ON x.a + 1 = y.a
----
-- A computed key reading two relations, one of them much larger, compared with
-- a computed key of a third relation and joined on again.
SELECT count(*), sum(z.b), sum(w.b)
FROM t x, t_large y, t z, t w
WHERE x.a = y.k AND x.b = z.b AND x.b + y.v = z.b + 10 AND x.b + y.v = w.b - 10
----
-- A computed key reading two relations, joined on and compared with a column
-- of one of them.
SELECT count(*), sum(x.b), sum(w.b)
FROM t x, t_large y, t w
WHERE x.a = y.k AND x.b + y.v = w.b - 10 AND x.b + y.v > 100
----
-- An anti join on a computed key against a much larger relation, under a join
-- equating that key with a computed key of another relation.
SELECT count(*), sum(x.b), sum(z.v)
FROM t x
JOIN t_large z ON x.a + 1 = z.k + 1
WHERE NOT EXISTS (SELECT 1 FROM t_huge l WHERE l.k = x.a + 1)
----
-- Computed keys over tables without statistics, where the second table joins
-- only the third, on a different key.
SELECT count(*), sum(y.b), sum(w.b)
FROM t_no_stats x, t_no_stats y, t_no_stats z, t_no_stats w
WHERE y.a * 10 = z.b AND x.a + 1 = z.a - 1 AND x.a + 1 = w.a * 2
----
-- Left joins over tables without statistics on the same computed key of the
-- preserved side.
SELECT count(*), sum(y.b), sum(z.b)
FROM t_no_stats x
LEFT JOIN t_no_stats y ON x.a + 1 = y.a
LEFT JOIN t_no_stats z ON x.a + 1 = z.a
----
-- A join nested under an inner join over tables without statistics, where the
-- outer table's key equals the keys of both nested operands.
SELECT count(*), sum(x.b), sum(p.b)
FROM t_no_stats x
JOIN (
  SELECT y.a, z.b
  FROM t_no_stats y
  JOIN t_no_stats z ON y.a = z.a
) p ON x.a = p.a
----
-- A right join nested under an inner join over tables without statistics.
SELECT count(*), sum(x.b), count(p.ya)
FROM t_no_stats x
JOIN (
  SELECT y.a AS ya, z.a
  FROM t_no_stats y
  RIGHT JOIN t_no_stats z ON y.a = z.a
) p ON x.a = p.a
----
-- An inner join nested under a right join over tables without statistics.
SELECT count(*), sum(x.b), sum(p.b)
FROM t_no_stats x
RIGHT JOIN (
  SELECT y.a, z.b
  FROM t_no_stats y
  JOIN t_no_stats z ON y.a = z.a
) p ON x.a = p.a
----
-- A computed key over an unnested value, equated with a computed key of the
-- relation joined below the expansion, and joined on again above it.
SELECT count(*), sum(v.v), sum(u.b)
FROM t x
CROSS JOIN UNNEST(ARRAY[x.a, x.b]) AS r(e)
JOIN t_large v ON x.a = v.k AND e + 1 = v.v + 1
JOIN t u ON e + 1 = u.b + 1
----
-- INTERSECT ALL with a much larger relation on 'a', which a computed key of
-- the left input reads, under a join on that key. The left side holds 25
-- copies of 1 and the right 1125, so 25 survive, each matching the 5 rows of
-- 'z' with a = 2. DuckDB ignores ALL in INTERSECT ALL.
-- duckdb: VALUES (125, 10000)
SELECT count(*), sum(z.b)
FROM (
  SELECT x.a FROM t x JOIN t y ON x.a + 1 = y.a - 1
  INTERSECT ALL
  SELECT u.k FROM t_huge u
) s
JOIN t z ON s.a + 1 = z.a
----
-- Cross products with a pair of relations joined on a computed key.
SELECT count(*), sum(x.b), sum(w.b), sum(z.b)
FROM t x, t_large y, t z, t w
WHERE x.a + 1 = w.a
----
-- A cross join that reads no column of one side still pairs each row with
-- every row of that side.
SELECT count(*)
FROM t t1, (SELECT a, count(*) AS c FROM t GROUP BY a) s

----
-- NULL keys matched by INTERSECT remain nullable in a subsequent join.
SELECT i.x, v.k
FROM (
  SELECT x FROM (VALUES (NULL), (1)) AS a(x)
  INTERSECT
  SELECT x FROM (VALUES (NULL), (1)) AS b(x)
) AS i
LEFT JOIN (VALUES (0), (1)) AS v(k) ON coalesce(i.x, 0) = v.k

----
-- An empty scalar subquery supplies NULL to a subsequent join key.
SELECT s.x, v.k
FROM (SELECT (SELECT 1 FROM t WHERE a = 999) AS x) AS s
LEFT JOIN (VALUES (0), (1)) AS v(k) ON coalesce(s.x, 0) = v.k

----
-- An outer join makes a non-null input column nullable in subsequent joins.
SELECT t.a, u.x, v.k
FROM (VALUES (1)) AS t(a)
LEFT JOIN (VALUES (2)) AS u(x) ON t.a = u.x
LEFT JOIN (VALUES (0)) AS v(k) ON coalesce(u.x, 0) = v.k

----
-- A null-extended output remains available when an inner join below it
-- equates its source to a different column.
WITH
  t(k, a) AS (VALUES (0, 'x'), (1, 'y'), (2, 'z')),
  u(k, z) AS (VALUES (0, 'x'), (1, 'y')),
  s AS (
    SELECT t.k, u.z
    FROM u
    JOIN t ON u.z = t.a
  )
SELECT t.k, count(s.z)
FROM t
LEFT JOIN s ON t.k = s.k
GROUP BY t.k

----
-- Two inputs connected only through a third can join through that input.
SELECT t_k, u_k, k
FROM (VALUES (1), (2)) AS t(t_k)
CROSS JOIN (VALUES (1), (3)) AS u(u_k)
JOIN (VALUES (1), (2), (3)) AS v(k) ON t_k = k AND u_k = k

----
-- An equality that needs columns from both earlier inputs is still applied.
SELECT t_k, u_k, k
FROM (VALUES (1, 10), (2, 20)) AS t(t_k, t_c)
CROSS JOIN (VALUES (1, 1), (2, 2)) AS u(u_k, u_c)
JOIN (VALUES (1, 11), (2, 99)) AS v(k, c)
  ON t_k = k AND u_k = k AND t_c + u_c = c

----
-- A RIGHT theta join preserves unmatched right rows, including a NULL key.
-- ordered
SELECT t_k, u_k
FROM (VALUES (NULL), (2)) AS u(u_k)
RIGHT JOIN (VALUES (1), (3), (NULL)) AS t(t_k) ON u_k < t_k
ORDER BY t_k NULLS LAST, u_k NULLS LAST

----
-- Both operand orders return the available key for every FULL join row.
SELECT coalesce(t_k, u_k), coalesce(u_k, t_k)
FROM (VALUES (1), (2), (NULL)) AS t(t_k)
FULL JOIN (VALUES (1), (3), (NULL)) AS u(u_k) ON t_k = u_k

----
-- A null-padded key with non-default null behavior cannot be discarded.
SELECT coalesce(t_k, coalesce(u_k, 0))
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k)
  ON t_k = coalesce(u_k, 0)

----
-- COALESCE of equal join keys can be rewritten after grouping by both keys.
SELECT coalesce(t_k, u_k), count(*)
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k) ON t_k = u_k
GROUP BY t_k, u_k

----
-- Groups matched and unmatched LEFT JOIN rows by their available key.
SELECT coalesce(t_k, u_k) AS user_rid, count(*)
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k) ON t_k = u_k
GROUP BY 1

----
-- Groups by the COALESCE of the join keys while counting the left key.
SELECT coalesce(t_k, u_k) AS user_rid, count(t_k)
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k) ON t_k = u_k
GROUP BY 1

----
-- Groups by both the COALESCE of the join keys and the left key.
SELECT coalesce(t_k, u_k) AS user_rid, t_k, count(*)
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k) ON t_k = u_k
GROUP BY 1, 2
----
-- A one-row constant null-supplying side becomes a conditional value.
SELECT t.a, v.k
FROM (VALUES (1), (2)) AS t(a)
LEFT JOIN (VALUES (1)) AS v(k) ON t.a = v.k
ORDER BY 1
----
-- A filter on an outer join's null-producing side does not hold for padded
-- rows above the join.
SELECT CASE WHEN matching.b = 10 THEN 1 ELSE preserved.b END
FROM t preserved
LEFT JOIN (SELECT a, b FROM t WHERE b = 10) matching
  ON preserved.a = matching.a
----
-- A constant in an outer join condition does not hold for padded rows above
-- the join.
SELECT CASE WHEN matching.b = 10 THEN 1 ELSE preserved.b END
FROM t preserved
LEFT JOIN t matching
  ON preserved.a = matching.a AND matching.b = 10
----
-- A constant from an inner join condition holds above the join.
SELECT CASE WHEN matching.b = 10 THEN 1 ELSE preserved.b END
FROM t preserved
JOIN t matching ON preserved.a = matching.a AND matching.b = 10
----
-- A constant computed above a full join keeps its value on rows where the
-- join null-extends an equal constant computed by one input.
SELECT padded.v, preserved.k, 0 AS above
FROM (SELECT k, 0 AS v FROM (VALUES (1)) AS input(k)) AS padded
FULL JOIN (VALUES (2)) AS preserved(k) ON padded.k = preserved.k
----
-- A left join's padded key passes through a full join above it when an inner
-- join on the padded side equates the key with another column.
SELECT t.k, u.z
FROM (VALUES (1), (2)) AS t(k)
LEFT JOIN (
  (SELECT 1 AS z UNION ALL SELECT 3) AS u
  JOIN (VALUES (1), (3)) AS v(k) ON u.z = v.k
) ON t.k = u.z
FULL JOIN (VALUES (1), (2)) AS w(k) ON t.k = w.k

----
-- Groups by the right key of an inner join while counting the left key.
SELECT u_k, count(t_k)
FROM (VALUES (NULL), (1), (2), (2)) AS t(t_k)
JOIN (VALUES (NULL), (1), (2), (3)) AS u(u_k) ON t_k = u_k
GROUP BY u_k

----
-- Returns both keys of an inner join.
SELECT t_k, u_k
FROM (VALUES (NULL), (1), (2), (2)) AS t(t_k)
JOIN (VALUES (NULL), (1), (2), (3)) AS u(u_k) ON t_k = u_k

----
-- Returns every key from a chain of inner joins.
SELECT t_k, u_k, k
FROM (VALUES (1), (2)) AS v(k)
JOIN (
  (VALUES (1), (2)) AS t(t_k)
  JOIN (VALUES (1), (2)) AS u(u_k) ON t_k = u_k
) ON k = u_k

----
-- Groups by both keys of an inner join.
SELECT u_k, t_k, count(*)
FROM (VALUES (NULL), (1), (2), (2)) AS t(t_k)
JOIN (VALUES (NULL), (1), (2), (3)) AS u(u_k) ON t_k = u_k
GROUP BY u_k, t_k

----
-- ROLLUP keeps equal inner-join keys as separate grouping dimensions.
SELECT u_k, t_k, grouping(u_k), grouping(t_k), count(*)
FROM (VALUES (NULL), (1), (2), (2)) AS t(t_k)
JOIN (VALUES (NULL), (1), (2), (3)) AS u(u_k) ON t_k = u_k
GROUP BY ROLLUP(u_k, t_k)

----
-- ROLLUP can null the two join keys independently.
SELECT coalesce(t_k, u_k), grouping(u_k), grouping(t_k), count(*)
FROM (VALUES (NULL), (1), (2)) AS t(t_k)
LEFT JOIN (VALUES (NULL), (1), (3)) AS u(u_k) ON t_k = u_k
GROUP BY ROLLUP(u_k, t_k)

----
-- LEFT-to-INNER JOIN conversion with aggregation. replaceJoinOutputs must not
-- replace post-aggregation references (exprs) with pre-aggregation expressions.
SELECT DISTINCT b.c
FROM t AS a
LEFT JOIN (
    SELECT a, CAST(c AS REAL) AS c FROM t
    CROSS JOIN UNNEST(ARRAY[1]) AS v(x)
) AS b ON a.a = b.a
WHERE b.a > 0
----
-- Two aliases of the same source column (v AS x, v AS y) from a LEFT JOIN.
-- Join output columns must not produce duplicates.
SELECT x, y
FROM (SELECT 1 AS k) AS a
LEFT JOIN (
    SELECT k, m, v AS x, v AS y
    FROM (SELECT 1 AS k, 1 AS m, 1 AS v)
) AS b ON a.k = b.k
----
-- Same join, with DISTINCT. The duplicate aliases must not produce duplicate
-- grouping keys in the aggregation.
SELECT DISTINCT b.x, b.y
FROM (SELECT 1 AS k) AS a
LEFT JOIN (
    SELECT k, m, v AS x, v AS y
    FROM (SELECT 1 AS k, 1 AS m, 1 AS v)
) AS b ON a.k = b.k
----
-- Same join, with DISTINCT and WHERE that converts LEFT to INNER. The
-- aggregation must not have duplicate grouping keys after join replacement.
SELECT DISTINCT b.x, b.y
FROM (SELECT 1 AS k) AS a
LEFT JOIN (
    SELECT k, m, v AS x, v AS y
    FROM (SELECT 1 AS k, 1 AS m, 1 AS v)
) AS b ON a.k = b.k
WHERE b.m = 1
----
-- CROSS JOIN UNNEST with two JOINs that have constant equality filters.
-- The reducing-join optimization must not prune columns needed by the output.
-- duckdb: VALUES (1, 2)
SELECT t.a, t.b
FROM (
    SELECT a, b, items
    FROM (VALUES
        (1, 2, ARRAY[ROW(10 AS k)]),
        (3, 4, ARRAY[ROW(20 AS k)])
    ) _(a, b, items)
) t
CROSS JOIN UNNEST(t.items) _(r)
JOIN (VALUES (1, 10), (1, 20)) u(c, k) ON u.k = r.k AND u.c = 1
JOIN (VALUES (1, 10)) v(c, k) ON v.k = u.k AND v.c = 1
----
-- A RIGHT JOIN preserves equal columns from its NULL-padded input.
-- duckdb: SELECT NULL::BIGINT, NULL::BIGINT, a FROM t CROSS JOIN UNNEST(ARRAY[1, 2, 3])
SELECT t.b, u.b, v.a
FROM t JOIN t AS u ON t.b = u.b
RIGHT JOIN (
    SELECT a, b
    FROM t CROSS JOIN UNNEST(ARRAY[1, 2, 3]) AS _(x)
) v ON t.a = v.b
----
-- Chained LEFT JOINs with same-named columns and GROUP BY.
-- a.ds must group by a's column, not c's.
SELECT a.ds
FROM (VALUES ('d1'), ('d2')) a(ds)
LEFT JOIN (VALUES ('d3')) b(ds) ON (a.ds = b.ds)
LEFT JOIN (SELECT 'x' as ds WHERE false) c ON (a.ds = c.ds)
GROUP BY 1
----
-- A repeated equi-condition joins on that pair once.
SELECT * FROM (VALUES (1)) t(a) JOIN (VALUES (1)) u(b) ON t.a = u.b AND t.a = u.b
----
-- Same, with the repeat written in the opposite orientation.
SELECT * FROM (VALUES (1)) t(a) JOIN (VALUES (1)) u(b) ON t.a = u.b AND u.b = t.a
----
-- A filter below DISTINCT on the preserved side of a LEFT JOIN also restricts
-- matching rows from the nullable side.
SELECT d.a, count(u.b)
FROM (SELECT DISTINCT a FROM t WHERE a >= 2) d
LEFT JOIN t u ON d.a = u.a
GROUP BY d.a
----
-- The same propagation from the preserved input of a RIGHT JOIN.
SELECT d.a, count(t.b)
FROM t
RIGHT JOIN (SELECT DISTINCT a FROM t WHERE a >= 2) d ON t.a = d.a
GROUP BY d.a
----
-- An inner join whose key expression a filter on the same input fixes to one
-- value returns only the other input's rows matching that value.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(b) AS (VALUES (1), (2))
SELECT a, v.b
FROM t
JOIN (SELECT b, b + 1 AS k FROM u) v ON a = v.k
WHERE v.b = 1
----
-- Filters on both inputs that fix the keys to unequal values return no rows.
-- count 0
WITH
t(a) AS (VALUES (1), (2), (3)),
u(b) AS (VALUES (1), (2))
SELECT a, v.b
FROM t
JOIN (SELECT b, b + 1 AS k FROM u) v ON a = v.k
WHERE v.b = 1 AND a = 3
----
-- A LEFT JOIN whose left key expression is filtered to a value no right row
-- matches pads the left row with NULLs.
WITH
t(a) AS (VALUES (1), (2)),
u(b) AS (VALUES (2), (5))
SELECT v.a, b
FROM (SELECT a, a + 1 AS k FROM t) v
LEFT JOIN u ON v.k = b
WHERE v.a = 2
----
-- A LEFT JOIN whose right key expression is filtered to one value keeps every
-- left row.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(b) AS (VALUES (1), (2))
SELECT a, v.b
FROM t
LEFT JOIN (SELECT b, b + 1 AS k FROM u) v ON a = v.k AND v.b = 1
----
-- A semi join on an expression key whose subquery is filtered to one value
-- keeps only the rows matching that value.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(b) AS (VALUES (1), (2))
SELECT a
FROM t
WHERE EXISTS (SELECT 1 FROM u WHERE u.b + 1 = t.a AND u.b = 1)
----
-- An inner join whose column key a filter fixes to one value returns only the
-- other input's rows whose key expression has that value.
WITH
t(a) AS (VALUES (1), (2), (3)),
u(b) AS (VALUES (1), (2))
SELECT a, b
FROM t
JOIN u ON a = b + 1
WHERE a = 2
----
-- A join that matches NULL keys, whose key expression a filter fixes to NULL,
-- returns the other input's NULL-key rows.
WITH
t(a) AS (VALUES (1), (NULL)),
u(b) AS (VALUES (1), (2))
SELECT a, v.b
FROM t
JOIN (SELECT b, nullif(b, 1) AS k FROM u) v ON a IS NOT DISTINCT FROM v.k
WHERE v.b = 1
----
-- A FULL JOIN cannot use a predicate from one input to restrict the other.
SELECT *
FROM (SELECT * FROM t WHERE a >= 2) t
FULL JOIN t u ON t.a = u.a
----
-- A FULL JOIN that the WHERE reduces to an inner join filters through the
-- coalesced key: once reduced, the condition on p.b and q.b must still apply.
SELECT count(*)
FROM (
  SELECT coalesce(p.a, q.a) AS k, p.b AS pb, q.a AS x, q.b AS qb
  FROM t p FULL JOIN t q ON p.a = q.a)
WHERE ((k < 3 AND pb > qb) OR (x < 3 AND qb < 0)) AND pb >= 0 AND qb > 0
----
-- Same, with the condition on the left key wrapped in coalesce. A copy through
-- the keys, simplified with the keys non-null, splits into a condition on q
-- and one on p.b and q.b; the condition on p.b and q.b must still apply.
SELECT count(*)
FROM (
  SELECT p.a AS pa, p.b AS pb, q.a AS x, q.b AS qb
  FROM t p FULL JOIN t q ON p.a = q.a)
WHERE ((coalesce(pa, 0) < 3 AND pb > qb) OR (x < 3 AND qb < 0))
  AND pb >= 0 AND qb > 0
----
-- A filter can cross two joins when the first join preserves it on its output.
SELECT q.a, count(v.b)
FROM (
  SELECT d.a, u.a AS x
  FROM (SELECT DISTINCT a FROM t WHERE a >= 2) d
  JOIN t u ON d.a = u.a
) q
LEFT JOIN t v ON q.x = v.a
GROUP BY q.a
----
-- A filter on the preserved input of a semi join also restricts its matching
-- input.
SELECT t.a
FROM (SELECT * FROM t WHERE a >= 2) t
WHERE EXISTS (SELECT 1 FROM t u WHERE u.a = t.a)
----
-- A filter on the preserved input remains valid when EXISTS produces a mark.
SELECT t.a, EXISTS (SELECT 1 FROM t u WHERE u.a = t.a) AS matched
FROM (SELECT * FROM t WHERE a >= 2) t
----
-- NOT EXISTS preserves the filter while selecting non-matching rows.
-- count 0
SELECT t.a
FROM (SELECT * FROM t WHERE a >= 2) t
WHERE NOT EXISTS (SELECT 1 FROM t u WHERE u.a = t.a)
----
-- Null-aware marks and anti joins must retain NULLs on the matching input.
SELECT t.a, t.a IN (SELECT x FROM (VALUES (2), (null)) u(x)) AS matched
FROM (SELECT * FROM t WHERE a >= 2) t
----
-- A semi-project keeps columns needed by filters before its mark.
SELECT 1
FROM (VALUES (1, 1, 3), (4, 5, 6)) AS x(k, a, c)
JOIN t_large z ON x.k = z.k
WHERE (a = 1 OR x.k = 2)
  AND (c IN (SELECT k FROM (VALUES (1), (2)) AS _(k)) OR c = 3)
----
-- A one-row IN input filters the null-producing side of an outer join before
-- the surviving rows are aggregated.
SELECT count(DISTINCT id)
FROM (
  SELECT d.id
  FROM (VALUES (1), (2)) AS v(id)
  LEFT JOIN (VALUES (1, 'match'), (2, 'other')) AS d(id, job)
    ON d.id = v.id
  WHERE d.job IN (SELECT x FROM (VALUES ('match')) AS t(x))
) disputes
----
-- count 0
SELECT t.a
FROM (SELECT * FROM t WHERE a >= 2) t
WHERE t.a NOT IN (SELECT x FROM (VALUES (2), (null)) u(x))
----
-- Join keys that equate two columns of one side keep only the rows where they
-- are equal: (1, 1), (3, 3), (5, 5).
SELECT t.a, t.b
FROM (VALUES (1, 1), (2, 20), (3, 3), (4, 40), (5, 5)) AS t(a, b)
JOIN (SELECT DISTINCT a FROM (VALUES (1), (2), (3), (4), (5)) AS v(a)) AS u(a)
  ON t.a = u.a AND t.b = u.a
----
-- LEFT JOIN slot synthesis: u.x = u.y inferred from u.x = t.a AND u.y = t.a.
SELECT t.a, u.x
FROM (VALUES (1), (2), (3)) AS t(a)
LEFT JOIN (VALUES (1, 1), (3, 3), (4, 5)) AS u(x, y)
  ON u.x = t.a AND u.y = t.a
----
-- SEMI join slot synthesis: u.x = u.y inferred, so only rows where x = y
-- survive the semi-join filter. t.a = 2 has no matching u row (2, 3 fails).
SELECT t.a
FROM (VALUES (1), (2), (3)) AS t(a)
WHERE EXISTS (
  SELECT 1 FROM (VALUES (1, 1), (2, 3), (3, 3)) AS u(x, y)
  WHERE u.x = t.a AND u.y = t.a
)
----
-- RIGHT JOIN with a non-equi ON against a FROM-less scalar subquery and a
-- null-rejecting WHERE on the optional side. Returns the optional-side rows
-- that pass the predicate.
SELECT a.*
FROM t AS a
RIGHT JOIN (SELECT (SELECT c FROM t LIMIT 1) AS c0) AS u ON a.a < u.c0
WHERE a.b = 10
----
-- RIGHT JOIN with equi-key ON conditions against two FROM-less scalar
-- subqueries and a null-rejecting WHERE on the optional side. Returns the
-- single optional-side row whose keys match.
SELECT a.*
FROM t AS a
RIGHT JOIN (
  SELECT (SELECT a FROM t ORDER BY a LIMIT 1) AS a0,
         (SELECT b FROM t ORDER BY b LIMIT 1) AS b0
) AS u ON a.a = u.a0 AND a.b = u.b0
WHERE a.b = 10
----
-- FULL JOIN with a null-rejecting conjunct on the right input reduces to RIGHT,
-- so the right input keeps its unmatched rows.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE y > 0
----
-- FULL JOIN with a null-rejecting conjunct on the left input reduces to LEFT,
-- so the left input keeps its unmatched rows.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE a > 0
----
-- A conjunct over both inputs reads a left-input column the query does not
-- select.
SELECT b, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE a > 0 AND (a < y OR y IS NULL)
----
-- FULL JOIN with null-rejecting conjuncts on both inputs reduces to INNER.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE a > 0 AND y > 0
----
-- FULL JOIN whose only conjunct does not reject nulls stays FULL.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE coalesce(y, 1) > 0
----
-- IS NOT NULL on the right input rejects its nulls and reduces FULL to RIGHT.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (2, NULL), (3, 3), (4, NULL)) u(x, y) ON a = x
WHERE y IS NOT NULL
----
-- A coalesce that is false for a NULL right input rejects its nulls.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (2, NULL), (3, 3), (4, 0)) u(x, y) ON a = x
WHERE coalesce(y, 0) > 0
----
-- IS NOT NULL on the right input of a LEFT JOIN reduces it to INNER.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
LEFT JOIN (VALUES (1, 1), (2, NULL)) u(x, y) ON a = x
WHERE y IS NOT NULL
----
-- IS NULL on the right key of a LEFT JOIN keeps the unmatched left rows,
-- including one with a NULL key, once each when the right key repeats.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20), (NULL, 30)) t(a, b)
LEFT JOIN (VALUES (1, 1), (1, 2), (3, 3)) u(x, y) ON a = x
WHERE x IS NULL
----
-- IS NULL on the left key of a RIGHT JOIN keeps the unmatched right rows,
-- including one with a NULL key.
SELECT a, b, x, y
FROM (VALUES (1, 10), (1, 11), (2, 20)) t(a, b)
RIGHT JOIN (VALUES (1, 1), (3, 3), (NULL, 4)) u(x, y) ON a = x
WHERE a IS NULL
----
-- A left row whose only key match fails the ON condition is unmatched.
SELECT a, b, x
FROM (VALUES (1, 10), (2, 20), (3, 30)) t(a, b)
LEFT JOIN (VALUES (1, 1), (2, 5)) u(x, y) ON a = x AND y > 2
WHERE x IS NULL
----
-- IS NULL on a non-key right column also keeps matched rows where it is NULL.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20), (NULL, 30)) t(a, b)
LEFT JOIN (VALUES (1, NULL), (3, 3)) u(x, y) ON a = x
WHERE y IS NULL
----
-- IS NULL on the left key of a LEFT JOIN keeps only the left row with a NULL
-- key.
SELECT a, b, x
FROM (VALUES (1, 10), (2, 20), (NULL, 30)) t(a, b)
LEFT JOIN (VALUES (1, 1), (3, 3)) u(x, y) ON a = x
WHERE a IS NULL
----
-- A key that matches NULL to NULL can match a row whose right key is NULL.
SELECT a, b, x
FROM (VALUES (1, 10), (2, 20), (NULL, 30)) t(a, b)
LEFT JOIN (VALUES (1, 1), (NULL, 3)) u(x, y) ON a IS NOT DISTINCT FROM x
WHERE x IS NULL
----
-- A key that reads coalesce can match a row whose right column is NULL.
SELECT a, b, x
FROM (VALUES (0, 10), (2, 20)) t(a, b)
LEFT JOIN (VALUES (NULL, 1), (3, 3)) u(x, y) ON a = coalesce(x, 0)
WHERE x IS NULL
----
-- IS NULL on the right key of a FULL JOIN also keeps an unmatched right row
-- with a NULL key.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (NULL, 4)) u(x, y) ON a = x
WHERE x IS NULL
----
-- IS NULL on a right column that the ON condition compares keeps the unmatched
-- left rows, including one whose key matches only a row that fails the ON
-- condition.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20), (3, 30)) t(a, b)
LEFT JOIN (VALUES (1, 1), (2, 5), (2, NULL)) u(x, y) ON a = x AND y > 2
WHERE y IS NULL
----
-- IS NOT NULL on the left key and IS NULL on the right key of a FULL JOIN keep
-- the unmatched left rows with non-NULL keys.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20), (NULL, 30)) t(a, b)
FULL JOIN (VALUES (1, 1), (NULL, 4), (5, 5)) u(x, y) ON a = x
WHERE a IS NOT NULL AND x IS NULL
----
-- IS NULL on the right column of a LEFT JOIN on a non-equi condition keeps the
-- unmatched left rows.
SELECT a, b, x, y
FROM (VALUES (1, 10), (5, 20), (NULL, 30)) t(a, b)
LEFT JOIN (VALUES (3, 1), (4, 2)) u(x, y) ON a < x
WHERE x IS NULL
----
-- The same for the unmatched right rows of a RIGHT JOIN.
SELECT a, b, x, y
FROM (VALUES (1, 10), (5, 20)) t(a, b)
RIGHT JOIN (VALUES (3, 1), (0, 2), (NULL, 3)) u(x, y) ON a < x
WHERE a IS NULL
----
-- A conjunct on the right of a FULL JOIN drops its unmatched left rows, and IS
-- NULL on the left key drops its matched rows.
SELECT a, b, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
FULL JOIN (VALUES (1, 1), (3, 3), (4, -1)) u(x, y) ON a = x
WHERE y > 0 AND a IS NULL
----
-- A right row whose only key match fails the ON condition is unmatched.
SELECT a, x, y
FROM (VALUES (1, 10), (2, 20)) t(a, b)
RIGHT JOIN (VALUES (1, 1), (2, 5), (3, 3)) u(x, y) ON a = x AND b > 15
WHERE a IS NULL
----
-- A column that only a lambda reads does not reject nulls: the call that takes
-- the lambda returns a value whatever the column holds. The LEFT JOIN keeps its
-- unmatched row.
-- duckdb: VALUES (1, 1), (2, NULL)
SELECT t.a, u.x
FROM (VALUES 1, 2) t(a)
LEFT JOIN (VALUES 1) u(x) ON a = x
WHERE cardinality(array_sort(ARRAY[1, 2], e -> u.x)) = 2
----
-- IS NOT DISTINCT FROM matches NULL keys with each other.
SELECT a, x
FROM (VALUES (1), (2), (NULL)) t(a)
JOIN (VALUES (1), (NULL), (3)) u(x) ON a IS NOT DISTINCT FROM x
----
-- The same condition in WHERE.
SELECT a, x
FROM (VALUES (1), (2), (NULL)) t(a), (VALUES (1), (NULL), (3)) u(x)
WHERE a IS NOT DISTINCT FROM x
----
-- A join on IS NOT DISTINCT FROM matches the NULL a LEFT JOIN below it pads
-- with, so the LEFT JOIN keeps its unmatched row.
SELECT a, x, k
FROM (VALUES (1), (2)) t(a)
LEFT JOIN (VALUES (1)) u(x) ON a = x
JOIN (VALUES (NULL), (1)) w(k) ON x IS NOT DISTINCT FROM k
----
-- A LEFT JOIN on IS NOT DISTINCT FROM keeps the rows whose key matches nothing.
SELECT a, x
FROM (VALUES (1), (2), (NULL)) t(a)
LEFT JOIN (VALUES (1), (NULL)) u(x) ON a IS NOT DISTINCT FROM x
----
-- A NULL inside a key matches a NULL in the same position.
-- duckdb: VALUES (1)
SELECT n
FROM (VALUES (ARRAY[1, NULL], 1), (ARRAY[3], 2)) t(a, n)
JOIN (VALUES ARRAY[1, NULL]) u(a) ON t.a IS NOT DISTINCT FROM u.a
----
-- With an equality and IS NOT DISTINCT FROM on different keys, a NULL matches
-- a NULL on the IS NOT DISTINCT FROM key only.
SELECT a, b, x, y
FROM (VALUES (1, 1), (1, NULL), (NULL, 1), (NULL, NULL)) t(a, b)
JOIN (VALUES (1, 1), (1, NULL), (NULL, 1), (NULL, NULL)) u(x, y)
  ON a = x AND b IS NOT DISTINCT FROM y
----
-- The same with the equality in WHERE.
SELECT a, b, x, y
FROM (VALUES (1, 1), (1, NULL), (NULL, 1), (NULL, NULL)) t(a, b)
JOIN (VALUES (1, 1), (1, NULL), (NULL, 1), (NULL, NULL)) u(x, y)
  ON b IS NOT DISTINCT FROM y
WHERE a = x
----
-- An equality in WHERE on the IS NOT DISTINCT FROM keys drops the NULL keys.
SELECT a, x
FROM (VALUES (1), (2), (NULL)) t(a)
JOIN (VALUES (1), (NULL), (3)) u(x) ON a IS NOT DISTINCT FROM x
WHERE a = x
----
-- RIGHT and FULL JOIN on IS NOT DISTINCT FROM keep the rows whose key matches
-- nothing.
SELECT a, x
FROM (VALUES (1), (NULL)) t(a)
RIGHT JOIN (VALUES (1), (NULL), (3)) u(x) ON a IS NOT DISTINCT FROM x
----
SELECT a, x
FROM (VALUES (1), (2), (NULL)) t(a)
FULL JOIN (VALUES (1), (NULL), (3)) u(x) ON a IS NOT DISTINCT FROM x
----
-- IS NOT DISTINCT FROM keys that read different relations on one side.
SELECT a, b, x, y
FROM (VALUES (1), (NULL)) t(a)
CROSS JOIN (VALUES (2), (NULL)) v(b)
JOIN (VALUES (1, 2), (NULL, NULL), (1, NULL)) u(x, y)
  ON a IS NOT DISTINCT FROM x AND b IS NOT DISTINCT FROM y
----
-- Two IS NOT DISTINCT FROM keys do not make an equality between the other
-- sides hold: the equality drops the all-NULL row.
SELECT a, b, c
FROM (VALUES (1), (NULL)) t(a)
JOIN (VALUES (1), (NULL)) u(b) ON a IS NOT DISTINCT FROM b
JOIN (VALUES (1), (NULL)) v(c) ON a IS NOT DISTINCT FROM c
WHERE b = c
----
-- IS NOT DISTINCT FROM joins from t to two relations that w also joins to each
-- other.
SELECT t.a, t.b, w.c
FROM (VALUES (1, 1), (NULL, NULL)) t(a, b)
JOIN (VALUES (1, 1), (NULL, 2)) u(a, c) ON t.a IS NOT DISTINCT FROM u.a
JOIN (VALUES (1, 1), (NULL, 2)) v(b, c) ON t.b IS NOT DISTINCT FROM v.b
JOIN (VALUES (1, 1), (2, 2)) w(c, d) ON u.c = w.c AND v.c = w.d
----
-- An inner join on a column of a LEFT JOIN's null-padded side drops the padded
-- rows. A window between the two joins still sees them: count(*) counts all 15
-- rows, and each partition of l.a holds 5.
SELECT s.b, s.rb, s.cnt, s.cnt_a
FROM (
  SELECT l.b, r.b AS rb,
         count(*) OVER () AS cnt,
         count(*) OVER (PARTITION BY l.a) AS cnt_a
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
----
-- The same for a rank: the padded rows rank ahead of b = 100.
SELECT s.b, s.rb, s.rnk
FROM (
  SELECT l.b, r.b AS rb, rank() OVER (ORDER BY l.b DESC) AS rnk
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
----
-- A window ordered by the inner join's column still reads the padded rows:
-- they sort first, so b = 100 is row 13.
SELECT s.b, s.rb, s.rn
FROM (
  SELECT l.b, r.b AS rb,
         row_number() OVER (ORDER BY r.b NULLS FIRST, l.b) AS rn
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
----
-- The top row of each l.a partition. It is padded for a = 1, so the inner join
-- drops that partition.
SELECT s.a, s.rb
FROM (
  SELECT l.a, r.b AS rb,
         row_number() OVER (PARTITION BY l.a ORDER BY l.b DESC) AS rn
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
WHERE s.rn = 1
----
-- A window partitioned by the inner join's column: the padded rows form the
-- partition the inner join drops.
SELECT s.b, s.rb, s.cnt
FROM (
  SELECT l.b, r.b AS rb, count(*) OVER (PARTITION BY r.b) AS cnt
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
----
-- A window partitioned by an expression that is also NULL for b = 100: that
-- row shares the partition of the 12 padded rows, so its count is 13.
SELECT s.b, s.rb, s.cnt
FROM (
  SELECT l.b, r.b AS rb, count(*) OVER (PARTITION BY nullif(r.b, 100)) AS cnt
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
) s
JOIN t u ON s.rb = u.b
----
-- A FULL JOIN keeps its padded rows under a window as well: count(*) counts
-- all 15 rows.
SELECT s.lb, s.rb, s.cnt
FROM (
  SELECT l.b AS lb, r.b AS rb, count(*) OVER () AS cnt
  FROM (SELECT b FROM t WHERE b <= 100) l
  FULL JOIN (SELECT b FROM t WHERE b >= 100) r ON l.b = r.b
) s
JOIN t u ON s.rb = u.b
----
-- ORDER BY with LIMIT keeps the three largest b, and one of them is padded.
SELECT s.b, s.rb
FROM (
  SELECT l.b, r.b AS rb
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
  ORDER BY l.b DESC
  LIMIT 3
) s
JOIN t u ON s.rb = u.b
----
-- ORDER BY with OFFSET skips the twelve smallest b, and 100 is among them.
SELECT s.b, s.rb
FROM (
  SELECT l.b, r.b AS rb
  FROM t l LEFT JOIN t r ON l.b = r.b AND r.b IN (100, 140, 150)
  ORDER BY l.b
  OFFSET 12
) s
JOIN t u ON s.rb = u.b
----
-- ORDER BY with LIMIT over a RIGHT JOIN, whose null-padded side is on the left.
SELECT s.b, s.rb
FROM (
  SELECT l.b, r.b AS rb
  FROM t r RIGHT JOIN t l ON l.b = r.b AND r.b IN (100, 140, 150)
  ORDER BY l.b DESC
  LIMIT 3
) s
JOIN t u ON s.rb = u.b
----
-- A scalar subquery over the LEFT JOIN returns its 15 rows, padded ones
-- included, and fails.
-- error: Expected single row of input.
SELECT u.b
FROM t u
JOIN (
  SELECT (SELECT r.b FROM t l LEFT JOIN t r ON l.b = r.b AND r.b = 100) AS rb
) s ON u.b = s.rb
----
-- The same for a correlated scalar subquery, which returns 5 rows for each o.a.
-- error: Scalar sub-query has returned multiple rows
SELECT s.a, s.rb
FROM (
  SELECT o.a,
         (SELECT r.b FROM t l LEFT JOIN t r ON l.b = r.b AND r.b = 100 WHERE l.a = o.a) AS rb
  FROM t o
) s
JOIN t u ON s.rb = u.b
----
-- The projected b is the left side's, not the right side's filtered b.
SELECT t_left.b FROM t t_left JOIN t t_right ON t_left.a = t_right.a WHERE t_right.b = 10
----
-- 8-way self-join hitting the greedy join-enumeration cutoff.
SELECT count(*)
FROM t t1
JOIN t t2 ON t1.b = t2.b
JOIN t t3 ON t2.b = t3.b
JOIN t t4 ON t3.b = t4.b
JOIN t t5 ON t4.b = t5.b
JOIN t t6 ON t5.b = t6.b
JOIN t t7 ON t6.b = t7.b
JOIN t t8 ON t7.b = t8.b
----
-- 20-way self-join. Stress-tests greedy at multiples of the default cutoff;
-- result count is validated end-to-end against DuckDB.
SELECT count(*)
FROM t t1
JOIN t t2 ON t1.b = t2.b
JOIN t t3 ON t2.b = t3.b
JOIN t t4 ON t3.b = t4.b
JOIN t t5 ON t4.b = t5.b
JOIN t t6 ON t5.b = t6.b
JOIN t t7 ON t6.b = t7.b
JOIN t t8 ON t7.b = t8.b
JOIN t t9 ON t8.b = t9.b
JOIN t t10 ON t9.b = t10.b
JOIN t t11 ON t10.b = t11.b
JOIN t t12 ON t11.b = t12.b
JOIN t t13 ON t12.b = t13.b
JOIN t t14 ON t13.b = t14.b
JOIN t t15 ON t14.b = t15.b
JOIN t t16 ON t15.b = t16.b
JOIN t t17 ON t16.b = t17.b
JOIN t t18 ON t17.b = t18.b
JOIN t t19 ON t18.b = t19.b
JOIN t t20 ON t19.b = t20.b
----
-- 20-way FULL JOIN of an aggregate over a table with no statistics, on a key
-- USING coalesces. Verifies the chain plans and returns the matched rows.
WITH base AS (
  SELECT a, b, count(*) AS n
  FROM t_no_stats
  GROUP BY 1, 2
)
SELECT b, t1.n AS n1, t2.n AS n2, t3.n AS n3, t4.n AS n4, t5.n AS n5, t6.n AS n6, t7.n AS n7, t8.n AS n8, t9.n AS n9, t10.n AS n10, t11.n AS n11, t12.n AS n12, t13.n AS n13, t14.n AS n14, t15.n AS n15, t16.n AS n16, t17.n AS n17, t18.n AS n18, t19.n AS n19, t20.n AS n20
FROM base t1
FULL JOIN base t2 USING (b)
FULL JOIN base t3 USING (b)
FULL JOIN base t4 USING (b)
FULL JOIN base t5 USING (b)
FULL JOIN base t6 USING (b)
FULL JOIN base t7 USING (b)
FULL JOIN base t8 USING (b)
FULL JOIN base t9 USING (b)
FULL JOIN base t10 USING (b)
FULL JOIN base t11 USING (b)
FULL JOIN base t12 USING (b)
FULL JOIN base t13 USING (b)
FULL JOIN base t14 USING (b)
FULL JOIN base t15 USING (b)
FULL JOIN base t16 USING (b)
FULL JOIN base t17 USING (b)
FULL JOIN base t18 USING (b)
FULL JOIN base t19 USING (b)
FULL JOIN base t20 USING (b)
----
-- Greedy join enumeration (>= 5 tables) driven by a UNION ALL subquery.
SELECT b.v, s.k
FROM (SELECT k FROM (VALUES (1)) AS t (k) UNION ALL SELECT k FROM (VALUES (1)) AS t (k)) AS s
JOIN (VALUES (1)) AS a (k) ON s.k = a.k
JOIN (VALUES (1)) AS c (k) ON s.k = c.k
JOIN (VALUES (1)) AS d (k) ON s.k = d.k
JOIN (VALUES (1, 2)) AS b (k, v) ON s.k = b.k
----
-- Cross join where one relation has no equi-predicate and is connected
-- only by an inequality: the theta predicate must still be applied.
SELECT t1.a, t2.a FROM t t1, t t2, t t3 WHERE t1.a = t3.a AND t1.b < t2.b
----
-- Cross join with an unused constant row over an aggregation.
SELECT s FROM (SELECT a, sum(b) AS s FROM t GROUP BY a), (SELECT 1)
----
-- 1000 / (150 - t1.b) is computed in the input, where no other conjunct masks
-- its error, so the row with t1.b = 150 fails -- even though no pair containing
-- it satisfies t1.b < t2.b.
-- error: division by zero
SELECT t1.a, t2.a FROM t t1, t t2 WHERE t1.b < t2.b AND 1000 / (150 - t1.b) > t2.a
----
-- An untaken IF branch does not raise its error, including when the condition
-- and that branch read different tables.
SELECT t1.a, t2.a FROM t t1, t t2 WHERE if(t1.b > 0, true, 1000 / (150 - t2.b) > 0)
----
-- TRY catches an error raised by the expression it guards, including when that
-- expression reads more than one table.
-- duckdb: VALUES (100, 1), (100, 2)
SELECT t1.b, t2.a FROM (VALUES (150), (100)) AS t1(b), (VALUES (1), (2)) AS t2(a)
WHERE try(1000 / (150 - t1.b) > t2.a)
----
-- An expression over a relation of one row, written above the join, has that
-- relation's one value on every row.
SELECT t1.a + s * 2 FROM t t1, (SELECT sum(b) AS s FROM t)
----
-- The same with the relation of one row under a second join.
SELECT t1.a + s * 2 + t3.b FROM t t1, (SELECT sum(b) AS s FROM t), t t3
----
-- The same with the relation of one row inside a cross join of two
-- aggregations, joined on a key.
SELECT t1.a + s * 2
FROM t t1
JOIN (
  SELECT s, m FROM (SELECT sum(b) AS s FROM t), (SELECT max(a) AS m FROM t)
) ON t1.a = m
----
-- The same above a left join that the WHERE makes inner.
SELECT t1.a + s * 2
FROM t t1
LEFT JOIN (SELECT sum(b) AS s FROM t) ON t1.a < s
WHERE s > 0
----
-- The same in an aggregate's argument.
SELECT sum(t1.a * (s + 1)) FROM t t1, (SELECT max(b) AS s FROM t)
----
-- An expression over a relation of one row is computed at that relation, where
-- it runs even when the join returns no rows. 10 / s fails although no row of
-- t1 has a > 5.
-- error: division by zero
SELECT t1.a + 10 / s FROM t t1, (SELECT min(b - 10 * a) AS s FROM t) WHERE t1.a > 5
----
-- A relation of one row crossed with another relation returns one row for
-- each row of the other relation, in either order of the two.
SELECT s.c, r.a, r.b FROM (SELECT sum(b) AS c FROM t_no_stats) s CROSS JOIN t r
----
-- The same with a relation that has no statistics.
SELECT s.c, r.a, r.b
FROM (SELECT sum(b) AS c FROM t_no_stats) s
CROSS JOIN t_no_stats r
----
-- A relation of at most one row that turns out empty: the cross join has no
-- rows, so the count is 0.
SELECT count(*)
FROM (SELECT sum(b) AS c FROM t_no_stats HAVING sum(b) < 0) s
CROSS JOIN t
----
-- The same relation with its row.
SELECT count(*)
FROM (SELECT sum(b) AS c FROM t_no_stats HAVING sum(b) > 0) s
CROSS JOIN t
----
-- A join condition with a part that reads only the relation of one row.
-- duckdb: SELECT r.a, r.b
--   FROM (SELECT sum(b) AS c FROM t_no_stats) s, t r
--   WHERE list_contains(generate_series(0, CAST(s.c AS BIGINT)), r.b)
SELECT r.a, r.b
FROM (SELECT sum(b) AS c FROM t_no_stats) s, t r
WHERE contains(sequence(CAST(0 AS BIGINT), s.c), r.b)
----
-- A comparison with an expression over a scalar subquery.
SELECT a FROM t WHERE b < (SELECT max(b) FROM t_no_stats) * 2
----
-- A scalar subquery with no row is NULL on every row of the other relation.
SELECT r.a, s.x
FROM (SELECT (SELECT b FROM t_no_stats WHERE b < 0) AS x) s
CROSS JOIN t r
----
-- A scalar subquery with one row.
SELECT r.a, s.x
FROM (SELECT (SELECT b FROM t WHERE b = 150) AS x) s
CROSS JOIN t r
----
-- A scalar subquery with five rows fails, also when the other relation is
-- empty.
-- error: Expected single row of input.
SELECT s.x, r.a
FROM (SELECT (SELECT b FROM t_no_stats) AS x) s
CROSS JOIN (SELECT a FROM t_no_stats WHERE b < 0) r
----
-- A cross join with a relation of one row inside the side a LEFT JOIN pads.
SELECT t.b, x.c
FROM t
LEFT JOIN (
    SELECT s.c, r.b
    FROM (SELECT sum(b) AS c FROM t_no_stats) s
    CROSS JOIN t r
    WHERE r.b > 100) x
  ON t.b = x.b
----
-- Relations combined by cross products after join planning: the relation of
-- one row joins the pair of tables.
SELECT s.c, x.b, y.b
FROM (SELECT sum(b) AS c FROM t_no_stats) s
CROSS JOIN t x
JOIN t y ON x.a = y.a
WHERE x.b = 10 AND y.b = 40
----
-- The same with a table that has no statistics crossed in. The condition reads
-- the relation of one row and y.
SELECT count(*)
FROM (SELECT max(b) AS m FROM t) s
CROSS JOIN t_no_stats d
CROSS JOIN t x
JOIN t y ON x.a = y.a AND y.b > s.m
----
-- Two relations of one row with a condition between them, crossed with the
-- pair of tables.
SELECT s.c, q.m, x.b, y.b
FROM (SELECT sum(b) AS c FROM t_no_stats) s
CROSS JOIN t x
JOIN (
    (SELECT max(b) AS m FROM t WHERE a = 1) q
    CROSS JOIN t y)
  ON x.a = y.a AND s.c > q.m
WHERE x.b = 10 AND y.b = 40
----
-- A condition that reads the pair of tables and a table with no statistics,
-- and a cross product with a table no condition reads.
SELECT x.b, y.b, d.b
FROM t z
CROSS JOIN t x
JOIN (t_no_stats d CROSS JOIN t y) ON x.a = y.a AND d.b > x.b
WHERE z.b = 150
----
-- A left join pads the rows it does not match with NULL, which the expression
-- above it reads.
SELECT t1.a, coalesce(s, -1) * 2
FROM t t1
LEFT JOIN (SELECT max(a) AS s FROM t) ON t1.a > 1
----
-- An array built from a relation of one row stays above the join, and a value
-- computed from it moves there.
-- duckdb: SELECT t1.a, t1.a BETWEEN 1 AND s, s
--   FROM t t1, (SELECT max(a) AS s FROM t)
SELECT t1.a, contains(sequence(1, s), t1.a), cardinality(sequence(1, s))
FROM t t1, (SELECT max(a) AS s FROM t)
----
-- A self-join must enforce every equality after reordering.
WITH ids (id) AS (VALUES (1)),
     labels (id, label) AS (VALUES (1, 'a'), (1, 'b')),
     extra (id) AS (VALUES (1)),
     labeled AS (
       SELECT ids.id, labels.label
       FROM ids
       JOIN labels ON labels.id = ids.id
       LEFT JOIN extra ON extra.id = ids.id)
SELECT count(*)
FROM labeled AS x
JOIN labeled AS y ON x.id = y.id AND x.label = y.label
----
-- A join-key operand that references two relations must remain applicable
-- when the third relation joins.
SELECT m
FROM (VALUES (1, 10)) AS t(a, b)
JOIN (VALUES (1, 1, 100)) AS u(x, y, z) ON t.a = u.x
JOIN (VALUES (100, 11, 1001), (100, 99, 1002)) AS v(k, l, m)
  ON u.z = v.k AND t.b + u.y = v.l
----
-- Reordering a semi-join nested between inner joins must preserve every
-- equality and return the matching row.
-- duckdb: SELECT 1 AS s
WITH n AS (
       SELECT i AS k
       FROM UNNEST(sequence(1, 1)) AS t(i)),
     b(k) AS (VALUES (1)),
     d(k) AS (VALUES (1))
SELECT ax.k
FROM (
  SELECT a.k
  FROM n AS a
  JOIN n AS x ON a.k = x.k
  WHERE EXISTS (
    SELECT 1
    FROM b LEFT JOIN d ON b.k = d.k
    WHERE b.k = a.k)
) AS ax
JOIN n AS c ON ax.k = c.k
----
-- Two parallel equality chains connect t through u to v.
SELECT v.m
FROM (
  VALUES (1, 10)
) AS t(a, b)
JOIN (
  VALUES (1, 10), (1, 11)
) AS u(x, y) ON t.a = u.x AND t.b = u.y
JOIN (
  VALUES (1, 10, 1000), (1, 11, 1001)
) AS v(k, l, m) ON u.x = v.k AND u.y = v.l
----
-- An equality chain connects t through u to v alongside a direct t-v
-- equality.
SELECT v.m
FROM (
  VALUES (1, 10)
) AS t(a, b)
JOIN (
  VALUES (1), (9)
) AS u(x) ON t.a = u.x
JOIN (
  VALUES (1, 10, 1000), (9, 10, 1001)
) AS v(k, l, m) ON u.x = v.k AND t.b = v.l
----
-- JOIN of two ORDER BY ... LIMIT subqueries.
SELECT l.a, l.b, r.b
FROM (SELECT * FROM t ORDER BY b LIMIT 5) l JOIN (SELECT * FROM t ORDER BY b DESC LIMIT 5) r ON l.a = r.a
----
-- An inner join above a left join, on a column of the null-padded side wrapped
-- in COALESCE. The COALESCE does not reject nulls, so a row with no match on
-- the left join can still satisfy the inner join and reach the output with
-- NULLs for that side.
SELECT l.a, c.m, e.d
FROM (VALUES (1, 'x'), (2, 'y')) AS l(k, a)
LEFT JOIN (VALUES (1, 10)) AS c(k, m) ON c.k = l.k
JOIN (VALUES (1, 10, 'p'), (2, 0, 'q')) AS e(k, m, d)
  ON e.k = l.k AND e.m = coalesce(c.m, 0)
----
-- The same, with a WHERE predicate that reads both sides of the left join and
-- so can only be evaluated once both are joined.
SELECT l.a, c.m, e.d
FROM (VALUES (1, 'x'), (2, 'y')) AS l(k, a)
LEFT JOIN (VALUES (1, 10)) AS c(k, m) ON c.k = l.k
JOIN (VALUES (1, 10, 5), (2, 0, 7)) AS e(k, m, d)
  ON e.k = l.k AND e.m = coalesce(c.m, 0)
WHERE e.d < coalesce(c.m, 99)
----
-- One column equated to a column of each of two other tables. A filter on the
-- shared column must reach every leg and select the same rows either way.
SELECT t.a, t.b
FROM t
JOIN t u ON u.a = t.a
JOIN t v ON v.b = u.b AND v.b = t.b
WHERE t.b > 100
----
-- Two columns of one relation equated to columns of two different relations.
-- Neither equality implies the other, so both must be applied.
SELECT count(*)
FROM (VALUES (1), (2)) AS t(x)
JOIN (VALUES (1), (1), (2)) AS u(z) ON t.x = u.z
JOIN (VALUES (1, 1), (1, 2), (2, 2)) AS v(p, q) ON v.p = t.x AND v.q = u.z
----
-- The same, returning the equated columns rather than a count.
SELECT t.x, u.z, v.p, v.q
FROM (VALUES (1), (2)) AS t(x)
JOIN (VALUES (1), (1), (2)) AS u(z) ON t.x = u.z
JOIN (VALUES (1, 1), (1, 2), (2, 2)) AS v(p, q) ON v.p = t.x AND v.q = u.z
----
-- Two columns of one relation equated to the same column of another.
SELECT count(*) FROM t JOIN t u ON t.a = u.a AND t.b = u.a
----
-- A join above a LIMIT that equates two of the subquery's outputs keeps only
-- the subquery rows where they are equal; the subquery's own join keys still
-- decide which rows it produces.
SELECT s.a, s.x
FROM (
  SELECT v1.a, v3.a AS x
  FROM v v1
  JOIN v v2 ON v1.a = v2.b1
  JOIN v v3 ON v3.a = v2.b2
  LIMIT 10) s
JOIN v v4 ON v4.a = s.a AND v4.a = s.x
----
-- The same with ORDER BY ... LIMIT. The two rows the LIMIT keeps both have
-- a = 1 and x = 2, so the join above matches neither.
-- count 0
SELECT s.a, s.x
FROM (
  SELECT v1.a, v3.a AS x
  FROM v v1
  JOIN v v2 ON v1.a = v2.b1
  JOIN v v3 ON v3.a = v2.b2
  ORDER BY v1.a, v3.a
  LIMIT 2) s
JOIN v v4 ON v4.a = s.a AND v4.a = s.x
----
-- The same with a window function, which counts the subquery's rows before
-- the join above filters them.
SELECT s.a, s.x, s.n
FROM (
  SELECT v1.a, v3.a AS x, count(*) OVER () AS n
  FROM v v1
  JOIN v v2 ON v1.a = v2.b1
  JOIN v v3 ON v3.a = v2.b2) s
JOIN v v4 ON v4.a = s.a AND v4.a = s.x
----
-- Set operations match NULL to NULL, so a leg holding NULLs in both of the
-- columns another leg equates must still be matched.
SELECT x, x FROM (VALUES (null), (1)) AS t(x)
INTERSECT
SELECT p, q FROM (VALUES (null, null), (1, 1), (2, 3)) AS u(p, q)
----
-- The same for EXCEPT.
SELECT x, x FROM (VALUES (null), (1), (2)) AS t(x)
EXCEPT
SELECT p, q FROM (VALUES (null, null), (1, 1)) AS u(p, q)
----
-- Both of u's columns are equated to the same column of t, so a u row only
-- joins when they agree. Rows of t that join nothing are still returned.
SELECT t.a, u.x
FROM (VALUES (1), (2), (3)) AS t(a)
LEFT JOIN (VALUES (1, 1), (null, 1), (1, null), (2, 2)) AS u(x, y)
  ON u.x = t.a AND u.y = t.a
----
-- The same condition under EXISTS.
SELECT a FROM (VALUES (1), (2), (3)) AS t(a)
WHERE EXISTS (
  SELECT 1 FROM (VALUES (1, 1), (null, 1), (1, null), (2, 2)) AS u(x, y)
  WHERE u.x = t.a AND u.y = t.a)
----
-- The same condition under NOT EXISTS, where a row of t is returned only
-- when no row of u joins it.
SELECT a FROM (VALUES (1), (2), (3)) AS t(a)
WHERE NOT EXISTS (
  SELECT 1 FROM (VALUES (1, 1), (null, 1), (1, null), (2, 2)) AS u(x, y)
  WHERE u.x = t.a AND u.y = t.a)
----
-- A one-row map used as a broadcast column by multiple lookups.
-- duckdb: SELECT a, 10000 + a, 10001 + a FROM t
WITH lookup(keys, map_values) AS (
  VALUES (
    sequence(1, 10000),
    sequence(10001, 20000)
  )
)
SELECT a, map(keys, map_values)[a], map(keys, map_values)[a + 1]
FROM t CROSS JOIN lookup
----
-- Grouping a full outer join by the coalesce of its key pair.
SELECT coalesce(o.a, r.a) AS k, count(*)
FROM t o
FULL OUTER JOIN t r ON o.a = r.a AND r.b > 140
GROUP BY 1
----
-- The same grouping over a full join of two grouped inputs with NULL keys.
SELECT coalesce(l.k, r.k) AS k, count(*)
FROM (SELECT nullif(a, 3) AS k FROM t GROUP BY 1) l
FULL OUTER JOIN (SELECT nullif(a, 1) AS k FROM t GROUP BY 1) r ON l.k = r.k
GROUP BY 1
----
-- Join the coalesced key from a full join that has an additional key.
SELECT coalesce(t1.a, t2.a) AS k
FROM t t1
FULL OUTER JOIN t t2 ON t1.a = t2.a AND t1.b = t2.b
JOIN t t3 ON coalesce(t1.a, t2.a) = t3.a
ORDER BY 1
----
-- A right join grouped by its preserved right key.
SELECT preserved.a, count(*)
FROM t_large matching
RIGHT JOIN t preserved ON matching.k = preserved.a
GROUP BY preserved.a
----
-- Same, with a one-row preserved side.
SELECT preserved.k, count(*)
FROM t matching
RIGHT JOIN (SELECT 1 AS k LIMIT 1) preserved ON matching.a = preserved.k
GROUP BY preserved.k
----
-- A right join feeding a left join on its preserved right key. The second
-- join condition also reads the first join's null-supplying side.
SELECT preserved.a, count(parent.a)
FROM t_large matching
RIGHT JOIN t preserved ON matching.k = preserved.a
LEFT JOIN t parent
  ON preserved.a = parent.a
  AND (matching.k IS NULL OR matching.v < parent.b)
GROUP BY preserved.a
----
-- EXISTS grouped by its correlated outer key.
SELECT outer_table.a, count(*)
FROM t outer_table
WHERE EXISTS (
  SELECT 1 FROM t_large inner_table
  WHERE inner_table.k = outer_table.a)
GROUP BY outer_table.a
----
-- NOT EXISTS grouped by its correlated outer key.
SELECT outer_table.a, count(*)
FROM t outer_table
WHERE NOT EXISTS (
  SELECT 1 FROM t_large inner_table
  WHERE inner_table.k = outer_table.a)
GROUP BY outer_table.a
----
-- NOT IN grouped by its left-hand key.
SELECT outer_table.a, count(*)
FROM t outer_table
WHERE outer_table.a NOT IN (SELECT k FROM t_large)
GROUP BY outer_table.a
----
-- A semi-project mark remains available beside expressions computed on a
-- one-row relation below the join.
SELECT t.a + abs(u.b), t.a IN (SELECT k FROM t_large)
FROM t CROSS JOIN (SELECT sum(b) AS b FROM t) u
----
-- The same outputs remain available to an aggregation.
SELECT sum(t.a + abs(u.b)), count_if(t.a IN (SELECT k FROM t_large))
FROM t CROSS JOIN (SELECT sum(b) AS b FROM t) u
----
-- A right join with an empty null-supplying side emits every preserved row,
-- padded with nulls, before the aggregation.
SELECT preserved.a, missing.y, count(*)
FROM (
  SELECT *
  FROM (VALUES (1, 10)) AS empty_side(x, y)
  WHERE false
) missing
RIGHT JOIN (VALUES (1), (2)) AS preserved(a)
  ON missing.x = preserved.a
GROUP BY 1, 2
----
-- An inner join against constant rows that include NULL returns the rows
-- matching the non-null values.
SELECT t.a, t.b FROM t JOIN (VALUES (1), (3), (NULL)) AS v(k) ON t.a = v.k
----
-- Only NULL keys: nothing matches.
-- count 0
SELECT t.a FROM t JOIN (VALUES (CAST(NULL AS BIGINT)), (CAST(NULL AS BIGINT))) AS v(k) ON t.a = v.k
----
-- Keys that pair two left columns with one right column, in a left join. Every
-- left row stays: (1, 1) matches both rows with k = 1, (2, 2) matches one, and
-- (1, 2), (NULL, NULL) and (3, NULL) match none.
SELECT l.x, l.y, r.k, r.v
FROM (VALUES (1, 1), (1, 2), (2, 2), (NULL, NULL), (3, NULL)) AS l(x, y)
LEFT JOIN (VALUES (1, 'a'), (1, 'b'), (2, 'c'), (NULL, 'd')) AS r(k, v)
  ON l.x = r.k AND l.y = r.k
----
-- The same keys in a right join with the sides swapped.
SELECT l.k, l.v, r.x, r.y
FROM (VALUES (1, 'a'), (1, 'b'), (2, 'c'), (NULL, 'd')) AS l(k, v)
RIGHT JOIN (VALUES (1, 1), (1, 2), (2, 2), (NULL, NULL), (3, NULL)) AS r(x, y)
  ON l.k = r.x AND l.k = r.y
----
-- The same keys in a full join: unmatched rows of both sides stay.
SELECT l.x, l.y, r.k, r.v
FROM (VALUES (1, 1), (1, 2), (2, 2), (NULL, NULL), (3, NULL)) AS l(x, y)
FULL JOIN (VALUES (1, 'a'), (1, 'b'), (2, 'c'), (NULL, 'd'), (4, 'e')) AS r(k, v)
  ON l.x = r.k AND l.y = r.k
----
-- Keys that pair one left column with two right columns, in a full join, with
-- a right row that repeats.
SELECT l.x, r.k, r.j
FROM (VALUES (1), (2), (3), (NULL)) AS l(x)
FULL JOIN (VALUES (1, 1), (1, 2), (2, 2), (2, 2), (NULL, NULL)) AS r(k, j)
  ON l.x = r.k AND l.x = r.j
----
-- A filter whose parts each read one input, on keys that match many rows on
-- both sides. The inputs may compute their parts below the join.
SELECT count(*)
FROM t_large l
JOIN t_large r ON l.k = r.k AND l.v % 7 > r.v % 5
----
-- The same filter on a left join keeps the left rows it rejects.
SELECT count(*), count(r.v)
FROM t_large l
LEFT JOIN t_large r ON l.k = r.k AND l.v % 7 > r.v % 5
----
-- The same filter in a semi join.
SELECT count(*)
FROM t_large l
WHERE EXISTS (
  SELECT 1
  FROM t_large r
  WHERE r.k = l.k AND l.v % 7 > r.v % 5)
----
-- The same filter in an anti join.
SELECT count(*)
FROM t_large l
WHERE NOT EXISTS (
  SELECT 1
  FROM t_large r
  WHERE r.k = l.k AND l.v % 7 > r.v % 5)
----
-- An equality between expressions over both inputs joins them.
SELECT t.a, u.a
FROM t, t AS u
WHERE t.a + 1 = u.a + 1
----
-- Non-deterministic filters that are always true keep every joined row.
-- duckdb: SELECT t.a, u.a FROM t, t AS u WHERE t.a + 1 = u.a + 1
SELECT x.a, y.a
FROM (SELECT a FROM t WHERE rand() < 2.0) x,
  (SELECT a FROM t WHERE rand() < 3.0) y
WHERE x.a + 1 = y.a + 1 AND rand() < CAST(x.a + y.a AS DOUBLE) + 4.0
----
-- Joins over a mix of table scans and VALUES.
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.c
FROM t x
JOIN t y ON x.a = y.a
WHERE x.a < 3 AND y.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.c
FROM t x
JOIN v y ON x.a = y.a
WHERE x.a < 3 AND y.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.c
FROM v x
JOIN t y ON x.a = y.a
WHERE x.a < 3 AND y.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.c
FROM v x
JOIN v y ON x.a = y.a
WHERE x.a < 3 AND y.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.b, z.c
FROM t x
JOIN (v y
  JOIN t z ON y.a = z.a
) ON x.a = y.a
WHERE x.a < 3 AND y.a < 3 AND z.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.b, z.c
FROM v x
JOIN (t y
  JOIN v z ON y.a = z.a
) ON x.a = y.a
WHERE x.a < 3 AND y.a < 3 AND z.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.b, z.b, w.c
FROM t x
JOIN (v y
  JOIN (t z
    JOIN v w ON z.a = w.a
  ) ON y.a = z.a
) ON x.a = y.a
WHERE x.a < 3 AND y.a < 3 AND z.a < 3 AND w.a > 1
----
WITH v(a, b, c) AS (VALUES (1, 10, 1.5), (2, 20, 2.5), (3, 30, 3.5))
SELECT x.b, x.a, y.b, z.b, w.c
FROM v x
JOIN (t y
  JOIN (v z
    JOIN t w ON z.a = w.a
  ) ON y.a = z.a
) ON x.a = y.a
WHERE x.a < 3 AND y.a < 3 AND z.a < 3 AND w.a > 1

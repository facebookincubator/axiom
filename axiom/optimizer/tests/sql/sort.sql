-- setup_file: common_setup.sql
-- setup
CREATE TABLE u AS
SELECT
  a AS k,
  b AS x,
  CAST(ROW(CAST(b AS VARCHAR), CAST(c AS VARCHAR)) AS ROW(f VARCHAR, g VARCHAR)) AS r
FROM t
-- end_setup

-- A constant ordering key does not affect the rows or their multiplicity.
SELECT count(*)
FROM (SELECT b FROM t ORDER BY length('xx'))
----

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
-- ORDER BY queries.

-- ORDER BY an expression that is not in the select list.
-- ordered
SELECT * FROM t ORDER BY b + c DESC
----
-- ORDER BY an expression, descending on one key and ascending on another.
-- ordered
SELECT * FROM t ORDER BY a * -1 DESC, b + c ASC
----
-- ORDER BY a qualified key naming one side of a join, where both sides
-- contribute a column of that name.
-- ordered
SELECT y.v AS v
FROM (VALUES (1, 10), (2, 5)) x(k, v)
JOIN (VALUES (1, 200), (2, 300)) y(k, v) ON x.k = y.k
ORDER BY x.v DESC
----
-- ORDER BY a lambda parameter whose name an output column also uses. The
-- parameter shadows the output column inside the lambda body.
-- ordered
SELECT -a AS s
FROM (VALUES (1), (2)) t(a)
ORDER BY filter(array[a], s -> s > -2)
----
-- ORDER BY an output alias that shadows an input column of the same name. The
-- alias wins.
-- ordered
SELECT -a AS a FROM (VALUES (1), (2)) t(a) ORDER BY a
----
-- ORDER BY a qualified key whose column name an output column also uses. The
-- key names the input column, not the output one.
-- ordered
SELECT v.b AS a
FROM (VALUES (1, 10), (2, 20)) u(k, a)
JOIN (VALUES (1, 200), (2, 100)) v(k, b) ON u.k = v.k
ORDER BY u.a DESC
----
-- An enclosing query reads back an output column whose name a sort key over a
-- different expression also uses.
SELECT a FROM (
  SELECT v.a AS a
  FROM (VALUES (1, 10), (2, 5)) u(k, a)
  JOIN (VALUES (1, 200), (2, 300)) v(k, a) ON u.k = v.k
  ORDER BY u.a DESC
)
----
-- SELECT DISTINCT ordered by a qualified key.
-- ordered
SELECT DISTINCT t.a FROM t ORDER BY t.a DESC
----
-- SELECT DISTINCT ordered by a qualified key naming one side of a join, where
-- both sides contribute a column of that name.
-- ordered
SELECT DISTINCT x.v AS xv, y.v AS yv
FROM (VALUES (1, 10), (2, 5), (1, 10)) x(k, v)
JOIN (VALUES (1, 200), (2, 300)) y(k, v) ON x.k = y.k
ORDER BY y.v DESC
----
-- SELECT DISTINCT with GROUP BY, ordered by a qualified key.
-- ordered
SELECT DISTINCT t.a, count(1) FROM t GROUP BY t.a ORDER BY t.a DESC
----
-- An ORDER BY key from the empty side of an outer join is NULL on every row.
-- ordered
SELECT t.b, v.x
FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
ORDER BY v.x, t.b
----
-- The same, with a LIMIT.
-- ordered
SELECT t.b, v.x
FROM t
LEFT JOIN (SELECT a AS x FROM t WHERE false) AS v ON t.a = v.x
ORDER BY v.x, t.b
LIMIT 3
----
-- Values computed from a ROW below a sort: a fixed-width value, a field, and a
-- value that can be wider than the field.
-- ordered
SELECT k, a, b, c
FROM (
  SELECT k, x, length(r.f) AS a, r.f AS b, concat(r.f, r.g) AS c
  FROM u
)
ORDER BY x

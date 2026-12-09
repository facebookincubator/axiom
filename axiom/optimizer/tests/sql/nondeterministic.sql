-- setup_file: common_setup.sql

-- A reused non-deterministic binding yields equal values at both references.
SELECT x = y
FROM (SELECT u AS x, u AS y FROM (SELECT cast(uuid() AS varchar) AS u FROM t))
----
-- A reused complex-typed non-deterministic source read through subfields; the
-- two references never diverge.
-- count 0
SELECT x
FROM (SELECT s[1] AS x, s[1] AS y FROM (SELECT shuffle(sequence(1, 5)) AS s FROM t))
WHERE x <> y
----
-- A non-deterministic source reused across a filter and a projection observes
-- the same single draw: a value that passed the r > 0.5 filter is never <= 0.5
-- in the projection.
-- count 0
SELECT o
FROM (SELECT r AS o FROM (SELECT random() AS r FROM t) WHERE r > 0.5)
WHERE o <= 0.5
----
-- A reused complex source read once as a whole value and once via a subfield.
-- count 0
SELECT x
FROM (SELECT s AS x, s[1] AS y FROM (SELECT shuffle(sequence(1, 5)) AS s FROM t))
WHERE x[1] <> y
----
-- A reused lambda result.
-- count 0
SELECT x
FROM (
  SELECT v AS x, v AS y
  FROM (SELECT transform(sequence(1, 3), e -> e + cast(random() * 1000000 AS bigint)) AS v FROM t))
WHERE x <> y
----
-- Reuse of a name bound to a struct field read out of a non-deterministic
-- source.
-- count 0
SELECT x
FROM (
  SELECT s AS x, s AS y
  FROM (SELECT shuffle(array[cast(row(a, a) AS row(f1 bigint, f2 bigint))])[1].f1 AS s FROM t))
WHERE x <> y
----
-- Nested non-deterministic subscript over a non-deterministic call.
-- count 0
SELECT x
FROM (SELECT s[1] AS x, s[1] AS y FROM (SELECT shuffle(array[sequence(1, 5)])[1] AS s FROM t))
WHERE x <> y
----
-- Reading two subfields of a struct with a non-deterministic field returns the
-- deterministic subfield and an in-range draw.
-- count 0
SELECT p
FROM (
  SELECT n.x AS p, n.y AS q, a
  FROM (SELECT cast(row(a, random()) AS row(x bigint, y double)) AS n, a FROM t))
WHERE p <> a OR q < 0 OR q >= 1
----
-- An aliased non-deterministic subscript index reads a valid array element.
-- count 0
SELECT u
FROM (
  SELECT s[i] AS u
  FROM (SELECT array[10, 20, 30, 40, 50] AS s, cast(random() * 3 AS integer) + 1 AS i FROM t))
WHERE u NOT IN (10, 20, 30, 40, 50)
----
-- A non-deterministic call is evaluated per row, not folded to a constant: the
-- 15 rows produce 15 distinct draws.
SELECT count(DISTINCT cast(uuid() AS varchar)) FROM t
----
-- Two independent draws differ.
SELECT uuid() = uuid() FROM t
----
-- A non-deterministic source used once in a filter that never passes.
-- count 0
SELECT a FROM t WHERE random() >= 2.0
----
-- A non-deterministic source referenced once is evaluated per row: distinct
-- draws in every row.
SELECT count(DISTINCT r) FROM (SELECT random() AS r FROM t)
----
-- Per-row evaluation survives a single rename.
SELECT count(DISTINCT x) FROM (SELECT r AS x FROM (SELECT random() AS r FROM t))
----
-- Per-row evaluation survives a rename chain across nested projections.
SELECT count(DISTINCT z) FROM (SELECT y AS z FROM (SELECT x AS y FROM (SELECT random() AS x FROM t)))
----
-- A complex source read by a single subfield yields an element of the source.
-- duckdb: SELECT true FROM t
SELECT x BETWEEN 1 AND 5
FROM (SELECT s[1] AS x FROM (SELECT shuffle(sequence(1, 5)) AS s FROM t))
----
-- A deterministic complex value reused via subfield.
-- duckdb: SELECT 1, 1 FROM t
SELECT s[1] AS x, s[1] AS y FROM (SELECT sequence(1, 5) AS s FROM t)
----
-- A non-deterministic predicate on a join key. `a` is at least 1 and
-- `-1 * random()` is at most 0, so every row passes and the answer is the plain
-- self-join count, which makes the query comparable despite `random()`.
SELECT count(*) FROM t t1 JOIN t t2 ON t1.a = t2.a WHERE t1.a > -1 * random()
----
-- A non-deterministic join condition that reads no columns filters only the
-- join it is written on. The inner join is the null-supplying side of a LEFT
-- JOIN whose keys match each preserved row at most once, so the LEFT JOIN
-- returns each of the 15 rows of t exactly once.
SELECT count(*)
FROM t JOIN (VALUES (1), (2), (3)) w(x) ON a = x
LEFT JOIN (
  (VALUES (1), (2), (3)) u(y)
  JOIN (VALUES (1), (2), (3)) v(z) ON y = z AND random() < 0.5
) ON a = y
----
-- A LEFT JOIN to one constant row with a non-deterministic condition matches or
-- null-extends the whole row: its two columns are never NULL apart.
-- count 0
SELECT a
FROM t
LEFT JOIN (VALUES (1, 2)) u(x, y) ON random() < 0.5
WHERE (x IS NULL) <> (y IS NULL)
----
-- A simple CASE evaluates its operand once per row: random(3) is 0, 1 or 2, so
-- a CASE that lists all three values never returns NULL.
-- count 0
SELECT c
FROM (
  SELECT
    CASE random(3)
      WHEN 0 THEN 'a'
      WHEN 1 THEN 'b'
      WHEN 2 THEN 'c'
    END AS c
  FROM unnest(sequence(1, 1000)) AS u(x)
)
WHERE c IS NULL

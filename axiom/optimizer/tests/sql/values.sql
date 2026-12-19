-- Rows with compatible types coerced to common supertype.
-- duckdb: VALUES (1::bigint), (2::bigint)
SELECT * FROM (VALUES ROW(1), ROW(CAST(2 AS bigint))) AS t(x)
----
-- Rows with complex types requiring mixed-direction coercion per child.
-- duckdb: VALUES (MAP {1::bigint: 1.0}), (MAP {2::bigint: 2.0})
SELECT * FROM (VALUES
  ROW(MAP(ARRAY[1], ARRAY[1.0])),
  ROW(MAP(ARRAY[CAST(2 AS bigint)], ARRAY[CAST(2.0 AS real)])),
) AS t(x)
----
-- Rows mixing a constant, a lambda call, and a non-deterministic
-- expression, with the first column coerced across rows.
-- duckdb: VALUES (1.0, 25::bigint, true), (2.5, 4::bigint, true)
SELECT * FROM (VALUES
  (1, element_at(transform(sequence(1, 5), x -> x * x), 5), random() BETWEEN 0 AND 1),
  (2.5, element_at(transform(sequence(1, 3), x -> x + 1), 3), random() >= 0),
)
----
-- A cell fails the query only when it is read.
-- count 0
SELECT * FROM (VALUES (1/0)) AS t(x) WHERE false
----
-- count 0
SELECT *
FROM (VALUES (MAP(ARRAY[CAST(NULL AS VARCHAR)], ARRAY[1]))) AS t(m)
WHERE false
----
SELECT count(*) FROM (VALUES (1/0), (2)) AS t(x)
----
SELECT a FROM (VALUES (1, 1/0), (2, 3)) AS t(a, b)
----
SELECT *
FROM (VALUES (1, 1/0), (2, 3), (3, 5/0), (4, 4)) AS t(a, b)
WHERE a % 2 = 0
----
SELECT b, c FROM (VALUES (1, 1/0, 2/0), (2, 3, 4)) AS t(a, b, c) WHERE a = 2
----
-- error: division by zero
SELECT * FROM (VALUES (1/0)) AS t(x)
----
-- error: division by zero
SELECT * FROM (VALUES (1, 1/0), (2, 3)) AS t(a, b)
----
-- error: map key cannot be null
SELECT * FROM (VALUES (MAP(ARRAY[CAST(NULL AS VARCHAR)], ARRAY[1]))) AS t(m)
----
-- Empty array literals of different types stay distinct.
-- duckdb: SELECT 'array(array(real))', 'array(map(integer, varchar))'
SELECT
  typeof(CAST(ARRAY[] AS ARRAY(ARRAY(REAL)))),
  typeof(CAST(ARRAY[] AS ARRAY(MAP(INTEGER, VARCHAR))))

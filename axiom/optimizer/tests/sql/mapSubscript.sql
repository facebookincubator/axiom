-- setup_file: common_setup.sql

-- Lookups into maps the query builds.

-- A key found among literal keys reads its value.
-- duckdb: SELECT b FROM t
SELECT map(ARRAY[1, 2], ARRAY[a, b])[2] FROM t
----
-- A key missing from literal keys reads as NULL.
-- duckdb: SELECT NULL::BIGINT FROM t
SELECT map(ARRAY[1, 2], ARRAY[a, b])[3] FROM t
----
-- An entry map_remove_null_values removes reads as NULL, as its value did.
-- duckdb: SELECT CASE WHEN a = 1 THEN NULL ELSE b END FROM t
SELECT map_remove_null_values(map(ARRAY[1], ARRAY[if(a = 1, NULL, b)]))[1]
FROM t
----
-- The same over a map whose keys are not literals.
-- duckdb: SELECT CASE WHEN a = 1 THEN NULL ELSE b END FROM t
SELECT map_remove_null_values(map(ARRAY[a], ARRAY[if(a = 1, NULL, b)]))[a]
FROM t
----
-- Duplicate literal keys fail, as map() does.
-- error: Duplicate map keys (1) are not allowed
SELECT map(ARRAY[1, 1], ARRAY[a, b])[1] FROM t
----
-- Duplicate literal keys fail only on rows the lookup runs on.
-- count 0
SELECT map(ARRAY[1, 1], ARRAY[a, b])[1] FROM t WHERE a < 0
----
-- A lookup into a map built from NULL keys is NULL.
-- duckdb: SELECT NULL::BIGINT FROM t
SELECT map(CAST(NULL AS ARRAY(INTEGER)), ARRAY[a])[1] FROM t
----
-- Keys and values of different lengths fail, as map() does.
-- error: Key and value arrays must be the same length
SELECT map(ARRAY[1, 2], ARRAY[a])[1] FROM t
----
-- A NULL key fails, as map() does.
-- error: map key cannot be null
SELECT map(ARRAY[1, NULL], ARRAY[a, b])[1] FROM t
----
-- A NULL key reads as NULL.
-- duckdb: SELECT NULL::BIGINT FROM t
SELECT map(ARRAY[1, 2], ARRAY[a, b])[NULL] FROM t
----
-- A map whose values are not an ARRAY[...] expression.
-- duckdb: SELECT a + 1 FROM t
SELECT map(ARRAY[1, 2], sequence(a, a + 1))[2] FROM t
----
-- A NULL among the values takes the values' type.
-- duckdb: SELECT NULL::BIGINT FROM t
SELECT map(ARRAY[1, 2], ARRAY[NULL, a])[1] FROM t
----
-- Duplicate VARCHAR keys fail with the key as map() prints it.
-- error: Duplicate map keys (x) are not allowed
SELECT map(ARRAY['x', 'x'], ARRAY[a, b])['x'] FROM t
----
-- element_at reads a map's value the same way.
-- duckdb: SELECT b FROM t
SELECT element_at(map(ARRAY[1, 2], ARRAY[a, b]), 2) FROM t
----
-- The same through map_remove_null_values.
-- duckdb: SELECT CASE WHEN a = 1 THEN NULL ELSE b END FROM t
SELECT element_at(
  map_remove_null_values(map(ARRAY[a], ARRAY[if(a = 1, NULL, b)])), a)
FROM t

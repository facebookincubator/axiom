-- setup
CREATE TABLE t (a BIGINT, b BIGINT)
----
INSERT INTO t VALUES (1, 10), (1, 20), (2, 2), (2, 20), (3, 30)
----
INSERT INTO t VALUES (5, 50), (10, 1), (20, 2), (NULL, 10)
----
CREATE TABLE u (k1 BIGINT, k2 BIGINT, c BIGINT) WITH (lookup_keys = ARRAY['k1', 'k2'])
----
INSERT INTO u VALUES (1, 10, 100), (2, 20, 200), (4, 40, 400), (5, 51, -50), (NULL, 10, 400)
----
INSERT INTO u VALUES (1, 20, -1), (2, 30, 2), (5, 50, -5), (20, 20, 2000)
----
CREATE TABLE w (b BIGINT, a BIGINT) WITH (lookup_keys = ARRAY['a'])
----
INSERT INTO w VALUES (100, 1), (200, 2), (300, 2), (400, NULL)
----
CREATE TABLE v (x BIGINT)
----
INSERT INTO v VALUES (10), (20), (20)
-- end_setup

-- u and w can be read only by key, so every join to them is an index lookup
-- join. u's index is (k1, k2). Keys 1, 2 and 5 each have two rows, in different
-- batches, so one probe row can match twice. Its NULL key matches nothing. w's
-- key is its second column, and t has a column of the same name. t has
-- repeated keys, a NULL key, and keys with no match.

-- A lookup on a prefix of the index, returning one row per batch.
-- session: execution.preferred_output_batch_rows = 1
SELECT * FROM t JOIN u ON t.a = u.k1
----
-- The query reads no lookup column.
SELECT t.a FROM t JOIN u ON t.a = u.k1
----
-- The lookup table on the left of the join.
SELECT * FROM u JOIN t ON u.k1 = t.a
----
-- Probe rows with no match or a NULL key are padded.
-- session: execution.preferred_output_batch_rows = 1
SELECT * FROM t LEFT JOIN u ON t.a = u.k1
----
-- A lookup on the whole index.
SELECT * FROM t JOIN u ON t.a = u.k1 AND t.b = u.k2
----
-- Keys listed in the opposite order from the index, pairing t.a with k2.
SELECT * FROM t JOIN u ON t.a = u.k2 AND t.b = u.k1
----
-- A key that is not the lookup table's first column.
SELECT * FROM t JOIN w ON t.a = w.a
----
-- A join filter on a lookup column the query selects, then on one it does not.
SELECT * FROM t JOIN u ON t.a = u.k1 AND t.b < u.c
----
SELECT t.a FROM t JOIN u ON t.a = u.k1 AND t.b < u.c
----
-- Two equalities on the same lookup key. In the left join, a probe row whose
-- matches all fail the second one is padded once, across result batches.
SELECT * FROM t JOIN u ON t.a = u.k1 AND t.b = u.k1
----
-- session: execution.preferred_output_batch_rows = 1
SELECT * FROM t LEFT JOIN u ON t.a = u.k1 AND t.b = u.k1
----
-- A filter equating two lookup keys.
SELECT * FROM t JOIN u ON t.a = u.k1 WHERE u.k1 = u.k2
----
-- A filter on a non-key lookup column. In the left join, a probe row whose
-- matches all fail it is padded once.
SELECT * FROM t JOIN u ON t.a = u.k1 WHERE u.c > 0
----
SELECT * FROM t LEFT JOIN u ON t.a = u.k1 AND u.c > 0
----
-- A filter on a lookup column the query does not select.
SELECT t.a, u.k2 FROM t JOIN u ON t.a = u.k1 WHERE u.c > 0
----
-- A filter on the probe side.
SELECT * FROM t JOIN u ON t.a = u.k1 WHERE t.a = 5
----
-- A filter on a lookup key.
SELECT * FROM u JOIN t ON u.k1 = t.a WHERE u.k1 > 1
----
-- A filter in a probe subquery.
SELECT *
FROM (SELECT * FROM t WHERE a > 1) t
LEFT JOIN u ON t.a = u.k1 AND t.a = u.c
----
SELECT * FROM u JOIN (SELECT * FROM t WHERE a > 1) t ON u.k1 = t.a
----
-- The lookup's output feeds a hash join.
SELECT * FROM (t JOIN u ON t.a = u.k1) JOIN v ON t.b = v.x

-- setup_file: common_setup.sql

-- Tests for UNION ALL when a filter eliminates all but one leg.
-- Each test uses a CTE with a specific shape, wraps it in UNION ALL with a
-- constant boolean column, and applies an outer WHERE that eliminates one leg.
-- The tests verify that the query returns the remaining leg's rows in the
-- right columns.

-- Outer join — LEFT JOIN produces nullable columns.
WITH t AS (
    SELECT a.x, b.y
    FROM (VALUES (1), (2)) a (x)
    LEFT JOIN (VALUES (1, 10)) b (x, y) ON a.x = b.x
)
SELECT x, y FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Filter only (no computed columns).
WITH t AS (
    SELECT x FROM (VALUES (1), (2), (3)) v (x) WHERE x > 1
)
SELECT x FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Aggregation with simple grouping key.
WITH t AS (
    SELECT x, count(*) cnt
    FROM (VALUES (1), (1), (2)) v (x)
    GROUP BY 1
)
SELECT x, cnt FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Aggregation with computed grouping key.
WITH t AS (
    SELECT upper(x) a
    FROM (VALUES ('cat1'), ('cat2')) v (x)
    GROUP BY 1
)
SELECT a FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Aggregation with multiple grouping keys and aggregates.
WITH t AS (
    SELECT x, y, sum(z) total, count(*) cnt
    FROM (VALUES (1, 'a', 10), (1, 'a', 20), (2, 'b', 30)) v (x, y, z)
    GROUP BY 1, 2
)
SELECT x, y, total, cnt FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Aggregation with HAVING.
WITH t AS (
    SELECT x, count(*) cnt
    FROM (VALUES (1), (1), (2)) v (x)
    GROUP BY 1
    HAVING count(*) > 1
)
SELECT x, cnt FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Window function (row_number).
WITH t AS (
    SELECT x, row_number() OVER (ORDER BY x) rn
    FROM (VALUES (1), (2), (3)) v (x)
)
SELECT x, rn FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Window function (rank with partition).
WITH t AS (
    SELECT x, y, rank() OVER (PARTITION BY x ORDER BY y) rnk
    FROM (VALUES (1, 10), (1, 20), (2, 30)) v (x, y)
)
SELECT x, y, rnk FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Window function with running sum.
WITH t AS (
    SELECT x, y, sum(y) OVER (PARTITION BY x ORDER BY y) running_sum
    FROM (VALUES (1, 10), (1, 20), (2, 30)) v (x, y)
)
SELECT x, y, running_sum FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Outer join + aggregation.
WITH t AS (
    SELECT a.x, count(b.y) cnt
    FROM (VALUES (1), (2)) a (x)
    LEFT JOIN (VALUES (1, 10), (1, 20)) b (x, y) ON a.x = b.x
    GROUP BY 1
)
SELECT x, cnt FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Aggregation + window.
WITH t AS (
    SELECT x, cnt, row_number() OVER (ORDER BY cnt DESC, x) rn
    FROM (
        SELECT x, count(*) cnt
        FROM (VALUES (1), (1), (2), (3)) v (x)
        GROUP BY 1
    )
)
SELECT x, cnt, rn FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Outer join + aggregation + window.
WITH t AS (
    SELECT x, cnt, row_number() OVER (ORDER BY cnt DESC) rn
    FROM (
        SELECT a.x, count(b.y) cnt
        FROM (VALUES (1), (2)) a (x)
        LEFT JOIN (VALUES (1, 10), (1, 20)) b (x, y) ON a.x = b.x
        GROUP BY 1
    )
)
SELECT x, cnt, rn FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Dependent window functions: rank() orders by rn, the output of
-- row_number().
WITH t AS (
    SELECT x, rn, rank() OVER (ORDER BY rn) rnk
    FROM (
        SELECT x, row_number() OVER (ORDER BY x) rn
        FROM (VALUES (1), (2), (3)) v (x)
    )
)
SELECT x, rn, rnk FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
----
-- Order by on surviving child.
WITH t AS (
    SELECT x FROM (VALUES (3), (1), (2)) v (x)
)
SELECT x FROM (
    SELECT *, FALSE f FROM t
    UNION ALL
    SELECT *, TRUE f FROM t
) WHERE f = FALSE
ORDER BY x
----
-- A filter that keeps both legs.
WITH t AS (
    SELECT upper(x) a
    FROM (VALUES ('cat1'), ('cat2')) v (x)
    GROUP BY 1
)
SELECT a FROM (
    SELECT *, 1 f FROM t
    UNION ALL
    SELECT *, 2 f FROM t
) WHERE f IN (1, 2)

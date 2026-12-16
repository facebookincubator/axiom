-- setup_file: common_setup.sql

-- approx_percentile calls over the same values in one aggregation. Groups are
-- small enough for exact percentiles, and each percentile falls where DuckDB's
-- quantile_disc picks the same value.

-- Each call returns its own percentile.
-- duckdb: SELECT a, quantile_disc(b, 0.0), quantile_disc(b, 0.25), quantile_disc(b, 0.5), quantile_disc(b, 0.75), quantile_disc(b, 1.0) FROM t GROUP BY a
SELECT a,
  approx_percentile(b, 0.0),
  approx_percentile(b, 0.25),
  approx_percentile(b, 0.5),
  approx_percentile(b, 0.75),
  approx_percentile(b, 1.0)
FROM t
GROUP BY a
----
-- A repeated percentile returns the same value.
-- duckdb: SELECT a, quantile_disc(b, 0.5), quantile_disc(b, 1.0), quantile_disc(b, 0.5) + 1 FROM t GROUP BY a
SELECT a,
  approx_percentile(b, 0.5),
  approx_percentile(b, 1.0),
  approx_percentile(b, 0.5) + 1
FROM t
GROUP BY a
----
-- Calls over different columns return each column's percentiles.
-- duckdb: SELECT a, quantile_disc(b, 0.5), quantile_disc(c, 0.5), quantile_disc(b, 1.0), quantile_disc(c, 1.0) FROM t GROUP BY a
SELECT a,
  approx_percentile(b, 0.5),
  approx_percentile(c, 0.5),
  approx_percentile(b, 1.0),
  approx_percentile(c, 1.0)
FROM t
GROUP BY a
----
-- A group of only NULL values gives NULL percentiles.
-- duckdb: SELECT a, quantile_disc(CASE WHEN a = 1 THEN NULL ELSE b END, 0.5), quantile_disc(CASE WHEN a = 1 THEN NULL ELSE b END, 1.0) FROM t GROUP BY a
SELECT a,
  approx_percentile(if(a = 1, NULL, b), 0.5),
  approx_percentile(if(a = 1, NULL, b), 1.0)
FROM t
GROUP BY a
----
-- A global aggregate over no rows gives NULL percentiles.
-- duckdb: SELECT CAST(NULL AS BIGINT), CAST(NULL AS BIGINT)
SELECT approx_percentile(b, 0.5), approx_percentile(b, 1.0)
FROM t
WHERE a < 0
----
-- Each call reads only the rows its FILTER passes.
-- duckdb: SELECT a, quantile_disc(b, 0.0) FILTER (WHERE b > 50), quantile_disc(b, 1.0) FILTER (WHERE b > 50), quantile_disc(b, 0.0) FILTER (WHERE b < 100) FROM t GROUP BY a
SELECT a,
  approx_percentile(b, 0.0) FILTER (WHERE b > 50),
  approx_percentile(b, 1.0) FILTER (WHERE b > 50),
  approx_percentile(b, 0.0) FILTER (WHERE b < 100)
FROM t
GROUP BY a
----
-- Weighted calls count each value as many times as its weight.
-- duckdb: SELECT a, quantile_disc(b, 0.2), quantile_disc(b, 0.6), quantile_disc(b, 0.9) FROM (SELECT a, b, unnest(range(b // 10 % 2 * 3 + 1)) FROM t) GROUP BY a
SELECT a,
  approx_percentile(b, b / 10 % 2 * 3 + 1, 0.2),
  approx_percentile(b, b / 10 % 2 * 3 + 1, 0.6),
  approx_percentile(b, b / 10 % 2 * 3 + 1, 0.9)
FROM t
GROUP BY a
----
-- Calls with an accuracy return their percentiles.
-- duckdb: SELECT a, quantile_disc(b, 0.5), quantile_disc(b, 1.0) FROM t GROUP BY a
SELECT a, approx_percentile(b, 0.5, 0.01), approx_percentile(b, 1.0, 0.01)
FROM t
GROUP BY a
----
-- A call with an accuracy and a weighted call return their own percentiles,
-- even where the accuracy equals the other call's percentile.
-- duckdb: SELECT a, quantile_disc(b, 0.5), quantile_disc(b, 0.01) FROM t GROUP BY a
SELECT a, approx_percentile(b, 0.5, 0.01), approx_percentile(b, 3, 0.01)
FROM t
GROUP BY a

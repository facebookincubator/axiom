-- setup_file: common_setup.sql

SELECT day(DATE '2026-07-14' + INTERVAL '1' DAY * n) FROM (VALUES (1), (2)) _(n)
----
-- AT TIME ZONE rejects a DATE value.
-- error: AT TIME ZONE value must be TIMESTAMP, TIMESTAMP WITH TIME ZONE or TIME WITH TIME ZONE, but got: DATE
SELECT CAST('2024-01-01' AS DATE) AT TIME ZONE 'UTC'
----
-- Axiom fixes presto.ignore_time_zone_label to true, so hour() reads the
-- instant in the session zone (Asia/Kolkata, UTC+05:30), not the value's zone.
-- duckdb: SELECT 5::bigint
SELECT DISTINCT hour(from_unixtime(a, 'UTC')) FROM t WHERE a = 1

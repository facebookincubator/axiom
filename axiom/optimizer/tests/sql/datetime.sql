-- setup_file: common_setup.sql

SELECT day(DATE '2026-07-14' + INTERVAL '1' DAY * n) FROM (VALUES (1), (2)) _(n)
----
-- AT TIME ZONE rejects a DATE value.
-- error: AT TIME ZONE value must be TIMESTAMP, TIMESTAMP WITH TIME ZONE or TIME WITH TIME ZONE, but got: DATE
SELECT CAST('2024-01-01' AS DATE) AT TIME ZONE 'UTC'

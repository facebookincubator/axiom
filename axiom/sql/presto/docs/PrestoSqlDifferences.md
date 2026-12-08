# Differences from Presto

*Presto SQL that Axiom handles differently from Presto Java by design. Each
entry shows what Presto does, what Axiom does, and how to write it for
Axiom. Features Axiom adds are in
[PrestoSqlExtensions.md](PrestoSqlExtensions.md).*

- [Comparator lambdas](#comparator-lambdas): `array_sort`,
  `map_top_n_keys` and `map_top_n_values` with a comparator.
- [Vector indexes](#vector-indexes): `CREATE VECTOR INDEX`.
- [Integer literals](#integer-literals): `-2147483648`.
- [TABLESAMPLE SYSTEM](#tablesample-system): a sample of a subquery.

## Comparator lambdas

Presto sorts with any comparator lambda, `(x, y) -> int`, in `array_sort` and
in the three-argument forms of `map_top_n_keys` and `map_top_n_values`.
Axiom sorts by a key: a lambda that computes a sorting key from each element,
`x -> f(x)`, with NULL keys last. Axiom runs a comparator in `array_sort` only
when it can turn it into a key, and has no three-argument `map_top_n_keys`
or `map_top_n_values`. The
[array_sort lambda function](https://velox-lib.io/blog/array-sort) post
explains the choice: a comparator is easy to get wrong for NULL inputs, and
it does not run efficiently in a vectorized engine.

A comparator that compares a key `f(x)` has an equivalent that sorts by the
key, and the key form runs on both:

| Comparator | Key form |
| --- | --- |
| `array_sort(a, (x, y) -> IF(f(x) < f(y), -1, IF(f(x) > f(y), 1, 0)))` | `array_sort(a, x -> f(x))` |
| `array_sort(a, (x, y) -> IF(f(x) < f(y), 1, IF(f(x) > f(y), -1, 0)))` | `array_sort_desc(a, x -> f(x))` |
| `map_top_n_keys(m, n, (x, y) -> IF(f(x) < f(y), -1, IF(f(x) > f(y), 1, 0)))` | `slice(array_sort_desc(map_keys(m), x -> f(x)), 1, n)` |
| `map_top_n_values(m, n, (x, y) -> IF(f(x) < f(y), -1, IF(f(x) > f(y), 1, 0)))` | `slice(array_sort_desc(remove_nulls(map_values(m)), x -> f(x)) \|\| filter(map_values(m), x -> x IS NULL), 1, n)` |

`map_top_n_values` puts NULL values last whatever `f` returns for them, so
its key form sorts the non-NULL values and appends the NULLs. When `f(x)` is
`x`, the comparator is the natural ordering, and the two-argument
`map_top_n_keys(m, n)` and `map_top_n_values(m, n)` give the same result.

### array_sort

Axiom accepts the comparator shapes it can turn into a key, such as
`IF(f(x) < f(y), -1, IF(f(x) > f(y), 1, 0))`; the
[post](https://velox-lib.io/blog/array-sort) lists them. Any other
comparator fails, including the same comparison written with `CASE`:

```sql
SELECT array_sort(map_entries(m),
                  (x, y) -> CASE WHEN x[2] < y[2] THEN 1
                                 WHEN x[2] > y[2] THEN -1
                                 ELSE 0 END)
FROM (VALUES MAP(ARRAY[1, 2, 3], ARRAY[10, 30, 20])) t(m)
```

```
array_sort with comparator lambda that cannot be rewritten into a transform is not supported: ...
```

Prestissimo fails the same way. Sorting by the key runs on both:

```sql
SELECT array_sort_desc(map_entries(m), x -> x[2])
FROM (VALUES MAP(ARRAY[1, 2, 3], ARRAY[10, 30, 20])) t(m)
-- [{field0=2, field1=30}, {field0=3, field1=20}, {field0=1, field1=10}]
```

### map_top_n_keys and map_top_n_values

Presto defines the three-argument forms in SQL. Each sorts with the
comparator, reverses the result and keeps the first `n` elements:

| Function | Presto definition |
| --- | --- |
| `map_top_n_keys(input, n, f)` | `slice(reverse(array_sort(map_keys(input), f)), 1, n)` |
| `map_top_n_values(input, n, f)` | `slice(reverse(array_sort(remove_nulls(map_values(input)), f)) \|\| filter(map_values(input), x -> x IS NULL), 1, n)` |

For example,

```sql
SELECT map_top_n_values(m, 2, (x, y) -> IF(x < y, -1, IF(x > y, 1, 0)))
FROM (VALUES MAP(ARRAY[1, 2, 3], ARRAY[10, 30, 20])) t(m)
```

returns `[30, 20]` on Presto, and fails on Axiom with:

```
Cannot resolve lambda function: map_top_n_values(...)
```

Sorting by the key returns `[30, 20]` on both:

```sql
SELECT slice(array_sort_desc(map_values(m), x -> x), 1, 2)
FROM (VALUES MAP(ARRAY[1, 2, 3], ARRAY[10, 30, 20])) t(m)
```

## Vector indexes

Presto creates and builds a vector index in one statement,
`CREATE VECTOR INDEX`. Axiom defines the index on the table, then builds it
for the partitions a condition selects with `REFRESH VECTOR INDEX`. Axiom
rejects `CREATE VECTOR INDEX` as a syntax error.

| Presto | Axiom |
| --- | --- |
| `CREATE VECTOR INDEX i ON t (id, embedding) WITH (...) UPDATING FOR ds = '2026-01-01'` | `ALTER TABLE t ADD VECTOR INDEX i (embedding) KEY (id) WITH (...)`, then `REFRESH VECTOR INDEX i ON t WHERE ds = '2026-01-01'` |

The index properties differ:

| Property | Presto | Axiom |
| --- | --- | --- |
| `index_type` | For example `'ivf_rabitq4'` | `flat`, `ivf_flat`, `ivf_sq` or `hnsw_sq` |
| `distance_metric` | For example `'cosine'` | `cosine` |
| `index_options` | A string, such as `'nlist=100000,nb=8'` | A `MAP(VARCHAR, VARCHAR)`, such as `MAP(ARRAY['ivf.nlist'], ARRAY['1000'])` |
| `partitioned_by` | The index's partition columns | The index's partitions are the table's |
| `num_clusters`, `dimension` | — | Required |

[VectorIndexes.md](VectorIndexes.md) has Axiom's syntax and properties.

## Integer literals

Presto types a negative integer literal by its absolute value and then
negates it. `2147483648` is too large for INTEGER, so `-2147483648` is a
BIGINT. Axiom types the literal as a whole, and `-2147483648`, the smallest
INTEGER, is an INTEGER:

| Expression | Presto | Axiom |
| --- | --- | --- |
| `typeof(-2147483648)` | `bigint` | `integer` |
| `-2147483648 - 1` | `-2147483649` | Fails: `integer overflow: -2147483648 - 1` |
| `-2147483647 - 2` | Fails: `integer subtraction overflow: -2147483647 - 2` | Fails: `integer overflow: -2147483647 - 2` |

Arithmetic on the value follows INTEGER rules, as for any INTEGER near its
limits. Cast the literal for BIGINT arithmetic:

```sql
SELECT CAST(-2147483648 AS BIGINT) - 1
-- -2147483649
```

## TABLESAMPLE SYSTEM

`TABLESAMPLE SYSTEM` samples a table in whole splits, the chunks a table scan
reads. Presto applies it to the table scan under a subquery, even below an
aggregation. Axiom samples only a table, optionally filtered or projected, and
fails on any other input:

```sql
SELECT * FROM (SELECT count(*) AS c FROM t) TABLESAMPLE SYSTEM (50)
```

```
TABLESAMPLE SYSTEM input must be a table, optionally filtered or projected
```

The query reads as a 50% sample of the one-row result of `count(*)`. Presto
instead samples `t` below the aggregation and returns the count of about half
of `t`. To count a sample of `t`, sample the table directly; this runs on both:

```sql
SELECT count(*) AS c FROM t TABLESAMPLE SYSTEM (50)
```

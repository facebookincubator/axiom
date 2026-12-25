# Collagen gaps

Collagen runs PySpark DataFrame programs on Axiom. This document records where
its results differ from Spark's: a query that fails in Collagen but runs in
Spark, or returns a different answer. [Deviations.md](Deviations.md) records
the differences the Spark Connect conversion keeps by design.

When a gap is fixed, remove its entry and update any test that checks the gap
to check Spark's result instead. Such tests cite the gap's ID. IDs are not
reused.

To reproduce a gap, start the Collagen server against the test catalog and
connect a PySpark client with
`SparkSession.builder.remote("sc://localhost:<port>")`.

## Gaps

A GC gap returns a different answer than Spark. A GF gap fails where Spark
runs. A new gap takes the next number.

| ID | Gap |
| --- | --- |
| GC3 | Some of Spark's implicit casts are missing |
| GC4 | Aggregate and window functions are a mix of Spark's and Presto's |
| GF5 | `exists()` with a lambda fails |
| GF7 | Sort and filter on a column a projection dropped fail |
| GF8 | `explode_outer` and `posexplode_outer` fail |
| GF10 | `df.write` supports only `saveAsTable` creating an unpartitioned table or appending |
| GC11 | `posexplode` returns the position as BIGINT |
| GC13 | TIMESTAMP values come back in UTC |
| GF14 | A map lookup that returns an array fails |
| GC16 | A generator's columns come last in a select |
| GC17 | `range` with 2^31 or more rows returns too few rows |
| GF19 | Casting an array, map or struct to a string, or showing one, fails |
| GC21 | A Python UDF sees TIMESTAMP values in UTC |
| GF22 | A Python UDF result of the wrong type fails |
| GF23 | A Python UDF under CASE WHEN or COALESCE fails |
| GF24 | A Python UDF registered by name fails |
| GF25 | `createDataFrame` with a decimal column fails |
| GF26 | A `_metadata` field other than `file_path` and `file_size` fails |
| GF27 | Setting a session time zone other than UTC, or case-insensitive column names, fails |
| GF28 | `df.writeTo` fails for `replace`, `createOrReplace`, `overwrite`, partition transforms other than `bucket`, and table properties |
| GF29 | Appending to a partition that exists fails |
| GC30 | Every column is nullable and has no metadata |
| GC31 | `createDataFrame` casts values that do not fit a DDL schema |
| GF33 | A `left_semi` or `left_anti` join fails |
| GF34 | A reference to the dropped copy of a USING column fails |
| GF35 | `_metadata` after `distinct` fails |
| GC36 | `struct` names a field taken from another struct `col<N>` |
| GF37 | A reference to a non-key column across `dropDuplicates` with a subset fails |
| GF38 | An array column next to `explode` fails |
| GF39 | `count` of more than one column fails |
| GF40 | `s.*` on a struct whose field names differ only in capitalization fails |
| GF41 | `_metadata.*` fails |

## Details

### GC3: Some of Spark's implicit casts are missing

```python
spark.conf.set("spark.sql.ansi.enabled", "true")
spark.range(1).select(F.coalesce(F.lit("1"), F.lit(1.5).cast("decimal(2,1)")))
```

Collagen coerces with Spark's rules, legacy or ANSI by
`spark.sql.ansi.enabled`, except:
- A decimal unifies with another type only by precision and scale, so a string
  and a decimal under ANSI, which Spark unifies to DOUBLE, fail.
- A function that rejects mismatched types in Spark, instead of casting them,
  casts them in Collagen.
- A comparison of a string with a number casts the string as for any other
  function; Spark compares in the number's type, or as DOUBLE for a decimal.

### GC4: Aggregate and window functions are a mix of Spark's and Presto's

Velox's Spark SQL package lacks many aggregate and window functions, such as
`count`, `bool_or`, `lead` and `lag`. Collagen registers Velox's Presto
aggregate and window functions, then the Spark ones over them, as Gluten does.

Where Spark and Presto share a name, Collagen runs Spark's function. Elsewhere
it runs Presto's, with Presto's semantics where they differ from Spark's. A
Presto-only name, such as `approx_distinct`, also resolves, and a Spark name
missing from both packages, such as `approx_count_distinct`, fails.

### GF5: `exists()` with a lambda fails

```python
df.select(F.exists(df.arr, lambda x: x > 25))
```

Collagen fails with `Function name cannot match special form name: exists`.
Spark returns whether any element satisfies the lambda.

Velox registers Spark's function under the name `exists`, and the Axiom logical
plan reserves that name for the EXISTS special form.

### GF7: Sort and filter on a column a projection dropped fail

```python
df.select("id").orderBy(df["amount"])
```

Collagen fails with `Column is not available in the current input: amount`.
Spark carries `amount` through the projection for the sort, or a filter, and
drops it after. A select of the dropped column fails in both.

### GF8: `explode_outer` and `posexplode_outer` fail

```python
df.select(F.explode_outer("arr"))
```

Collagen fails as not implemented. Spark returns a NULL row for an empty or
NULL array.

### GF10: `df.write` supports only `saveAsTable` creating an unpartitioned table or appending

```python
df.write.mode("overwrite").saveAsTable("t")
```

Collagen fails as not implemented for:

- the overwrite and ignore modes;
- `partitionBy`;
- `bucketBy` when appending to a table;
- a bucket count that is not a power of 2, which Hive requires;
- `insertInto`;
- writes to a path.

`df.writeTo` creates partitioned tables and overwrites partitions. `bucketBy`,
optionally with `sortBy`, creates a bucketed table.

### GC11: `posexplode` returns the position as BIGINT

```python
df.select(F.posexplode("arr"))
```

Collagen returns `pos` as BIGINT, the type of the Axiom unnest's ordinality
column. Spark returns INT.

### GC13: TIMESTAMP values come back in UTC

```python
spark.createDataFrame(
    [(datetime.datetime(2025, 1, 1, 16, 0),)],
    StructType([StructField("t", TimestampType())]),
)
```

In the America/Los_Angeles session time zone, Collagen returns
2025-01-02 00:00, the UTC value. Spark returns 2025-01-01 16:00, the value in
the session time zone.

### GF14: A map lookup that returns an array fails

```python
df.select(df.m["k"])  # m is MAP<STRING, ARRAY<INT>>
```

The server fails with
`Invalid: Expected 1 children for imported format '+l', ArrowArray struct has 0`
while it converts the result to Arrow. A lookup that returns a scalar works.

### GC16: A generator's columns come last in a select

```python
df.select(F.explode("arr"), "id")
```

Collagen returns the columns as (id, col). Spark keeps the order of the select
list and returns (col, id).

### GC17: `range` with 2^31 or more rows returns too few rows

```python
spark.range(2**31).count()
```

Collagen returns 0. Spark returns 2147483648. Collagen counts the rows of a
range in a 32-bit integer and builds the whole range in memory as one vector.

### GF19: Casting an array, map or struct to a string, or showing one, fails

```python
df.select(F.col("arr").cast("string"))
```

Collagen fails with `not a scalar type! kind: ARRAY`. Spark returns `[10, 20]`,
and `{k -> 5}` for a map. Velox's cast converts arrays, maps and structs only to
other arrays, maps and structs.

`df.show()` fails the same way when `df` has an array, map or struct column:
Collagen formats each value for `show()` by casting it to a string.

### GC21: A Python UDF sees TIMESTAMP values in UTC

```python
hour = F.udf(lambda t: t.hour, IntegerType())
df.select(hour(df.ts))  # ts is 2024-02-29 12:30 in the session time zone
```

In the Asia/Kathmandu session time zone, Collagen returns 6, the hour in UTC.
Spark returns 12: it gives a function the time in the session time zone.
Collagen has no session time zone yet (see GC13).

### GF22: A Python UDF result of the wrong type fails

```python
df.select(F.udf(lambda v: "x", IntegerType())(df.i))
```

Collagen fails with `<lambda> result must be INTEGER: str 'x'`. Spark returns
NULL for each row. Collagen checks each result against the UDF's return type,
so a function that returns the wrong type fails instead of losing data.

For a string return type, Spark stores any value's Java `toString`: `1.0E10`
for a float, `true` for a bool. Collagen converts only an `int`, to its decimal
digits, as Spark does, and fails on other values.

### GF23: A Python UDF under CASE WHEN or COALESCE fails

```python
double = F.udf(lambda v: v * 2, IntegerType())
df.select(F.coalesce(F.lit(0), double(df.i)))
```

Collagen fails with `Python call is not supported under COALESCE`. Spark runs
the UDF on every row, also on rows where COALESCE does not need it, and fails
the query if the UDF fails on any of them. A UDF computed in a select below,
and read by the COALESCE above, works.

Axiom plans a Python call as a node of its own that runs on every row of its
input, and rejects it where its expression may evaluate it on only some rows.

### GF24: A Python UDF registered by name fails

```python
spark.udf.register("double_it", lambda v: v * 2, IntegerType())
df.select(F.expr("double_it(i)"))
```

Collagen fails with `Command type not implemented: register_function (1)`,
the command that registers the function. Spark keeps the function for the
session, and SQL text in `F.expr` or `spark.sql` can call it by name.

### GF25: `createDataFrame` with a decimal column fails

```python
spark.createDataFrame(
    [(decimal.Decimal("1.5"),)],
    StructType([StructField("dec", DecimalType(10, 2))]),
)
```

Collagen fails with `Spark JSON type is not supported: "decimal(10,2)"`. The
local relation's schema comes as JSON, and Collagen reads no decimal type from
it. Casting a column to a decimal type works.

### GF26: A `_metadata` field other than `file_path` and `file_size` fails

```python
spark.read.table("t").select("_metadata.file_name")
```

Collagen fails with `Metadata field is not supported: file_name`. Spark also
has `file_name`, `file_block_start`, `file_block_length` and
`file_modification_time`. Collagen reads `file_path` and `file_size` from the
table's hidden columns, and has no hidden column for the others.

### GF27: Setting a session time zone other than UTC, or case-insensitive column names, fails

```python
spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
spark.conf.set("spark.sql.caseSensitive", "false")
```

Collagen fails with `Session time zones other than UTC are not supported` and
`Resolving column names without regard to case is not supported`. Collagen runs
queries in UTC and resolves column names with regard to case, so it accepts
these settings only with the values `UTC` and `true`, and they read back as
those values when not set. Spark's default for `spark.sql.caseSensitive` is
`false`.

### GF28: `df.writeTo` fails for `replace`, `createOrReplace`, `overwrite`, partition transforms other than `bucket`, and table properties

```python
df.writeTo("t").partitionedBy(F.years("ts")).create()
df.writeTo("t").overwrite(F.col("ds") == "2025-01-01")
```

Collagen fails as not implemented for:

- `replace`, `createOrReplace` and `overwrite`;
- partition transforms other than `bucket`, such as `years`, and more than one
  `bucket`;
- a bucket count that is not a power of 2, which Hive requires;
- `tableProperty`.

### GF29: Appending to a partition that exists fails

```python
df.writeTo("t").append()
```

Collagen fails when `df` has rows for a partition `t` already has. It appends
rows only to new partitions. `overwritePartitions` replaces the rows of the
partitions it writes.

### GC30: Every column is nullable and has no metadata

```python
spark.range(1).schema
spark.createDataFrame([(1, "a")], "id int NOT NULL, name string COMMENT 'x'")
```

In Collagen's `df.schema`, every field is nullable and has empty metadata.
Spark derives whether each column can be null, so `range`'s `id` is not
nullable, and keeps a column's metadata, such as the comment of a table column
or one a schema declares: `name` has `{"comment": "x"}`. Collagen's plans carry
only the name and type of each column.

### GC31: `createDataFrame` casts values that do not fit a DDL schema

```python
spark.createDataFrame([("12",)], "id int")
spark.createDataFrame([(None,)], "id int NOT NULL")
```

Collagen casts each value to its column's type and accepts a None in a NOT NULL
column: it returns 12 and NULL. Spark fails on a value whose type does not fit
the column, other than a narrower integer, and on a None in a NOT NULL column.

### GF33: A `left_semi` or `left_anti` join fails

```python
orders.join(customers, orders.customer_id == customers.id, "left_semi")
```

Collagen fails with `Unable to convert join type: JOIN_TYPE_LEFT_SEMI`, or
`JOIN_TYPE_LEFT_ANTI`. Axiom's logical plan has inner, left, right and full
joins; it expresses semi and anti joins as EXISTS subqueries.

### GF34: A reference to the dropped copy of a USING column fails

```python
orders.join(customers, "customer_id").select(customers.customer_id)
```

Collagen fails with `Column is not available in the current input`. A join on
USING columns outputs one copy of each: the left side's for an inner or left
join, the right side's for a right join, and a coalesce of both for a full join.
Spark resolves a reference to either side's column to its copy; Collagen
resolves only a reference to the copy it outputs.

### GF35: `_metadata` after `distinct` fails

```python
spark.read.table("t").distinct().select("_metadata.file_path")
```

Collagen fails with `Metadata field is not available in the current input`.
Spark keeps a table's metadata columns through `distinct`. Collagen translates
`distinct` into an aggregation, which drops the hidden columns behind them.

### GC36: `struct` names a field taken from another struct `col<N>`

```python
df.select(F.struct(F.col("s")["n"]))
```

Collagen names the field `col1`. Spark names it after the field, `n`.
Collagen names a field after its argument's name or alias, and a field taken
from a struct has neither.

### GF37: A reference to a non-key column across `dropDuplicates` with a subset fails

```python
df.dropDuplicates(["k"]).select(df.v)
```

Collagen fails with `Column is not available in the current input`. Collagen
keeps one row of each key's other columns as a row value and unpacks it into new
columns. Spark keeps the input's columns, so a reference to them resolves.

### GF38: An array column next to `explode` fails

```python
df.select("b", F.explode("a"))
```

Collagen fails with `Expected 1 children for imported format '+l', ArrowArray
struct has 0` when it exports the result to Arrow. Here 'a' and 'b' are arrays.

### GF39: `count` of more than one column fails

```python
df.agg(F.count_distinct(F.col("*")))
```

Collagen fails with `Aggregate function signature is not supported: count`.
Collagen uses Presto's `count`, which takes at most one argument (see GC4).
Spark's `count` takes several and counts the rows where none of them is null.
`count(DISTINCT *)` and `count(t.*)` expand to that form.

### GF40: `s.*` on a struct whose field names differ only in capitalization fails

```python
df = spark.createDataFrame([((1, 2),)], "s struct<a: int, A: int>")
df.select("s.*")
```

Collagen fails with `'.*' of a struct with field names that differ only in
capitalization is not supported`. Collagen reads struct fields by name,
matched case-insensitively, so it cannot tell 'a' and 'A' apart. Spark reads
each field by position.

### GF41: `_metadata.*` fails

```python
df.select("_metadata.*")
```

Collagen fails with `Unable to resolve reference: _metadata`. Spark expands
every field of the file metadata. Collagen supports `_metadata.file_path` and
`_metadata.file_size` one at a time.

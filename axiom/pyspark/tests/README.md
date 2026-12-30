# Collagen DataFrame cases

`dataframe_cases.py` runs DataFrame case files, in `cases/`, against Collagen and
against local Spark, and compares the results. `test_dataframe_cases.py` runs
each case file as a test.

## Running

Each case file is one test, named after the file: `cases/hive.py` is
`test_hive`. Its cases run inside it, and a failing case is reported by file and
line, such as `hive.py:42`. To run one case file, with `COLLAGEN_SERVER` set to the
path of a built `collagen_test_server`, the Collagen server with the test table
functions registered:

```
python -m unittest axiom.pyspark.tests.test_dataframe_cases.DataFrameCasesTest.test_hive
```

With Buck, which builds the server and packages it with the test:

```
buck test fbcode//axiom/pyspark/tests:test_dataframe_cases -- test_hive
```

A new file in `cases/` becomes a test with no other change.

## Case files

A case file is a Python module with two functions:

```python
def setup(spark):
    return {"t": spark.createDataFrame([(1, "a")], ["a", "b"])}

def cases(t):
    u = t.filter(t.a > 0)

    case(u.select("b"))

    # error: Unable to resolve reference: c
    case(t.select("c"))
```

`setup()` returns the DataFrames the cases use, by name. `cases()` takes them as
parameters of the same names, and the session as a parameter named `spark`.
`setup()` holds the tables several cases share. A table that one case uses is
created in `cases()`, next to the case. Its body is a sequence of statements:
each `case(...)` call is a case, and other statements, such as assignments, run
in order. A `case(...)` call must be its own statement in the body of `cases()`.

The runner executes the body one statement at a time, once with a Collagen
session and once with a local Spark session, and compares each case's result:
the column names and types, and the rows in any order, duplicates included.
With `# ordered`, the order of the rows must match too. Values must be equal,
floating-point values included.
Each case runs in its own try block, so a case that fails, even while building
its DataFrame, does not stop the others.

A case may also be a write, such as `df.writeTo("t").append()`. It returns no
columns or rows, so the case checks only whether it runs; a later case reads the
table back.

`setup()` also runs once per session, so each engine writes and reads its own
copy of every table `setup()` saves. Collagen's local-hive catalog keeps its
files in a temporary directory the test harness creates; local Spark keeps its files
in another, its `spark.sql.warehouse.dir`. Values that depend on the copy, such
as file paths and sizes, differ between the engines, so a case compares only
what holds for both.

Case files refer to functions as `F`, as in `F.col("a")`; the runner binds `F`
to the functions of each session's kind.

A case file may set:

- `CATALOG` and `SCHEMA`: where Collagen reads tables; `test` and `default` by
  default.
- `COMPARE_WITH_SPARK = False`: the cases run only in Collagen, for data local
  Spark does not have, such as TPC-H. Every case then needs a `# count N`, a
  `# error` or a `# gap` annotation for a GF gap, which check only Collagen.

## Annotations

By default, a case passes when Collagen and Spark both run and return the same
columns and the same rows, in any order. Annotations change what a case checks. An annotation is a comment line
directly above the case; other comment lines are prose.

| Annotation | Meaning |
| --- | --- |
| `# error: <message>` | Passes if Collagen fails with an error containing `<message>` and Spark fails too, with any error. For a query that should fail, such as one that reads a column that does not exist. A query Spark runs and Collagen fails is a gap and should be annotated with `# gap`. |
| `# ignore-column-names` | Passes if both run and return columns of the same types and the same rows; the column names are not compared. For a query whose result Collagen names differently by design, such as an expression without an alias (D1 in [Deviations.md](../../spark_connect/docs/Deviations.md)). |
| `# ordered` | Passes if both run and return the same columns and the same rows in the same order. For a query whose row order is part of its answer, such as one ending in `orderBy`. |
| `# count [N]` | With N, passes if Collagen runs and returns N rows; Spark's outcome is not checked. Without N, passes if both run and return the same number of rows. The values are not compared. For a query whose rows are not determined, such as a `limit` without an order, or a result too large to compare quickly; with N, also for a query Spark cannot run, such as one that uses an API local Spark lacks. |
| `# show [N] [truncate=K] [vertical]` | Passes if both run and `DataFrame.show(N, truncate=K, vertical)` prints the same text. N is 20 and K is 20 by default. For checking how values are printed. |
| `# gap: <ID> [<message>]` | Passes while Collagen shows gap `<ID>` from [Gaps.md](../../spark_connect/docs/Gaps.md) and Spark runs. For a GF gap, Collagen fails, with an error containing `<message>` if given; for a GC gap, Collagen runs and returns a different result. |

A `# gap` case fails once Collagen matches Spark, so a fix also removes the
annotation and the entry in Gaps.md.

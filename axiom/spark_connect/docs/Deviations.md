# Deviations from Spark

`SparkToAxiom` converts a Spark Connect plan into an Axiom logical plan. This
document records where a program converted this way behaves differently than in
Spark by design. These differences stay, so a program that depends on Spark's
behavior has to change. [Gaps.md](Gaps.md) records the differences that remain
to be fixed.

## Deviations

A new deviation takes the next number. Numbers are not reused.

| ID | Deviation |
| --- | --- |
| D1 | An expression other than a column reference has no name to refer to without an alias |

## Details

### D1: An expression other than a column reference has no name to refer to without an alias

```python
df.groupBy("k").sum("a").select("sum(a)")
```

The conversion fails with `Unable to resolve reference: sum(a)`. Spark names
the aggregate's column `sum(a)`. The converter gives the column of an
expression without an alias no name a program can refer to.

The result's schema, which `df.columns` and `df.printSchema()` show, names such
a column `<anonymous>`, and no reference resolves to that name. Writing such a
column to a table fails with `A column written to a table must have a name`.

Spark's names for these columns are unusual, such as `lag(a, 1, NULL) OVER
(...)` for `lag(a)`, and hard to reproduce.

To refer to the column of such an expression, give the expression an alias:

```python
df.groupBy("k").agg(F.sum("a").alias("total")).select("total")
```

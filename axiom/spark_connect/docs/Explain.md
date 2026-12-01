# EXPLAIN in Collagen

A PySpark program on Collagen can print how Axiom plans a DataFrame in two
ways. `df.explain()` works as in any Spark program, with each Spark mode
printing the nearest Axiom plan. `axiom.pyspark.explain` prints what the
Axiom CLI's EXPLAIN prints.

## df.explain()

| Mode | Prints |
| --- | --- |
| `simple`, the default | The Velox plan of each fragment |
| `extended` | The Axiom logical plan, then the Velox plans |
| `formatted` | An outline of the fragments and how they connect, then the Velox plans |
| `cost` | The optimized plan, with the optimizer's estimate for each node |
| `codegen` | An error: Velox does not generate code |

Each section starts with a header, such as `== Axiom Logical Plan ==`.

## Axiom's EXPLAIN

```python
from axiom.pyspark.explain import explain

print(explain(df, type="optimized", settings={"last_pass": "translate"}))
print(explain(df, type="executable", format="json", settings={"detail": "summary"}))
print(explain(df, analyze=True, verbose=True))
```

`explain(df, type, format, analyze, settings, verbose)` returns the text as a
string.
It takes every type, format and setting of Axiom's
[EXPLAIN](../../docs/Explain.md) but TYPE GRAPH, which needs the v1 optimizer.
`type` takes EXECUTABLE; DISTRIBUTED is SQL syntax only. `type` and `format`
are matched ignoring case; the default is TYPE EXECUTABLE in FORMAT TEXT. TYPE
VALIDATE returns the text `true`.

`analyze=True` runs the query, as EXPLAIN ANALYZE does, and takes no type,
format or settings; `verbose=True` adds VERBOSE. A query that writes a table
writes it.

`explain` sends the DataFrame's plan to Collagen in a Spark Connect command,
as the extension message `AxiomExplain` (`axiom/pyspark/explain.proto`).
Collagen returns the text as the one value of the command's result.

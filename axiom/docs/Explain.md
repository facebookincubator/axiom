# EXPLAIN

*What Axiom's EXPLAIN prints for each type, format and setting, and what
EXPLAIN ANALYZE prints. The Axiom CLI runs it as SQL; Collagen's PySpark
clients run it as described in
[EXPLAIN in Collagen](../spark_connect/docs/Explain.md).*

## Types

`EXPLAIN (TYPE <type> WITH (<name> = '<value>', ...), FORMAT <format>) <query>`
prints how Axiom plans a query, as in the CLI:

```
SQL> explain (type optimized with (last_pass = 'translate')) select count(*) from nation;
```

Both options are optional; the default is TYPE EXECUTABLE in FORMAT TEXT.

| Type | Prints | Formats | Settings |
| --- | --- | --- | --- |
| `LOGICAL` | The logical plan, which is the optimizer's input | `TEXT`, `GRAPHVIZ` | |
| `OPTIMIZED` | The optimized plan, with the optimizer's estimate for each node once the leaf statistics are read | `TEXT` | `last_pass`: the optimizer pass to stop after; see [EXPLAIN (TYPE OPTIMIZED)](../sql/presto/docs/PrestoSqlExtensions.md#explain-type-optimized) |
| `EXECUTABLE`, or `DISTRIBUTED` | The Velox plan of each fragment | `TEXT`; `JSON` with `detail = 'summary'` | `detail = 'summary'`: the fragments and how they connect; `estimates = 'false'`: the summary without the optimizer's estimates |
| `IO` | The tables the query reads and writes, as JSON | Ignored | |
| `VALIDATE` | One row with `result = true` for a query that parses and resolves; any other query fails with its error | Ignored | |
| `GRAPH` | The v1 optimizer's query graph; only with the CLI's `--v1` | `TEXT`, `GRAPHVIZ` | |

## TYPE IO

TYPE IO lists each table the query reads, with the constraints its filters put
on some of the table's columns, and the table it creates or inserts into. The
connector picks the columns to report, such as a table's partition columns.
They must be VARCHAR, BOOLEAN or an integer type: EXPLAIN (TYPE IO) fails if
the connector picks a column of another type. A scan whose filters leave one of
these columns no possible value is left out, and a table with no scans left is
not listed.

For a table `t` whose connector reports `ds`,

```
SQL> explain (type io) select * from t where ds = '2026-03-17';
```

prints, formatted:

```json
{
  "inputTableColumnInfos": [
    {
      "table": {
        "catalog": "test",
        "schemaTable": {"schema": "default", "table": "t"}
      },
      "columnConstraints": [
        {
          "columnName": "ds",
          "typeSignature": "VARCHAR",
          "domain": {
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          }
        }
      ]
    }
  ]
}
```

A query that creates or inserts into a table also has `"outputTable"`, with
the same `catalog` and `schemaTable` fields as each input's `"table"`.

## EXPLAIN ANALYZE

`EXPLAIN ANALYZE <query>` runs the query and prints the Velox plan of each
fragment with the runtime statistics of each operator and the optimizer's
estimate for each node. `EXPLAIN ANALYZE VERBOSE`, or the CLI's `--debug`,
also prints the counters particular to each operator. A query that writes a
table writes it.

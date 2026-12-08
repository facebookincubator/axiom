# Table Functions

*How to write a table function, how a call binds to it, and how a front end
calls one. The API is in
[TableFunction.h](../logical_plan/TableFunction.h).*

**Status:** table and constant arguments, positional and named, with type
variables, coercion and several signatures per function. The Presto parser,
PySpark DataFrames (through Collagen) and PlanBuilder call registered
functions. See
[Not supported yet](#not-supported-yet).

## Overview

A table function takes tables and constants and returns a relation. A query
calls it where it would read a table:

```sql
SELECT * FROM TABLE(sequence(1, 10, step => 3))
```

These are macro-like functions: each call expands into a logical plan, which
the optimizer plans with the rest of the query. A function that reads a table
twice expands into a plan that reads it twice. An iterative algorithm expands
into a loop, a FixedPointNode (see
[FixedPoint.md](../optimizer/docs/FixedPoint.md)).

A function is three things, registered under one or more names:

- One or more **signatures**: the parameters, in positional order, and the
  output columns.
- An **expander**: builds the logical plan of one call from its bound
  arguments.
- **Metadata**: the team that owns the function.

## Writing a function

This function repeats each value of a column, a constant number of times or as
many times as a second column says:

```cpp
registry.registerFunction(
    "repeat",
    {
        .signatures =
            {
                TableFunctionSignature::Builder()
                    .typeVariable("T")
                    .table("input", "row(k T)")
                    .constant("count", "integer")
                    .outputType("row(k array(T))")
                    .build(),
                TableFunctionSignature::Builder()
                    .typeVariable("T")
                    .table("input", "row(k T, count integer)")
                    .outputType("row(k array(T))")
                    .build(),
            },
        .expand =
            [](const TableFunctionArguments& arguments) {
              const auto count = arguments.has("count")
                  ? arguments.constant("count")
                  : Col("count");
              return arguments.table("input").project(
                  {Call("repeat", Col("k"), count).as("k")});
            },
        .metadata = {.owner = "my_team"},
    });
```

### Signatures

A signature uses Velox type signatures, as a Velox scalar function's does, so
a type may use variables such as `T`. The builder declares the variables the
same way: `typeVariable`, `orderableTypeVariable` and the others.

| Parameter | Declared with | Receives |
|---|---|---|
| Table, named fields | `table("edges", "row(src T, dst T)")` | The argument's columns of those names. The argument may have other columns. |
| Table, unnamed fields | `table("input", "row(bigint, bigint)")` | The argument's columns by position, read as `c0`, `c1`, and so on. The argument must have exactly that many. |
| Constant | `constant("count", "integer")` | A value. Must not be NULL. |
| Nullable constant | `nullableConstant("n", "integer")` | A value, which may be NULL. |

A constant may have a default, which a call that omits it passes:
`constant("step", "bigint", Variant(int64_t{1}))`.

The output type is a row of named fields. Its names are the columns' default
names; a caller renames them as it renames any relation's columns.

### Hints

Hints say how a function runs, never what it returns: a choice that estimates
cannot make, such as a join strategy. `withHints({"force_ship_keys"})` adds a
`hints map(varchar, varchar)` parameter, empty by default, that accepts the
listed names; `withHints()` accepts any name. A call passes them as a map:

```sql
SELECT * FROM TABLE(connected_components(
  TABLE(edges), hints => MAP(ARRAY['force_ship_keys'], ARRAY['true'])))
```

A hint the signature does not accept, or a NULL value, fails the call.

### The expander

The expander reads the bound arguments through TableFunctionArguments:

- `table(name)` returns a new plan of a table argument, with exactly its
  parameter's columns, coerced to their bound types. Call it once for each
  place the plan reads the argument.
- `constant(name)` returns a constant, the call's or the default, as a
  literal of its bound type. A default has its parameter's type, or its own
  when that type uses a variable.
- `newPlan()` starts a plan from something other than a table argument, such
  as a Values node.
- `has(name)` tells which signature the call bound to, for a function with
  several.
- `hint(name)` returns a hint's value, or nothing if the call does not pass
  it; `hint(name, otherwise)` returns 'otherwise' instead. `boolHint(name,
  otherwise)` reads a hint that is 'true' or 'false'.

These builders resolve columns by name, whichever way the caller's plan
resolves them. Use QCol(alias, name) for the column of an aliased
relation.

The plan must return exactly the declared output columns, by name and type, in
order. A plan that does not fails with "Table function returned the wrong
columns".

## Binding a call

A call binds to a signature in two steps.

1. **Arguments to parameters**, as in SQL: positional arguments fill the
   parameters in order, then named arguments bind by name. A parameter the
   call omits takes its default. A positional argument after a named one, an
   unknown name, an argument passed twice, a table for a constant or the
   reverse, and a missing parameter without a default are errors.
2. **Types**, through Velox's SignatureBinder with the context's coercer, as a
   scalar function's arguments bind. A table argument binds as a row of the
   columns its parameter declares. Without a coercer, types must match
   exactly.

With several signatures, the call binds to the one its arguments match at the
lowest coercion cost. A call that matches none, or more than one at the lowest
cost, fails.

Binding plans each table argument once, to learn its column types. That plan
is the first read of the argument, so a function that reads each argument
once plans it once.

## Calling a function

A front end describes a call as written, a TableFunctionCall, and passes it to
PlanBuilder::tableFunction. PlanBuilder finds the function in
`Context::tableFunctions`, binds the call and starts the plan with the
function's plan.

```cpp
auto plan =
    PlanBuilder(context)
        .tableFunction(
            {.name = "sequence",
             .arguments = {
                 {.value = Lit(int64_t{1})},
                 {.name = "stop", .value = Lit(int64_t{10})},
             }})
        .build();
```

An argument is positional or named, and holds a table planner or a constant
expression. A table planner plans the argument each time it is called, because
each read needs a subtree of its own. Its plan may resolve columns by name or by
ID. PlanBuilder folds a constant expression to a literal with
`Context::constantEvaluator`, which a call requires. An expression that reads a
column, or that does not fold, fails the call.

The Presto parser calls the functions of its ParserSession's registry. A
`TABLE(t)` or `TABLE(query)` argument becomes a table argument. Any other
argument is a constant expression, such as `2 + 3`. SHOW FUNCTIONS lists the
registry's functions, with the type `table`, one row per signature.

A PySpark client calls the functions a Collagen server registers in
CollagenMain::registerFunctions:

```python
from axiom.pyspark.table_function import table_function

edges = spark.createDataFrame([(1, 2), (2, 3)], ["src", "dst"])
table_function(spark, "reachable", edges, source=1).show()
```

A DataFrame argument becomes a table argument, and any other argument a
constant: a Column that reads no columns, such as
`F.create_map(F.lit("force_ship_keys"), F.lit("true"))`, or a Python value,
sent as a Spark literal. The client sends the call as the extension of a Spark
Connect relation: a TableFunctionCall message
([table_function.proto](../spark_connect/table_function.proto)), which
SparkToAxiom translates into a TableFunctionCall for PlanBuilder.

## Not supported yet

- **Executable table functions**: functions implemented as an operator rather
  than as a logical plan.
- **Connector-backed table functions**: functions a connector provides.
- **Pass-through columns**: output columns copied from a table argument's
  rows.
- **DESCRIPTOR arguments**: a call with one fails with "Descriptor arguments
  are not supported".

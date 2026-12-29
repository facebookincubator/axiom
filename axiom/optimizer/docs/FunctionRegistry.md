# Function properties the optimizer uses

The optimizer plans with properties of the functions a query calls: whether a
function is deterministic, what it returns for NULL input, which argument values
its result comes from, and more. It also recognizes a set of functions with fixed
semantics, such as equality. This page lists every property it reads, every
function it recognizes, and how to declare each one, for Axiom developers and
users.

The properties come from two places:

- **The function's registration in Velox.** A dialect's functions are
  implemented and registered in Velox. Every scalar function declares its
  determinism and null behavior, and every aggregate its order sensitivity and
  whether it ignores duplicates.
- **Axiom's `FunctionRegistry`.** A dialect fills it in, such as Presto's in
  [PrestoFunctions.cpp](../../functions/prestosql/PrestoFunctions.cpp) and
  Spark's in [SparkFunctions.cpp](../../functions/sparksql/SparkFunctions.cpp).
  A function needs an entry only when it has one of the properties below.

The page covers scalar and aggregate functions. For window functions, the
optimizer relies only on the semantics of `row_number`, `rank` and `dense_rank`
(see Functions with predefined semantics).

Table functions are out of scope. In Axiom today, they are macros, not
executable functions: the optimizer expands each call fully into a logical
plan and plans it with the rest of the query. They have their own registry,
described in [TableFunctions.md](../../docs/TableFunctions.md).

A misclassified function or a wrong property costs either wrong results or a
slower plan, depending on the property. The table below gives the cost of each.

## What a new function needs

| The function | Must declare | Where | Cost of a mistake |
|---|---|---|---|
| Every scalar function | Determinism and null behavior | Velox | Wrong results |
| Every aggregate | Whether it is order-sensitive | Velox | Wrong results |
| Every aggregate | Whether it ignores duplicates | Velox | Wrong results |
| An aggregate that returns non-NULL for empty input, such as `count_if` | Its empty-input result | Axiom | Wrong results |
| A function of two arguments that can swap, such as `plus`, or a pair that swaps into each other, such as `lt` and `gt` | `registerReversibleFunction` | Axiom | Missing: missed optimizations. Wrong: wrong results |
| A function whose result's values come from its arguments, such as `array_max` or `map_keys` | `drawnFrom` | Axiom | Worse estimates, so a slower plan |
| A function that filters, projects, unites or joins the entries of maps, such as `map_filter` | `mapOperator` | Axiom | Missing: reads every map key. Wrong: wrong results |
| An aggregate whose state grows with its input, such as `array_agg` | `partialAggregationReduces = false` | Axiom | A needless partial aggregation |
| A call that simplifies to a cheaper equivalent expression, such as a lookup into a map the query builds | `registerRewrite` | Axiom | Missing: the call runs as written. Wrong: wrong results |
| Aggregate calls that one call can compute together, such as `approx_percentile` over several percentiles | `registerAggregateCombiner` | Axiom | Missing: each call keeps its own state. Wrong: wrong results |

## Properties from Velox registration

### Scalar functions: determinism

A deterministic function returns the same result for the same arguments. The
optimizer moves, merges and duplicates calls to deterministic functions freely:
it pushes filters below joins and derives filters from equal columns. It leaves
a non-deterministic call, such as `rand()`, where the query put it.

Declare it in Velox: `static constexpr bool is_deterministic = false;` on a
simple function, `VectorFunctionMetadataBuilder().deterministic(false)` on a
vector function. Functions are deterministic by default.

A non-deterministic function declared deterministic gives wrong results.

### Scalar functions: null behavior

A function with default null behavior returns NULL whenever any argument is
NULL. The optimizer relies on this to turn an outer join into an inner join: a
filter above the join that calls only such functions removes the NULL-padded
rows. Functions such as `is_null` and `distinct_from` return non-NULL for NULL
input, and the optimizer leaves joins under them as written.

Declare it in Velox: a simple function that implements `callNullable` has
non-default null behavior; a vector function sets
`VectorFunctionMetadataBuilder().defaultNullBehavior(false)`. Functions have
default null behavior by default.

A function that returns non-NULL for NULL input but is declared with default
null behavior gives wrong results.

### Aggregates: order sensitivity and duplicates

An order-sensitive aggregate can return a different result for the same inputs
in a different order, as `array_agg` does. The optimizer keeps an aggregate's
`ORDER BY` only for order-sensitive aggregates.

An aggregate that ignores duplicates returns the same result with or without
repeated inputs, as `max(x)` does. The optimizer drops `DISTINCT` from such an
aggregate, and can compute it from a list of distinct values, such as a table's
partition values, without reading the rows.

Declare both in Velox, in the aggregate's `AggregateFunctionMetadata`:
`orderSensitive` (default true) and `ignoreDuplicates` (default false).

Two mistakes give wrong results: declaring that an aggregate ignores
duplicates when it does not, and declaring an order-sensitive aggregate
order-insensitive. An order-insensitive aggregate left marked order-sensitive
keeps an `ORDER BY` that costs a sort.

## Properties in Axiom's FunctionRegistry

### Empty-input result

Most aggregates return NULL for empty input. Some return a value, as `count`
returns 0. The optimizer needs that value wherever it computes an aggregate
without running it: when its input is known to be empty, and when it rewrites a
correlated subquery into a join and fills in the rows the join leaves without a
match.

Register it with `registerAggregateEmptyResultResolver`, which takes the
function names and a callback that returns the value for given argument types:

```cpp
registry.registerAggregateEmptyResultResolver(
    {fullName("count_if"), fullName("approx_distinct")},
    [](std::string_view /*name*/, std::span<const velox::Type* const> /*argTypes*/) {
      return velox::Variant::create<velox::TypeKind::BIGINT>(0);
    });
```

`count` is registered with `registerCount` instead. It is one of the functions
with predefined semantics (see below), so the optimizer knows it returns 0 for
empty input.

An aggregate that returns non-NULL for empty input without a resolver gives
wrong results: NULL where the query expects its value.

### `drawnFrom`: where the result's values come from

Some functions return values taken from their arguments: `array_max(a)`
returns one of `a`'s elements, and `map_keys(m)` returns an array of `m`'s keys.
The optimizer then estimates the result's distinct values and range from the
argument's.

`drawnFrom` relates a part of the result to a part of an argument. A part is
the value itself, an array's elements, a map's keys or values, or a row's field.
For an aggregate, the argument's values are taken across the group's rows.

In these examples from `PrestoFunctions.cpp`, `drawnFromAlways` is a helper
local to that file that returns the same entries for every signature:

```cpp
// map_values(m): the result's elements are m's values.
add("map_values",
    {.drawnFrom =
         drawnFromAlways({DrawnFrom::resultElement().drawnFromMapValue(0)})});

// greatest(a, b, ...): the result is one of the arguments.
add("greatest",
    {.drawnFrom =
         FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});
```

`drawnFrom` is a callback of the argument types, so a function with several
signatures can answer for each. `min(x)` returns one of `x`'s values, and
`min(x, n)` an array of them.

Without it, the optimizer estimates the result with default statistics, which
can lead to a worse plan.

### `mapOperator`: functions over map entries

A function such as `map_filter` acts on each map as a table of key-value rows:
it filters the rows, rewrites their values, unites the rows of several maps, or
joins them by key. Declaring that lets a query that reads some keys of the
result read only those keys from the input maps.

```cpp
add("map_filter", {.mapOperator = MapOperator::filter(1)});  // lambda at 1
add("map_subset", {.mapOperator = MapOperator::filter(1)});  // key array at 1
add("transform_values", {.mapOperator = MapOperator::project()});
add("map_concat", {.mapOperator = MapOperator::unite()});
add("map_zip_with", {.mapOperator = MapOperator::join()});
```

[MapsAndArraysAsTables.md](MapsAndArraysAsTables.md) describes the model and
the four kinds.

Without it, the optimizer reads every key of the input maps. A wrong kind or
argument gives wrong results: the optimizer skips keys the function reads.

### `partialAggregationReduces`

An aggregate whose state has a bounded size per group, as `sum` and `count`
have, shrinks its input when computed partially before a shuffle. An aggregate
whose state keeps every input row, as `array_agg` does, passes on as much as it
receives. The optimizer skips the partial step when no aggregate in it reduces
its input.

```cpp
add("array_agg", {.partialAggregationReduces = false, ...});
```

Without it, the plan runs a partial aggregation that costs time and memory
without making the shuffle smaller.

### Rewrites

A rewrite replaces a call with an equivalent expression. The optimizer applies
it while simplifying expressions, after projections are inlined, so it sees
expressions the query spreads across subqueries.

```sql
WITH v AS (SELECT map_remove_null_values(map(ARRAY[1], ARRAY[x])) AS m FROM t)
SELECT m[1] FROM v
```

`m[1]` becomes `map_remove_null_values(map(ARRAY[1], ARRAY[x]))[1]`, which two
of Presto's rewrites turn into `x`:

```
map_remove_null_values(m)[k]  ->  m[k]
map(ARRAY[1], ARRAY[x])[1]    ->  x
```

A rewrite is registered for a function name and receives the call, with its
arguments already simplified. The call matches one of the function's
signatures, so a rewrite relies on its argument count and types instead of
checking them. Simplification has also folded constant arguments: `map()` with
no arguments, or `map(NULL, ...)`, reaches a rewrite as a literal, not as a
call to `map`.

```cpp
registry.registerRewrite("subscript", [](const Call& call, ExprFactory& factory) {
  ...
  return FunctionRegistry::ScalarRewriteResult{.expr = rewritten};
});
```

A rewrite returns one of:

- nothing, when it does not apply. It returns before building any expression;
- an equivalent expression: where the call returns a value, the expression
  returns the same value; where the call fails, it may fail or return a value.
  The expression must have fewer nodes than the call, since the optimizer
  simplifies it again and may apply another rewrite;
- an error message, when the call fails on every row it is evaluated on. The
  optimizer replaces the call with `fail` carrying the message, or keeps the
  call if the dialect registers no `fail`.

The optimizer checks that an expression has the call's type and differs from
the call. A function may have several rewrites; the optimizer applies the
first that returns a result.

### Aggregate combiners

A combiner replaces several aggregates with one aggregate that computes them
all. Consumers of each replaced aggregate read its result from the new
aggregate's result.

```sql
SELECT a, approx_percentile(b, 0.5), approx_percentile(b, 0.9)
FROM t
GROUP BY a
```

Presto's combiner computes both percentiles from one sketch. The Aggregation
computes `percentiles`, and each call's result is one of its elements:

```
percentiles = approx_percentile(b, ARRAY[0.5, 0.9])

approx_percentile(b, 0.5)  becomes  element_at(percentiles, 1)
approx_percentile(b, 0.9)  becomes  element_at(percentiles, 2)
```

A combiner is registered for an aggregate function name. It receives two or
more aggregates of that function from one Aggregation, with arguments, FILTER
conditions and order keys already simplified. It returns the combined aggregates
it finds; aggregates no combined aggregate replaces stay as they are. Each
combined aggregate holds:

- the new aggregate;
- the aggregates it replaces;
- a function that, given the column holding the new aggregate's result,
  returns the expression that reads each replaced aggregate's result from the
  column.

Each result must have the same value as the aggregate it replaces in every
group, including groups with no rows or no rows that pass the FILTER. Each
combined aggregate replaces two or more aggregates, and an aggregate is replaced
by at most one combined aggregate. The optimizer checks these counts and that
each result has the type of the aggregate it replaces.

Consumers read the result expressions in place of the replaced aggregates'
columns, so a combined aggregate adds no Project of its own.

## Functions with predefined semantics

The optimizer recognizes a set of functions with fixed semantics. It finds
calls to them in a query, as it reads `a = b` as a join condition, and it adds
calls to them when it rewrites a plan, as it filters on `rand()` for a BERNOULLI
sample. A dialect registers one of its functions for each, and by doing so
promises that the function has exactly these semantics. A function registered
with different semantics gives wrong results. Presto's names are shown.

| Semantics | Registered with | Presto | How the optimizer uses it |
|---|---|---|---|
| `a = b` | `registerEquality` | `eq` | Finds join keys and equal columns, and derives filters across equal columns. Adds equalities when it decorrelates subqueries and plans graph patterns. |
| `a < b`, `a <= b`, `a > b`, `a >= b` | `registerLessThan`, `registerLessThanOrEqual`, `registerGreaterThan`, `registerGreaterThanOrEqual` | `lt`, `lte`, `gt`, `gte` | Computes a column's range of values from a filter. Adds bounds for loops, vector search and decorrelation. |
| Whether `a` and `b` differ, comparing NULL as a value; never NULL | `registerDistinctFrom` | `distinct_from` | Compares join keys whose NULLs must match each other. |
| Whether `x` is within `[low, high]` | `registerBetween` | `between` | Computes a column's range of values from a filter. |
| Logical NOT | `registerNegation` | `not` | Adds negated conditions, as for `NOT EXISTS` when it decorrelates a subquery. |
| Whether `x` is NULL | `registerIsNull` | `is_null` | Adds NULL checks when it decorrelates subqueries and simplifies joins. |
| Whether a string matches a SQL `LIKE` pattern | `registerLike` | `like` | Computes a range of values from a pattern with a fixed prefix, such as `'abc%'`. |
| An array element by index, or a map value by key; NULL when missing | `registerElementAt` | `element_at` | Finds the keys and elements a query reads, so a scan reads only those. |
| The same, failing when missing | `registerSubscript` | `subscript` | The same. |
| The number of entries in an array or map, as BIGINT | `registerCardinality` | `cardinality` | Adds a non-empty check when it moves a filter below `UNNEST`. |
| A pseudo-random DOUBLE in `[0, 1)` | `registerRandom` | `rand` | Adds the filter for a BERNOULLI sample. |
| Fails the query with a message when evaluated | `registerFail` | `fail` | Defers the error of a `VALUES` cell that failed to evaluate until the query reads the cell. |
| The number of rows in a group | `registerCount` | `count` | Answers counts from table metadata, and knows `count` returns 0 for empty input. |
| Any one value from the group | `registerArbitrary` | `arbitrary` | Carries a column through an aggregation when every row of a group has the same value, as when it decorrelates a subquery. |
| True if any input is true; NULL only for no rows or all-NULL inputs | `registerBoolOr` | `bool_or` | Computes whether any row matched when it decorrelates `EXISTS`. |
| Row number, rank with gaps, rank without gaps, within a window partition | `registerRowNumber`, `registerRank`, `registerDenseRank` | `row_number`, `rank`, `dense_rank` | Finds a filter or `LIMIT` on a ranking and plans a top-N per partition. Adds `row_number` to keep the top k matches of a vector search and one row per group when it decorrelates a subquery, and the ranks to pick the shortest paths in a graph query. |

`registerStatsAggregates` names the aggregates that compute column statistics
when a table is written: `min`, `max`, `count_if`, `approx_distinct`, and two
that measure data size and vector index size. The optimizer also uses `min` and
`max` to recognize those aggregates: both ignore duplicate inputs, and a fold of
one asks the connector for only the extreme partition value. A varchar column
gets its min and max from the internal functions `min_short_string` and
`max_short_string`, when every value is at most 20 bytes long.
[FunctionRegistry.h](../FunctionRegistry.h) gives the semantics of each.

`registerReversibleFunction` names a function whose two arguments can swap,
`f(x, y) = f(y, x)`, such as `plus` and `eq`, or a pair that swaps into each
other, `f(x, y) = g(y, x)`, such as `lt` and `gt`. The optimizer puts such
calls into one order when it builds them, so that `a = 1` and `1 = a` are the
same expression. An unregistered reversible function keeps both orders, and
the optimizer misses rewrites that match only one. A function registered as
reversible when it is not gives wrong results.

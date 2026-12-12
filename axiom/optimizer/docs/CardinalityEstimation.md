# Cardinality Estimation

This document describes how the optimizer estimates the number of rows each
node of a plan produces, and the statistics of its output columns. Physical
planning uses these estimates to order joins, choose between a broadcast and a
partitioned join, and decide where to aggregate partially.

`EstimateProvider` (`axiom/optimizer/EstimateProvider.h`) computes the
estimates bottom-up over the optimizer's node tree. It estimates each node
once, from the estimates of its inputs, and keeps the result.

## What an estimate holds

An `Estimate` has three parts:

- **cardinality**: the estimated row count, at least 1 when known.
- **maxCardinality**: the most rows the node can produce given what is known of
  its inputs, equal to `cardinality` when that is known. An aggregation emits
  at most its input rows whatever its keys' NDVs, so its bound is known even
  when its group count is not.
- **constraints**: the statistics of each column, as a `Value`:
  - **cardinality**: number of distinct non-null values (NDV)
  - **nullFraction**: fraction of values that are NULL
  - **min**, **max**: value range bounds
  - **trueFraction**: fraction of values that are TRUE, for a boolean

  A column without a constraint takes its base statistics from
  `Column::value()`.

**Unknown statistics propagate.** When a statistic an estimate needs is
missing, such as a join key's NDV, the result is unknown rather than a guess.
A filter with unknown selectivity has unknown cardinality; a join on a key with
unknown NDV has unknown cardinality.

**A column's NDV never exceeds the row count.** After estimating a node, the
provider caps each output column's known NDV at the node's cardinality.

## Where statistics come from

Leaves take their statistics from outside the plan:

- A **scan** from its connector: the table's row count and column statistics,
  or, after the `ESTIMATE_LEAF_STATS` pass, the connector's estimate after the
  filters it accepted (see [FilteredTableStats.md](FilteredTableStats.md)).
- **Values** from its rows: the number of rows it holds.
- A **loop's state**, read by a working table, from `estimateLoopState`. It
  estimates the loop's step three times starting from the anchor; when no
  round has more rows than the anchor, the state keeps the anchor's row count.

## Viewing estimates

`EXPLAIN (TYPE OPTIMIZED)` prints each node's estimate, from the
`ESTIMATE_LEAF_STATS` pass on. `EXPLAIN (TYPE EXECUTABLE WITH (detail =
'summary'))` prints them on the distributed plan. See
[DebuggingTips.md](DebuggingTips.md).

## Per-node estimation

| Node | Cardinality | Output column statistics |
|------|-------------|--------------------------|
| **Scan** | The connector's estimate, or the table's row count (see below) | From the connector |
| **Filter** | Input × selectivity | Narrowed by the predicates |
| **Project** | Input | Each expression estimated from its inputs |
| **Join** | Depends on join type and key NDVs | See [JoinEstimation.md](JoinEstimation.md) |
| **Aggregation** | Number of groups, or 1 without keys | Keys' NDVs capped at the group count |
| **Limit**, **TopN** | min(input, limit) | Input's |
| **RowNumber**, **TopNRowNumber** with a limit | min(input, partitions × limit) for `row_number` | Input's |
| **UnionAll** | Sum of inputs | Combined across legs |
| **Values** | Number of rows | — |
| **Unnest** | Input × 10 | Unnested columns from the elements, keys or values |
| **GroupId** | Input × number of grouping sets | Input's |
| **VectorSearch** | Up to k rows per query row | Input's |
| **EnforceSingleRow**, **TableWrite** | 1 | — |

Sort, Window, MarkDistinct, AssignUniqueId, EnforceDistinct, Exchange and the
remaining nodes pass their input's estimate through.

### Scan

A scan takes the connector's post-filter row count when the
`ESTIMATE_LEAF_STATS` pass recorded one. Otherwise:

- If the connector accepted filters, the rows they keep are unknown, so the
  cardinality is unknown.
- If it accepted none, the cardinality is the table's row count.
- Without a table row count, the cardinality is unknown.

A `TABLESAMPLE` rate scales the result. Filters the connector rejected sit in a
`Filter` above the scan.

### Filter

```
cardinality = input.cardinality × selectivity
```

`conjunctsSelectivity` computes the selectivity of the predicates and narrows
the constraints of the columns they test: a range predicate narrows the range
and scales the NDV. See [FilterSelectivity.md](FilterSelectivity.md).

### Project

A projection keeps its input's row count. Each output column takes the
statistics `ExprEstimator` derives for its expression from the input columns.
A boolean call, such as `a > 5`, gets the true fraction a filter on it would
keep.

### Join

The row count depends on the join type and on the NDVs of the join keys; an
unknown key NDV makes it unknown. A left or right join that emits each row of
its kept side exactly once, as when the other side's keys are unique, has the
kept side's row count. The join refines the key columns and the columns of the
side whose rows it may null-extend. See [JoinEstimation.md](JoinEstimation.md)
and its [quick reference](JoinEstimationQuickRef.md).

### Aggregation

A global aggregation produces one row. A grouped aggregation produces one row
per group:

```
numGroups = min(input.cardinality, Π groups(key))
groups(key) = key NDV, plus 1 when the key has NULLs
```

The group count is unknown when any key's NDV is. Each grouping key keeps its
range; its NDV is at most the group count. `ExprEstimator` estimates each
aggregate's output column from its arguments, so `min(x)` keeps `x`'s range.

A partial aggregation is estimated as the aggregation it was split from.

### Limit and TopN

```
cardinality = min(input.cardinality, limit)
```

The output columns keep the input's statistics, capped at the new row count.

### RowNumber and TopNRowNumber

A `row_number` with a limit keeps at most `limit` rows per partition:

```
cardinality = min(input.cardinality, numPartitions × limit)
```

The number of partitions is estimated like a group count. `rank` and
`dense_rank` keep every row tied at a rank within the limit, which this product
does not bound, so they keep the input's row count.

### UnionAll

```
cardinality = Σ input.cardinality
```

An unknown leg makes the sum unknown. `UnionConstraints::combine` combines each
output column's statistics across the legs: ranges unioned, null fractions
averaged by leg row count, and NDVs combined by inclusion-exclusion over the
legs' ranges.

**Combining NDVs.** The true output NDV is the size of the union of the legs'
value sets, between the largest leg NDV and their sum. The legs fold left to
right. Folding a leg with NDV `m` and range `[ml, mh]` into a running set with
NDV `n` and range `[nl, nh]` subtracts the values expected in both within the
overlap `[max(ml, nl), min(mh, nh)]`:

```
shared = overlapSize × (n / runRange) × (m / legRange)
```

This assumes values are uniform within each range and independent across legs.
Legs with disjoint ranges share no values, so their NDVs add: exact for the
common case of legs reading different partitions or time ranges. A leg without
an integer range contributes its full NDV and clears the running range.

### Unnest

```
cardinality = input.cardinality × 10
```

The fanout of 10 stands in for the average array or map size. Each unnested
column takes the statistics of the array elements, or map keys or values, it
comes from. An unnest that emits NULLs, for an empty value it keeps with a
marker or past the end of a shorter value, marks its columns nullable with an
unknown null fraction.

### VectorSearch

A search of rows finds up to `k` rows for each query row among the rows its
keys match; a search of indexes finds up to `k` rows for each pair of a query
row and a matching index. A left search keeps every query row.

## Assumptions and limitations

1. **Independence**: columns are independent unless join keys correlate them.
2. **Uniform distribution**: values are uniform within their range.
3. **No skew modeling**: hot keys and Zipf distributions are not modeled.
4. **Unnest fanout**: a fixed 10 regardless of actual array sizes.
5. **No average length tracking**: variable-length types (strings, arrays,
   maps) have no propagated average length, which affects memory and shuffle
   size estimates.
6. **NDVs shrink only by the cap**: a filter, join or limit that keeps a
   fraction of the rows leaves the NDV of a column it does not test unchanged,
   except for the cap at the new row count. Under the uniform and independence
   assumptions, the expected NDV is given by the coupon collector formula (see
   [v1/PayloadNdvScaling.md](v1/PayloadNdvScaling.md)), and the cap is within
   a factor of `1 / (1 − 1/e) ≈ 1.58` of it. The two differ most when the kept
   rows are close to the column's NDV, and agree when the kept rows are far
   fewer or far more.

## Related documentation

- [JoinEstimation.md](JoinEstimation.md): join cardinality and constraint
  propagation for all join types, with worked examples.
- [JoinEstimationQuickRef.md](JoinEstimationQuickRef.md): cheat sheet of the
  join formulas.
- [FilterSelectivity.md](FilterSelectivity.md): selectivity of comparisons,
  logical operators, IN and IS NULL.
- [FilteredTableStats.md](FilteredTableStats.md): connector statistics after
  the filters it accepts.
- [v1/CardinalityEstimationGaps.md](v1/CardinalityEstimationGaps.md),
  [v1/HistoryBasedOptimization.md](v1/HistoryBasedOptimization.md) and
  [v1/PayloadNdvScaling.md](v1/PayloadNdvScaling.md): the legacy optimizer's
  estimation gaps, sampling, history and payload NDV scaling.

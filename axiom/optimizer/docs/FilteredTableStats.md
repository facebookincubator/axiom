# Connector-Level Filtered Table Statistics

## Motivation

Queries on large Hive-partitioned tables typically filter on partition keys
(`ds`, etc.) to access a few partitions out of thousands. The optimizer needs
accurate cardinality estimates for filtered tables to produce good join plans.

The optimizer estimates the selectivity of a filter from column statistics:
NDV, min/max and null fraction from the connector's `ColumnStatistics`
(`conjunctsSelectivity`). That works when the connector provides per-column
statistics for the whole table, but a filter on partition keys selects a few
partitions whose statistics can differ widely from the table's.

A connector with access to partition-level metadata, such as the Hive
Metastore, can do better: resolve which partitions match the filter and
aggregate their statistics, without reading any data.

## Contract: one accept/reject point

`createTableHandle` is the single point at which a connector decides which
filters it takes over. Whatever it accepts is encoded in the returned table
handle (in whatever representation the connector chooses -- Hive uses
`common::Filter` subfield filters plus a `TypedExpr` remaining filter); whatever
it rejects is reported by index into the input `filters` (in
`rejectedFilterIndices`) for the optimizer to apply.

From that point the connector owns its accepted filters end-to-end: it applies
them at scan time and estimates their effect in `co_estimateStats`. The
optimizer estimates only the filters `createTableHandle` rejected. There is no
separate filter argument to `co_estimateStats` and no notion of rejected filters
in its result.

## Connector API: `TableLayout::co_estimateStats`

Defined in `ConnectorMetadata.h`:

```cpp
struct FilteredTableStats {
  bool isKnownEmpty{false};
  uint64_t numRows{0};
  std::optional<uint64_t> numRawInputRows;
  std::optional<float> numRawInputBytesPerRow;
  std::optional<uint64_t> numSplits;
  std::vector<ColumnStatistics> columnStats;
};

virtual folly::coro::Task<std::optional<FilteredTableStats>> co_estimateStats(
    ConnectorSessionPtr session,
    velox::connector::ConnectorTableHandlePtr tableHandle,
    velox::core::ExpressionEvaluator& evaluator,
    std::vector<std::string> columns,
    const FilterSelectivityEstimator& estimator) const;
```

The default implementation returns `std::nullopt`, meaning the connector does
not support stats estimation. Connectors opt in by overriding.

`isKnownEmpty` is an exact metadata result: the connector sets it only when the
accepted filters provably match no rows. An estimated `numRows` of zero does
not imply emptiness.

**Parameters:**
- `tableHandle` -- the connector reads its accepted filters from it, in whatever
  representation it stored them.
- `columns` -- names of table columns the optimizer is interested in. If the
  connector provides per-column statistics, it must return them for all
  requested columns in the same order (1:1), or return an empty `columnStats`
  vector if per-column stats are unavailable.
- `estimator` -- an optional shared helper (see below) for estimating filter
  selectivity and refined column statistics from column statistics. The
  connector may use it or estimate with its own logic.

**Return value:**
- `std::nullopt` -- connector does not support stats estimation (see
  [Without connector statistics](#without-connector-statistics)).
- `FilteredTableStats` -- `numRows` is the estimated row count after applying
  the filters the connector accepted into the handle. `numRawInputRows` is the
  count the scan reads to produce them, after metadata pruning;
  `numRawInputBytesPerRow` and `numSplits` size the scan. `columnStats` maps
  1:1 to `columns` (or is empty). `ConnectorMetadata.h` documents each field.

## `FilterSelectivityEstimator`

An optional helper offered to `co_estimateStats`, analogous to the
`ExpressionEvaluator` offered to a `DataSource`, so a connector need not
reimplement selectivity math. It has two entry points, keyed by column name:

- `estimate(std::vector<TypedExprPtr> filters, columnStats)` -- for filters the
  connector kept as `TypedExpr` (e.g. Hive's remaining filter).
- `estimate(F14FastMap<std::string, const common::Filter*> filters, columnStats)`
  -- for single-column filters the connector kept as `common::Filter` (e.g.
  Hive subfield filters).

Both return a `FilterEstimate { selectivity, columnStats }`: the fraction of
rows passing the filters and the refined per-column statistics of the surviving
rows. The default implementation, `StatsFilterSelectivityEstimator`, runs both
over the shared `SelectivityEngine` formula layer (range/IN/null selectivity and
constraint refinement in `SelectivityEngine.h`'s `detail` namespace), so the
two entry points and the optimizer's own `ExprCP` path share one implementation.
The estimator captures the optimizer's `QueryGraphContext` at construction and
restores it inside `estimate()` (under a lock) so a connector may call it from
another thread, e.g. its executor.

## Optimizer Integration

### Filters reach the connector before estimation

`PushdownAndPrunePass` offers each scan's conjuncts to the connector as they
reach it (`TableAccessHandle::buildScan`). The connector's table handle holds
the conjuncts it accepted; the ones it rejected become a `Filter` above the
scan, which the optimizer estimates like any other filter. The scan's
`TableAccessHandle` keeps the table handle, the accepted conjuncts as
`acceptedFilters`, and a column handle per column it reads.

### `EstimateLeafStatsPass`

The `ESTIMATE_LEAF_STATS` pass runs after filter pushdown and before physical
planning, when the `useFilteredTableStats` optimizer option is set (the
default). It calls `co_estimateStats` for every scan in the plan with the
scan's table handle, all concurrently through `folly::coro::collectAllRange`,
and passes one shared `StatsFilterSelectivityEstimator`.

For each scan whose connector returns statistics, it records on the scan's
base table:

- `numRows` as the post-filter row count, at least 1;
- `numRawInputRows`, `numRawInputBytesPerRow` and `numSplits`, with the row and
  split counts scaled by a `TABLESAMPLE SYSTEM` rate;
- the column statistics, as each column's NDV, min, max and null fraction.

When `isKnownEmpty` is set, it removes the scan and propagates the empty result
upward, replacing the subtree with an empty `Values` where the empty result
can propagate no farther.

Physical planning reads these through `EstimateProvider`.

### Without connector statistics

When the connector returns `std::nullopt`, or the pass does not run, the scan's
estimate depends on what the connector accepted:

- It accepted filters: the rows they keep are unknown, so the scan's
  cardinality is unknown.
- It accepted none: the scan's cardinality is the table's row count.
- The table has no row count: the cardinality is unknown.

## Hive-family Implementation

`LocalHiveTableLayout::co_estimateStats` reads the accepted filters from the
`HiveTableHandle` and estimates in two parts:

1. **Partition-key subfield filters** drive the base estimate. LocalHive matches
   them against per-partition metadata (row counts and column stats); a
   connector backed by a metastore fetches the matching partitions' statistics
   from it.
2. **The remaining accepted filters** -- non-partition single-column
   `common::Filter`s and the `TypedExpr` remaining filter -- are folded into the
   base estimate by the shared `HiveTableLayout::foldNonPartitionFilterStats`,
   which delegates to `connector::applyFilterEstimates`. That helper runs the
   provided `estimator` over the base column statistics, multiplies the
   selectivity into `numRows`, and overwrites the refined per-column fields.

`connector::applyFilterEstimates` is connector-agnostic (it takes column-name
-keyed filters, an optional remaining `TypedExpr`, and the table's `Column`s,
whose authoritative types let the estimator interpret bounds and filter values
as the right type), so a connector without partitions, which reads its filters from its own table
handle, reuses the same fold.

## Testing

- **`FiltersTest`** (`axiom/optimizer/tests/FiltersTest.cpp`): each filter case
  additionally lowers the same filters to `TypedExpr`, runs
  `StatsFilterSelectivityEstimator`, and asserts it agrees with the `ExprCP`
  `SelectivityEngine` on both selectivity and refined per-column statistics.
- **`FilteredTableStatsTest`**
  (`axiom/optimizer/tests/FilteredTableStatsTest.cpp`): end-to-end tests forcing
  the `co_estimateStats` path (`noFilter`, `dataFilter`, `partitionFilter`,
  `partitionAndDataFilter`), exact-empty plan rewrites, and timing metrics.
- **`partitionFold.sql`** (`axiom/optimizer/tests/sql/partitionFold.sql`):
  end-to-end result checks for exact-empty partition filters.

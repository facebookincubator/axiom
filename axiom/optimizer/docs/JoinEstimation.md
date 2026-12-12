# Join Estimation

This document describes how the optimizer estimates the rows a join produces
and the statistics of its output columns. `EstimateProvider` computes a
join's estimate from the estimates of its two inputs; the row count comes from
`JoinFanout`, the key statistics from `JoinConstraints`.

For a compact cheat sheet, see
[JoinEstimationQuickRef.md](JoinEstimationQuickRef.md).

## Inputs

A join has a left and a right input, zero or more equality keys
(`leftKeys[i] = rightKeys[i]`), and an optional filter. The estimate reads:

- `|L|`, `|R|`: the row counts of the inputs.
- `ndv(k)`, `nullFraction(k)`: each key's statistics from the input's
  constraints.
- The filter's selectivity (see [FilterSelectivity.md](FilterSelectivity.md)).

An unknown row count or key NDV makes the join's row count unknown.

## Matched rows

The estimate first counts the pairs of rows that match on the keys.

**Rows that take part.** A NULL key matches nothing, so only the rows whose
keys are all non-NULL take part:

```
fL = Π (1 - nullFraction(leftKey))
fR = Π (1 - nullFraction(rightKey))
```

A join that matches NULL keys as values (`nullAsValue`) has `fL = fR = 1`. A key
with an unknown null fraction counts as having no NULLs.

**Joint key NDV.** With several keys, a side's distinct key tuples are the
product of its keys' NDVs, capped at the side's rows that take part:

```
ndvL = min(Π ndv(leftKey),  |L| × fL)
ndvR = min(Π ndv(rightKey), |R| × fR)
```

**Matched pairs.** Under the uniform assumption, the side with fewer distinct
key tuples has each of them on the other side:

```
matched = (|L| × fL) × (|R| × fR) / max(ndvL, ndvR)
```

The formula is the same with the sides swapped. A join without keys pairs
every row with every row: `matched = |L| × |R|`.

**Filter.** The filter is part of the match condition, so it scales the
matches for every join type:

```
matched = matched × filterSelectivity
```

An unknown filter selectivity makes `matched` unknown.

## Output rows by join type

| Join type | Output rows |
|-----------|-------------|
| Inner | `matched` |
| Left | `max(matched, \|L\|)` |
| Right | `max(matched, \|R\|)` |
| Full | `max(matched, \|L\|) + max(matched, \|R\|) − matched` |
| Left semi filter | `min(\|L\|, matched)` |
| Right semi filter | `min(\|R\|, matched)` |
| Left semi project | `\|L\|` |
| Right semi project | `\|R\|` |
| Anti | `\|L\| − min(\|L\|, matched)` |
| Counting left semi filter | `min(\|L\|, \|R\|, matched)` |

A left or right join whose other input has at most one row per key emits each
row of its kept input exactly once, so its output is `|L|` (or `|R|`) whatever
the key NDVs.

**Upper bound.** The join's `maxCardinality` is the most rows it can emit
given the bounds of its inputs. When each row of an input appears at most once
in the output, as for the kept input of a semi or anti join, that input's
bound is the join's. Otherwise every pair may match: `maxL × maxR`, or for a
full join `max(maxL × maxR, maxL + maxR)`.

## Output column statistics

The output takes each input's column statistics, then refines the keys and the
null-extended columns.

**Inner join keys.** Only values present on both sides survive, so both keys
get the same statistics: the smaller NDV (assuming the smaller value set is a
subset of the larger), the intersection of the ranges, and no NULLs.

**Null-extended columns.** A left, right or full join pads the columns of a
side that may not match with NULLs. Such a column keeps its input's NDV and
range, and its null fraction rises by the share of output rows that are
padded:

```
nullFraction = share + (1 − share) × input.nullFraction
```

For the right columns of a left join, `share` is the left rows that match
nothing as a fraction of the output:

```
matchedFractionL = fL × min(1, ndvR / ndvL)
share = |L| × (1 − matchedFractionL) / outputRows
```

The right side's share in a right or full join is symmetric. The share is
unknown, so the null fraction is unknown, when the join has a filter, which the
key NDVs do not account for.

**Other columns** keep their input's statistics. Like every node's estimate,
each column's NDV is then capped at the join's output row count (see
[CardinalityEstimation.md](CardinalityEstimation.md)).

## Example

```
t(a, b): 1000 rows
  a: ndv=100, 10% nulls, range=[1, 200]
  b: ndv=500

u(x, y): 50 rows
  x: ndv=50, range=[50, 150]
  y: ndv=40
```

For `t JOIN u ON a = x`:

```
fL = 0.9, fR = 1
ndvL = min(100, 900) = 100
ndvR = min(50, 50) = 50
matched = 900 × 50 / 100 = 450
```

| Join type | Output rows |
|-----------|-------------|
| Inner | 450 |
| Left | max(450, 1000) = 1000 |
| Left semi filter | min(1000, 450) = 450 |
| Anti | 1000 − 450 = 550 |

For the inner join, `a` and `x` both get NDV 50, range [50, 150] and no NULLs.

For the left join, 45% of the left rows match (`0.9 × min(1, 50/100)`), so 550
of the 1000 output rows are padded: `x` and `y` get a null fraction of 0.55.

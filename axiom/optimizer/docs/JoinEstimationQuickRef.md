# Join Estimation Quick Reference

Formulas for a join's row count and output column statistics. For the
derivations and an example, see [JoinEstimation.md](JoinEstimation.md).

## Notation

| Term | Definition |
|---|---|
| \|L\|, \|R\| | Row counts of the left and right inputs |
| fL, fR | Fraction of each side's rows whose keys are all non-NULL: Π (1 − nullFraction(key)); 1 when NULL keys match |
| ndvL, ndvR | Joint key NDV: min(Π ndv(key), \|side\| × f) |
| matched | (\|L\| × fL) × (\|R\| × fR) / max(ndvL, ndvR) × filterSelectivity; \|L\| × \|R\| × filterSelectivity without keys |
| matchedFractionL | fL × min(1, ndvR / ndvL): fraction of left rows that match |
| matchedFractionR | fR × min(1, ndvL / ndvR): fraction of right rows that match |

Any unknown row count, key NDV or filter selectivity makes the result unknown.

## Output rows

| Join type | Output rows |
|---|---|
| Inner | matched |
| Left | max(matched, \|L\|) |
| Right | max(matched, \|R\|) |
| Full | max(matched, \|L\|) + max(matched, \|R\|) − matched |
| Left semi filter | min(\|L\|, matched) |
| Right semi filter | min(\|R\|, matched) |
| Left semi project | \|L\| |
| Right semi project | \|R\| |
| Anti | \|L\| − min(\|L\|, matched) |
| Counting left semi filter | min(\|L\|, \|R\|, matched) |

A left or right join whose other input is unique on the keys outputs \|L\| or
\|R\|.

## Output column statistics

| Columns | NDV | Null fraction | Range |
|---|---|---|---|
| Inner join keys (both sides) | min(ndv(leftKey), ndv(rightKey)) | 0 | Intersection |
| Right columns of a left or full join | Input | share + (1 − share) × input, share = \|L\| × (1 − matchedFractionL) / output rows | Input |
| Left columns of a right or full join | Input | share + (1 − share) × input, share = \|R\| × (1 − matchedFractionR) / output rows | Input |
| All other columns | Input | Input | Input |

The share is unknown when the join has a filter. Every column's NDV is capped
at the output row count.

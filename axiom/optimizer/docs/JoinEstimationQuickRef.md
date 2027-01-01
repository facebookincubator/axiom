# Join Estimation Quick Reference

Formulas for a join's row count and output column statistics. For the
derivations and an example, see [JoinEstimation.md](JoinEstimation.md).

## Notation

| Term | Definition |
|---|---|
| \|L\|, \|R\| | Row counts of the left and right inputs |
| fL, fR | Fraction of each side's rows whose keys are all non-NULL: Π (1 − nullFraction(key)); 1 when NULL keys match |
| ndvL, ndvR | Joint key NDV: min(Π ndv(key), \|side\| × f) |
| matched | (\|L\| × fL) × (\|R\| × fR) / max(ndvL, ndvR); \|L\| × \|R\| without keys |
| s | filterSelectivity: fraction of matched pairs the filter keeps, each independently |
| kept | matched × s |
| matchedFractionL | fL × min(1, ndvR / ndvL): fraction of left rows that match |
| matchedFractionR | fR × min(1, ndvL / ndvR): fraction of right rows that match |
| semiL | rowsL × (1 − (1 − s)^k), rowsL = min(\|L\| × matchedFractionL, matched), k = matched / rowsL |
| antiL | \|L\| − semiL; null-aware: (\|L\| × fL − semiL) × max(0, 1 − \|R\| × (1 − fR)) |
| semiR, antiR | Symmetric |

Any unknown row count, key NDV or filter selectivity makes the result unknown.

## Output rows

| Join type | Output rows |
|---|---|
| Inner | kept |
| Left | max(kept, \|L\|) |
| Right | max(kept, \|R\|) |
| Full | max(kept, \|L\|) + max(kept, \|R\|) − kept |
| Left semi filter | semiL |
| Right semi filter | semiR |
| Left semi project | \|L\| |
| Right semi project | \|R\| |
| Anti | antiL |
| Right anti | antiR |
| Counting left semi filter | min(semiL, semiR) |
| Counting anti | \|L\| − min(semiL, semiR) |

A left or right join whose other input is unique on the keys outputs \|L\| or
\|R\|.

## Output column statistics

| Columns | NDV | Null fraction | Range |
|---|---|---|---|
| Inner join keys (both sides) | min(ndv(leftKey), ndv(rightKey)) | 0 | Intersection |
| Mark of a left semi project join | — | 1 − (semiL + antiL) / \|L\|; true fraction semiL / \|L\| | — |
| Right columns of a left or full join | Input | share + (1 − share) × input, share = \|L\| × (1 − matchedFractionL) / output rows | Input |
| Left columns of a right or full join | Input | share + (1 − share) × input, share = \|R\| × (1 − matchedFractionR) / output rows | Input |
| All other columns | Input | Input | Input |

The share is unknown when the join has a filter. Every column's NDV is capped
at the output row count.

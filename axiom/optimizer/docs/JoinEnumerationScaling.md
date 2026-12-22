# Join Enumeration Scaling

*How the DPhyp join-order enumerator scales on a same-key join chain, and where
its greedy (GOO) fallback starts to matter.*

## The pathology

The stress case is an N-table chain joined entirely on **one key**:

```sql
SELECT count(*) FROM t1, ..., tN
WHERE t1.a = t2.a AND t2.a = t3.a AND ... AND t{N-1}.a = tN.a
```

All equi-predicates collapse into a single equivalence class, so transitive
closure turns the join graph into a **complete graph (clique)**, and every one
of the N! join orders has the **same estimated cost**. Tables must carry stats
(row count + column NDV) so that the join costs are known.

**DPhyp** (Moerkotte/Neumann 2008) is a memoized bottom-up DP over connected
subgraph / complement pairs. It has no pruning, so ties don't hurt it — but on a
clique the number of csg-cmp pairs is `3^N - 2^(N+1) + 1` ≈ **3^N** (vs
polynomial ~O(N^3) on a plain chain). Exponential, but far below N!.

## Fallback

`optimizer.dphyp_enumeration_budget` (default 100000) bounds the worst case.
DPhyp bails to a per-component DP/GOO fallback once it emits this many csg-cmp
pairs. Set to `0` for unlimited (full DPhyp, never falls back).

## Methodology

Driven through the Presto SQL CLI against the TestConnector with injected stats
(`t1..t20`, each 100k rows, column `a` NDV 100k). `Optimizing:` is the optimize
phase from `--print_timing`; `@mode/opt`, devserver — small per-N differences are
machine/build variance.

```bash
buck2 build @mode/opt fbcode//axiom/cli:presto_sql

# Generate test-connector tables with stats: t1..t20, each 100k rows, column `a`
# with NDV 100k, plus a repro.properties so the CLI's test connector loads them.
# The stats are essential: without NDV the join cost is unknown.
mkdir -p /tmp/chain
python3 - <<'PY'
import json, os
d = "/tmp/chain"
for i in range(1, 21):
    json.dump(
        {"name": f"t{i}", "numRows": 100000,
         "columns": [{"name": "a", "type": "BIGINT", "numDistinct": 100000,
                      "low": 1, "high": 100000, "nullFraction": 0.0}]},
        open(os.path.join(d, f"t{i}.json"), "w"), indent=2)
open(os.path.join(d, "repro.properties"), "w").write(
    "connector.name=test\ntables=*.json\n")
PY

# Run a same-key chain of N tables. `timeout` bounds each run.
run_chain() {  # $1 = N
  local N=$1 from="t1" where="t1.a = t2.a"
  for i in $(seq 2 "$N"); do from="$from, t$i"; done
  for i in $(seq 3 "$N"); do where="$where AND t$((i-1)).a = t$i.a"; done
  timeout 120 buck2 run @mode/opt fbcode//axiom/cli:presto_sql -- \
    --etc_dir /tmp/chain --catalog repro --num_workers 1 --num_drivers 1 \
    --print_timing \
    --query "EXPLAIN SELECT count(*) FROM $from WHERE $where" 2>&1 \
    | grep -oE "Optimizing: [0-9.]+[a-z]*"
}
for N in 3 4 5 6 8 10 14 20; do echo "N=$N: $(run_chain $N)"; done

# To disable the fallback (raw enumeration), prepend a SET SESSION statement to
# the --query so it runs before the EXPLAIN:
#   SET SESSION optimizer.dphyp_enumeration_budget = 0;
```

## Results — with the fallback (default)

| N  | DPhyp + budget |
|----|----------------|
| 3  | 0.33 ms        |
| 4  | 0.38 ms        |
| 5  | 0.41 ms        |
| 6  | 0.53 ms        |
| 8  | 1.86 ms        |
| 10 | 15.8 ms        |
| 14 | 80.4 ms (GOO)  |
| 20 | 89.7 ms (GOO)  |

`(GOO)` marks the greedy fallback; unmarked cells are full DPhyp enumeration.
Timing plateaus (~80→90 ms past N=14): the budget cap is hit and DPhyp falls
back to GOO. Below the cap (N=10, `3^10` ≈ 59k < 100k) it runs full DPhyp.

## Results — fallback disabled (raw enumeration)

`dphyp_enumeration_budget = 0` (unlimited DPhyp) isolates the enumeration
algorithm.

| N  | DPhyp (no budget) |
|----|-------------------|
| 4  | 0.35 ms           |
| 5  | 0.40 ms           |
| 6  | 0.51 ms           |
| 8  | 1.75 ms           |
| 10 | 15.8 ms           |
| 12 | 172 ms            |
| 14 | 1.99 s            |
| 16 | **22.9 s**        |

DPhyp (~3^N) grows a clean ~3^2 ≈ 9-11x per +2 tables (15.8 ms → 172 ms →
1.99 s → 22.9 s). It becomes intractable around **N=16-17**.

## Takeaways

- DPhyp is exponential on a same-key clique, but smooth and memoized: there is
  no tie-induced pruning cliff, and `3^N` stays tractable up to about 15 tables.
- It is not safe unbounded, which is why the budget falls back to GOO. The
  fallback matters from ~N=14.

# Fixed Point

*Loops: recursive queries and repeated graph paths, from the logical plan to
Velox; the `FixedPoint` / `WorkingTable` / `InvariantTable` /
`InvariantHashJoin` IR nodes, the invariants each pass must preserve, and what
is rejected.*

**Status:** recursive queries, repeated graph patterns and iterative
algorithms plan and run on one or more workers — see [Use cases](#use-cases)
and [Distributed execution](#distributed-execution). Nested recursion, multiple
recursive references per step of a loop that appends, and multiple fixed
points per execution fragment are rejected — see
[Not supported yet](#not-supported-yet).

## Introduction

Most SQL queries have linear logical chains: data flows from input sources to
output results. Iterative and recursive logic is historically uncommon, but
matters for newer workloads like graph and vector search.

A **fixed point** operator is a customizable for-loop:

```
delta = anchor();
result = delta;
while (!convergence(delta)) {
  delta = step(delta);
  result += delta;
}
```

Reaching `maxIterations` without `convergence` holding is an error unless the
loop asks for its current result — see invariant 5.

Three components describe it:

- **`anchor()`** — initializes the set.
- **`step(delta)`** — the loop body.
- **`convergence(delta)`** — decides when to terminate.

In practice a **recursion limit** bounds the loop. A loop can also
**replace** its state each iteration and return the last one, as PageRank
does, instead of appending every iteration's rows.

## Use cases

Graph and iterative work reaches the optimizer in two shapes, and each has
its own logical plan node:

- **A pattern:** which vertices connect to which, along which edges.
  `GRAPH_TABLE` states it declaratively, and a front-end turns it into a
  `GraphMatchNode` ([GraphTable.md](GraphTable.md)). Most of a pattern is
  joins; only a repeated subpath, such as `-[IS Knows]->{1,3}`, iterates.
- **A loop:** an anchor, a step, and a stop condition. `WITH RECURSIVE` states
  one, and a front-end that builds logical plans directly can too; either way
  it becomes a `FixedPointNode`. Iterative algorithms such as PageRank, connected
  components and k-means are loops too. A recursive query adds new rows each
  iteration; these refine the same rows instead: a rank per vertex, a
  component per vertex, a centroid per cluster.
  [FixedPoint-pagerank.md](FixedPoint-pagerank.md),
  [FixedPoint-connected-components.md](FixedPoint-connected-components.md)
  and [FixedPoint-kmeans.md](FixedPoint-kmeans.md) follow each from the
  logical plan to its distributed Velox plan.

| Use case | Logical plan | Optimizer IR | Velox |
| --- | --- | --- | --- |
| `WITH RECURSIVE` | `FixedPointNode` | `FixedPoint` over a `WorkingTable` | `FixedPointNode` |
| `GRAPH_TABLE` without repetition | `GraphMatchNode` | `Scan`, `Join`, `UnionAll`, `Filter`, `RowNumber`, ... | no loop |
| `GRAPH_TABLE` with repetition | `GraphMatchNode` | `Repeat`, lowered to `FixedPoint` | `FixedPointNode` |
| PageRank, connected components, k-means | `FixedPointNode` | `FixedPoint` with replaced state and a `convergence` | `FixedPointNode` |

```mermaid
%%{init: {"theme": "base", "look": "classic", "themeVariables": {"edgeLabelBackground": "#fcc3a3", "lineColor": "#270f36"}}}%%
flowchart TD
  CTE("WITH RECURSIVE (SQL)")
  ALG("PageRank<br/>Connected Components<br/>K-means")
  subgraph SQLPP["Presto SQL++"]
    SQLALG("Iterative algorithms")
  end
  GT("GRAPH_TABLE (SQL)")
  CY("Cypher")
  subgraph Logical["Logical plan"]
    LFP("FixedPointNode")
    LGM("GraphMatchNode")
  end
  subgraph IR["Optimizer IR"]
    REP("Repeat")
    IFP("FixedPoint")
    REL("Scan<br/>Join<br/>UnionAll<br/>Filter<br/>...")
  end
  subgraph Velox
    VFP("FixedPointNode")
    VREL("TableScanNode<br/>HashJoinNode<br/>FilterNode<br/>...")
  end
  CTE --> LFP
  ALG -.-> LFP
  SQLALG -.-> LFP
  GT --> LGM
  CY -.-> LGM
  LFP --> IFP
  LGM -- "repeated subpath<br/>(Translate pass)" --> REP
  LGM -- "fixed-length pattern<br/>(Translate pass)" --> REL
  REP -- "LowerRepeat pass" --> IFP
  IFP --> VFP
  REL --> VREL

  classDef input fill:#fcc3a3,stroke:#c76b98,color:#270f36
  classDef logical fill:#fcc3a3,stroke:#270f36,color:#270f36
  classDef ir fill:#f09f9c,stroke:#270f36,color:#270f36
  classDef velox fill:#c76b98,stroke:#270f36,color:#270f36
  classDef future fill:#fcc3a3,stroke:#c76b98,color:#270f36,stroke-dasharray:5 5
  classDef algorithm fill:#a8d5a2,stroke:#2e6b4f,color:#270f36
  class CTE,GT input
  class ALG,SQLALG algorithm
  class CY future
  class LFP,LGM logical
  class REP,IFP,REL ir
  class VFP,VREL velox
  style SQLPP fill:#fcc3a3,stroke:#c76b98,color:#270f36
  style Logical fill:#f09f9c,stroke:#c76b98,color:#270f36
  style IR fill:#c76b98,stroke:#632b6c,color:#270f36
  style Velox fill:#632b6c,stroke:#270f36,color:#fcc3a3
  linkStyle default stroke:#270f36
```

Two logical nodes keep each shape's intent. A `GraphMatchNode` carries the
graph and the whole pattern, so Translate can choose the tables each pattern
matches and hand the joins to join ordering and pushdown. A `FixedPointNode`
describes the loop itself, so there is nothing more declarative to keep.

The IR keeps a walk visible a little longer
([GraphTable-repetition.md](GraphTable-repetition.md)):

1. Translate lowers a repeated subpath to a `Repeat`, which names the walk's
   start, hop and end, and its hop bounds.
2. The passes up to `EstimateLeafStats` treat the `Repeat` as an operator over
   those inputs.
3. `LowerRepeat` turns it into a `FixedPoint` that starts from the side with
   fewer estimated rows.
4. From there on, physical planning, Emit and execution see one loop node for
   every use case.

## End-to-end mapping

A counter query:

```sql
WITH RECURSIVE counter(n) AS (
  SELECT 1                                -- anchor
  UNION ALL
  SELECT n + 1 FROM counter WHERE n < 10  -- step
)
SELECT * FROM counter;
```

It maps directly onto the loop above: the anchor is `SELECT 1`, the step is
`SELECT n + 1 WHERE n < 10`, the loop stops once an iteration adds no rows, and
the result is `{1, 2, … 10}`. Every fixed point the optimizer plans stops this
way; a partitioned loop stops once no worker's iteration adds rows (see
[Distributed execution](#distributed-execution)).

### 1. Logical plan

The self-reference is a `RecursiveReferenceNode`. There is no working table
yet — Translate introduces it.

```
- Project                                  (SELECT *)   -> n:INTEGER
  - FixedPoint[name=counter]                             -> n:INTEGER
    anchor:
    - Values (1)                                         -> n:INTEGER
    step:
    - Project n + 1
      - Filter n < 10
        - RecursiveReference[counter]                    -> n:INTEGER
```

### 2. Optimizer IR

The IR tracks internal details that change over time.

```
- FixedPoint[name=counter, maxIterations=1000] -> c01:INTEGER
  anchor:
  - Values -> c01:INTEGER
  step:
  - Project -> expr2:INTEGER
    expr2 := plus(c01, 1)
    - Filter -> c01:INTEGER
      predicate: lt(c01, 10)
      - WorkingTable[name=counter, readMode=latestDelta] -> c01:INTEGER
```

### 3. Velox plan

The delta / working-table representation becomes a state that outlives
iterations and is seeded from the anchor.

```
- ProjectNode                                        (SELECT *)
  - FixedPointNode[state=counter, maxIterations=1000]
      stateDeclarations:
        VectorStateDeclaration[counter, append=true]:
          - ValuesNode                               (VALUES 1)   <- seeds state
      plans (step):
        - ProjectNode  n + 1
          - FilterNode  n < 10
            - StateSourceNode[counter, delta=true]                <- latest delta
      convergence: stop when an iteration writes no rows
```

### Cross-layer correspondence

| Logical plan | Optimizer IR | Velox plan |
| --- | --- | --- |
| `RecursiveReferenceNode[counter]` | `WorkingTable[counter, latestDelta]` | `StateSourceNode(counter, delta=true)` |
| — | `InvariantHashJoin` probing an input | `HashTableStateDeclaration` + `StateHashJoinNode` |
| — | `InvariantTable` reading an input | `VectorStateDeclaration` + `StateSourceNode(delta=false)` |
| anchor branch | anchor branch | `VectorStateDeclaration(counter, append=true)` |
| — | `FixedPoint` without `convergence` | `ConvergenceConfig::whenDeltaEmpty(maxIterations)` |
| — | `convergence` with a gather `Exchange` | `ConvergenceConfig::converging` over the convergence's stages, whose last stage, after the gather, runs on worker 0 (the task with destination 0) and shares its verdict |
| — | `convergence` without one | `ConvergenceConfig::converging`: the plan runs on every worker |
| — | `Exchange` on the step's path from its `WorkingTable` | `PartitionedOutput` ending the producer's stage, `Exchange` reading it in the consumer's stage, recorded as the consumer's input |

`WorkingTableReadMode` also has an `kAccumulated` mode, which emits
`delta=false` — a read of the whole state rather than the last iteration's
output. Translate does not produce it; LowerRepeat does, for a step that drops
walks an earlier iteration already covers
([GraphTable-repetition.md](GraphTable-repetition.md#selectors)).

## Invariants

Each item below is one `VELOX_CHECK` in the `FixedPoint` or `WorkingTable`
constructor. Stated up front so they can be checked against rather than
inferred.

1. **Named state.** A `FixedPoint`'s name is non-null, and a `WorkingTable`
   references its fixed point by that name: the constructor rejects a branch that
   reads any state other than the one this fixed point binds. An orphan recursive
   reference with no enclosing fixed point is rejected in Translate.

2. **Each branch reads the state it should, with the state's own columns.** The
   anchor must read no recursive state at all; the step must read exactly this
   fixed point's state, through reads whose state columns are pointer-identical
   to the fixed-point output. A loop that appends reads its latest delta once
   in its step and once in its convergence, and may also read its accumulated
   rows; a loop that replaces its state may read it any number of times.
   `Node::requiredStates()` carries, per node, the recursive states that
   subtree needs an enclosing `FixedPoint` to provide, each mapped
   to what its reads present, the columns and the partitioning: the union of its
   inputs' entries, where a `WorkingTable` requires the state it reads and a
   `FixedPoint` satisfies the one it binds. The map is empty for a
   self-contained subtree, and the constructor checks presence *and* column
   identity with one lookup per branch instead of searching the subtrees. Two
   reads of one state that disagree on columns or partitioning are rejected
   where they meet. `Builder::make` primes the map once per node, so a shared
   subplan is walked once.

3. **Schema equivalence, not name equality.** Anchor and step output types must
   be equivalent in types and positions, not identical column ids. The step's
   final projection may allocate fresh canonical ids from the shared
   `NameAllocator`, so an identity check would spuriously fail.

4. **Recursive-state identity is explicit.** Each `WorkingTable` carries the
   fixed-point output as its `stateColumns` and presents them under its own
   fresh `outputColumns`, aligned by position, so two reads are distinct
   relations, as two scans of one table are. The anchor supplies the initial
   values through the positionally aligned `sourceColumns`. A pass may rewrite
   columns within a branch as long as it restores both boundary schemas before
   rebuilding the `FixedPoint`.

5. **Bounded.** `maxIterations >= 1`. A SQL recursive CTE carries no depth hint of
   its own, so it inherits the session `recursion_limit` (default 1000) as a
   safety cap; a shape with its own bound — a `1..5` hop pattern — sets
   `maxIterations` per node instead. `failAtBound` says what reaching the
   bound does: a recursive CTE fails rather than returning a partial answer,
   and an iterative algorithm may return its current state. Emit sets
   `errorWhenMaxIterationReached` from it.

6. **The state's placement holds across iterations.** A `WorkingTable`'s
   `partitioning` says where the state lives: gathered, hash-partitioned on
   some of its columns, or unspecified. When it is gathered or
   hash-partitioned, the anchor and the step arrive placed the same way, on
   their columns at the same positions, so every iteration finds the state
   where the read says it is. The read's partitioning travels to the
   `FixedPoint` in `requiredStates()`, next to its columns.

7. **Convergence.** A `FixedPoint` without `convergence` stops once an
   iteration adds no rows. `convergence`, when set, reads the state as the
   step does and outputs one BOOLEAN column; the loop stops once it is true.
   A step with an `Exchange` on its path from its `WorkingTable` has a
   `convergence`: workers that repartition rows must stop together. In a loop
   that replaces its state, the latest delta is the state.

8. **Loop-invariant rows arrive through inputs.** A subtree of the step or the
   convergence that reads no recursive state runs once, before the first
   iteration. The `FixedPoint` lists such subtrees as named
   `invariantInputs`, children after the anchor, the step and the
   convergence. The step and the convergence use each input once, through an
   `InvariantTable`, which reads its rows, or an `InvariantHashJoin`, which
   probes it as a hash table. Every leaf of the step and the convergence is a
   `WorkingTable`, an `InvariantTable` or an empty `Values`, so physical
   planning sees loop-invariant rows only through reads, and a read claims
   what Velox delivers: across workers, the placement of its input's plan;
   across drivers, rows spread arbitrarily. `Node::requiredInputs()` carries,
   per node, the inputs its subtree uses, with the columns and the placement
   each use relies on, and `Node::hasInlineLeaf()` says whether it has a leaf
   of another kind.

   A nested loop reads no recursive state of the loop around it: a query
   cannot nest recursion, and a graph pattern cannot read names from outside
   it. So the step and the convergence contain no `FixedPoint`; a nested loop
   runs once, as an input.

9. **A hash table finds every match.** An `InvariantHashJoin`'s input is
   placed so that each probe row finds its matches on its own task, each once
   across tasks: the input is whole on each task, the probe side is
   replicated on every task, or the two sides are partitioned on matching
   pairs of the join keys.

## What each pass does with a fixed point

In pipeline order:

- **Translate** — lowers a recursive CTE into `FixedPoint(anchor, step)`, and
  each recursive reference into a latest-delta `WorkingTable` with fresh
  columns. A loop that replaces its state carries its mode, its convergence,
  what reaching its bound does, and its key: the `keyColumns` a
  `FixedPointNode` in replace mode declares, which the plan's producer
  guarantees, as a graph's definer guarantees its keys
  ([GraphTable.md](GraphTable.md)). Every read of the state reports the key as
  a unique key. It makes every maximal subtree of the step
  and the convergence that reads no state an input (invariant 8). Inside a
  subquery's body, which can reference the columns of the row it is evaluated
  for, only leaves become inputs. It lowers a graph pattern's fixed-length
  parts into joins and each repeated subpath into a `Repeat`.

- **Decorrelate** — turns each subquery into joins, and then makes the
  subtrees of a loop's branches that now read no state and reference nothing
  outside them inputs of the loop, so they run once.

- **LimitAndOrder** — treats `FixedPoint`, `WorkingTable`, `InvariantTable`
  and `InvariantHashJoin` as limit barriers: a `LIMIT` or an ordering above the
  loop stays above it. An input is optimized as any subtree is.

- **PushdownAndPrune** — keeps a filter above the loop above it, since a filter
  on the seed rows can drop rows they lead to that the filter accepts (first
  version; see [Follow-ups](#follow-ups)). Inside each branch, the convergence
  included, pushdown and pruning work as usual, and the pass restores each
  branch's output columns before rebuilding the `FixedPoint` (invariant 4). The
  branches report no non-null columns, so outer-join reduction keeps a
  null-padded seed row whose descendants become non-null through `coalesce`.
  Here and in Translate and EstimateLeafStats, a step or a convergence that
  simplification leaves reading no state fails the query: it is a mistake in
  the plan. A deterministic filter above an `InvariantTable` moves into the
  input it reads, so it runs once, and each input produces only the columns
  its use reads.

- **EstimateLeafStats** — `FixedPoint` and `WorkingTable` report unknown
  cardinality, so a join cluster that reads a loop keeps its written join shape
  at that boundary (first version; see [Follow-ups](#follow-ups)).

- **LowerRepeat** — after `EstimateLeafStats`, turns each `Repeat` into a
  `FixedPoint` that starts from the side with fewer estimated rows
  ([GraphTable-repetition.md](GraphTable-repetition.md)), with the walk's edges
  as an input.

- **PlanPhysical** — plans the anchor with the query's workers, and the step
  with the query's drivers per task. A step's driver-level planning adds the
  local exchanges it needs, as for any subtree. Velox runs the last plan of a
  `convergence` on one driver, so PlanPhysical plans that plan for one: the
  whole `convergence` of a loop on one task or over a replicated state, and in
  a partitioned loop the part after its gather. With several workers it places the loop as
  independent loops, as one partitioned loop, or with its state replicated on
  every worker — see [Distributed execution](#distributed-execution). A partitioned loop plans its
  `convergence` with the query's workers, split at a gather into per-worker
  partial results and a verdict on one task. A partitioned loop without one
  gets `count(*) = 0` over the latest delta: each worker counts its rows, and
  the counts are gathered and added up on one task. A query whose function
  registry lacks `count` or equality fails.

  PlanPhysical places the inputs before it plans the step, as the loop runs:
  gathered for a loop on one task, whole on each task for independent loops,
  and as planned for a partitioned loop or a replicated state, spread over the
  loop's tasks when the plan ends on fewer. The step's reads claim those
  placements. Each exchange between workers the step puts over a read, such
  as a partitioned loop's repartition of a join input on its key or a
  broadcast of a small one, and each join of two reads, then moves into an
  input, so it runs once: the read in its place claims what it delivered, and
  the plan above stays valid. Last, a join that
  `Join::canBuildLoopInvariant` accepts, whose right input is a read placed as
  invariant 9 requires, becomes an `InvariantHashJoin`.

- **Emit** — emits `ConvergenceConfig::whenDeltaEmpty(maxIterations)` for a
  fixed point without `convergence`: Velox stops on the row count of the delta
  it already holds. Emit cuts the step into stages at each `Exchange` between
  workers, and the `convergence` the same way. Each stage records the
  exchanges it reads and the stage that produces each, so a stage can read
  several, as a k-means update does when it joins the centroids with a
  separately shuffled map of them. Emit passes the stages to Velox as a
  `MultiStagePlan` for the body and for the convergence. A convergence with a
  gather runs its stages before the gather on every worker and the last one
  on worker 0, which shares its answer; the convergence of a loop on one task
  runs there (`ConvergenceConfig::converging`). Over a replicated state,
  worker 0 runs the convergence over its own copy and shares its answer, and
  only worker 0 emits the output (`FixedPointNode::outputOnWorkerZero`).
  PlanPhysical placed every exchange, and Emit translates them. Emit declares
  the state append or replace as the fixed point's mode says, and emits each
  `WorkingTable` as its own `StateSourceNode`. An exchange across the drivers
  of a task stays inside its stage as a `LocalPartition`. The runner gives each
  iteration's plans the query's drivers per task
  (`FixedPointOptions::iterationMaxDrivers`).

  A fixed point's fragment takes its type from its anchor alone, since the step
  and the convergence run in sub-tasks of the anchor's tasks:
  - a source fragment when the anchor scans a table;
  - a single-task fragment when the anchor is gathered;
  - a fixed-width fragment when the anchor is repartitioned.

  Velox delivers splits to a fixed point's initial plans and to the nodes above
  the loop, and each input becomes a state's initial plan, run once before the
  first iteration. Emit translates each use of an input: an `InvariantTable`
  into a `VectorStateDeclaration` read by a `StateSourceNode`, and an
  `InvariantHashJoin` into a `HashTableStateDeclaration` probed by a
  `StateHashJoinNode`.

## Distributed execution

With several workers, PlanPhysical places a fixed point in one of three ways.

- **Independent loops.** The loop runs on the tasks that run its anchor, each
  over its own anchor rows. Every input of the loop is placed whole on each of
  those tasks: broadcast when the anchor is spread over several tasks,
  gathered when it is on one. Each loop runs on its
  own and stops when its own delta is empty. The state read is gathered when
  the anchor is, and unspecified otherwise. This is correct when the loop has
  no `convergence`, which decides on the whole state, and each row of the step
  derives from one row of the recursive state, which holds when the state
  flows only through:
  - filters, projections and unnests;
  - inner joins;
  - outer, semi and anti joins, on the side whose rows they keep.

  A join of two reads of the state combines two of its rows. A loop that is
  not correct as independent loops, and cannot be partitioned, runs on one
  task.
- **One partitioned loop.** The step is planned with the query's workers, and
  repartitions rows across them. The workers run in lockstep and stop
  together, on the loop's `convergence`, or once no worker's iteration adds
  rows when it has none.
- **One loop with the state replicated on every worker.** The anchor is
  broadcast, every read of the state holds all of it, and the step is planned
  with the query's workers; its output is broadcast for the next iteration
  unless it is replicated already. Worker 0 evaluates the `convergence` over
  its own copy of the state and sends the verdict to the other workers, and
  only worker 0 emits the loop's output. In k-means, each worker sums the
  points it scanned by cluster and shuffles the sums to each cluster's owner,
  and the owner broadcasts the cluster's new centroid
  ([FixedPoint-kmeans.md](FixedPoint-kmeans.md)).

PlanPhysical partitions the loop when it cannot run as independent loops,
because its step is not row-local or it has a `convergence`, or when its step
joins the state with an input that does not fit `broadcast_size_limit`, the
limit a join's build side must fit to be broadcast. The loop is placed by the
keys the step first needs: the state's keys in its first join, including a join
that probes an input's hash table, or the grouping keys of its first
aggregation, which must read only the state's columns. Where the step reads
the state more than once, the search follows the read of the latest delta,
which becomes the next state, rather than a read of the accumulated rows.

- The anchor is repartitioned on those keys, evaluated over its columns. That
  also puts the loop on as many tasks as the step's repartitions have
  partitions, which the loop's body plans must share.
- When every key is a state column, the state stays hash-partitioned on them:
  the `WorkingTable` claims that partitioning, the step's first operation finds
  the state in place, and the step's output is repartitioned on the keys for
  the next iteration.
- Otherwise, as for a key like `r.n + 1`, the `WorkingTable` claims no
  partitioning, and the step repartitions the delta on the key it computes.

Either way, the usual rules repartition only what the step's operations need:
an input on a join's key, for one, which then moves into the input. PlanPhysical keeps independent
loops, or gathers the anchor for a step that is not row-local, when:

- the step has no such keys; or
- the planned step would move the state other than by a standard hash, since
  the loop's body plans then would not share one width.

These rules are fixed rather than costed (first version; see
[Follow-ups](#follow-ups)).

PlanPhysical also plans a loop that replaces its state with the state
replicated, when the step moves rows between workers. When a partitioned loop
also plans, or the loop could run as independent loops on several tasks, the
state and every input the step broadcasts must also fit
`broadcast_size_limit`, and when both a partitioned loop and a replicated state
plan, PlanPhysical keeps the one whose step and convergence move fewer bytes
per iteration, the partitioned loop on a tie. Independent loops run on the
tasks that run the anchor, so they use several tasks only when the anchor is
not on one task. Otherwise the loop would run on one task, which holds the
whole state and every input of the step. A replica holds the state and its
share of the inputs, so it needs no more memory than that task, and the state
is replicated whatever its size. Connected components keeps its partitioned
loop; PageRank and k-means get a replicated state. Planning the step over a
replicated state follows these rules:

- An operator over replicated inputs runs on each worker over all the rows,
  and its output is replicated.
- A join of a replicated input with a scattered one runs where the scattered
  rows are when each output row is tied to one scattered row
  (`Join::canBroadcastBuild`, `Join::canBroadcastProbe`); otherwise the
  scattered input is broadcast too.
- A union of replicated and scattered inputs broadcasts the scattered ones.
- A replicated relation is never repartitioned or gathered, which would count
  its rows once per worker.

The replicas need not be identical: they can differ in the last bits of
floating-point values and in the order of their rows. The logical plan's
producer guarantees that the step and the convergence give the same result
whatever order they read the state in.

A fixed point's output is the anchor's rows and the step's, so it is
partitioned as their union is: on the state's keys when the state is
hash-partitioned, gathered when it is gathered, and unspecified otherwise. A
replicated state is emitted on worker 0 only, so its output claims no
placement.

A distributed loop's tasks are peers: each reads the others' shuffles every
iteration, and worker 0's verdict reaches the others through the
application's `FixedPointOptions::publishVerdict` and `awaitVerdict`.
LocalRunner gives each task of the stage one split per task of the stage on
the `FixedPointNode`, and carries the verdict in memory.

## Not supported yet

Each of these is rejected with a specific error.

- **Multiple recursive references in a loop that appends (non-linear
  recursion).** A step with two references would compute `delta ⋈ delta`. The
  SQL standard and PostgreSQL reject a recursive reference appearing more than
  once; DuckDB evaluates
  `(delta, delta)`. Semi-naive evaluation assumes a single linear reference, so
  both the semantics and the delta-iteration strategy are undecided. The
  optimizer also accepts logical plans built without the SQL parser, so
  Translate rejects a step with two references. A loop that replaces its
  state reads the whole previous state, and two reads are a self-join of it.

- **Nested recursion and multiple fixed points per fragment.** Translate
  rejects a fixed point inside another's step, and Emit rejects two fixed
  points that would run as one fragment's loop. Both are limits of those
  passes: each loop's state has its own name throughout the IR and the Velox
  plan. A fixed point inside another's anchor plans.

## Follow-ups

- **Spreading an input over a loop's tasks.** A loop over all workers runs its
  body on every one of its tasks, so PlanPhysical spreads an input whose plan
  ends on one task with an arbitrary exchange before it plans the step. When
  the step then repartitions or broadcasts the read, that exchange moves into
  the input and replaces the spread. Join planning has no rule that a leaf
  run on the tasks of its stage, which is why the spread is placed ahead of
  the step's need. With that rule, a read on fewer tasks than its stage would
  get an exchange only where nothing above it asks for a specific one.
- **Estimates for loops.** `FixedPoint` and `WorkingTable` report unknown
  cardinality, so joins above a loop keep their written order. A loop's size
  can be estimated from its step: each iteration's rows times the step's join
  fan-out, summed over the iterations that `maxIterations`, or a depth filter
  in the step, allows. The estimate serves every loop, recursive or graph.
- **Filters into the loop.** A filter above the loop stays above it. A filter
  on columns the step passes through unchanged gives the same answer for a row
  and for every row derived from it, so it can also apply inside the anchor
  and the step.
- **Costing a loop's placement.** PlanPhysical partitions a loop by fixed
  rules, on the keys the step needs first. A cost model can weigh one shuffle
  per iteration against broadcasting a join input or gathering the anchor, and
  choose the keys.
- **Keys with fewer values than workers.** A partitioned loop runs the rows of
  each value of its keys on one worker. K-means over a few groups, such as a
  few partitions of a table, then runs on one worker per group, and the other
  workers stay idle. Replicating the state would use every worker, but each
  worker would hold the whole state instead of its group's, and each iteration
  would broadcast the whole state. PlanPhysical compares the two loops only on
  the bytes they move per iteration. Choosing well needs a cost model that
  weighs:
  - the work each iteration spreads over the workers each loop uses;
  - the memory each worker holds, under a per-worker limit;
  - how many values the keys take in every iteration, which the anchor alone
    does not tell: a walk from one vertex starts with one value and reaches
    many.
- **Drawing a fixed point's plans.** `MultiFragmentPlanDotPrinter` draws a
  `FixedPointNode` as one node, without its states, body plans or
  convergence, and `LogicalPlanDotPrinter` does not draw a `FixedPointNode` or
  a `RecursiveReferenceNode` at all. Drawing the loop inside its fragment, one
  box per body plan with the exchanges between them, shows where a loop's rows
  move between workers each iteration.
- **A broadcast value and a shuffle in one fragment.** A body fragment reads
  at most one exchange. PageRank's new rank needs both the rank arriving
  through the shuffle and a total over all workers that arrives through a
  broadcast, so the fragment that computes it cannot read both. Replicating the
  state on every worker avoids this for a state that fits a broadcast (see
  below); for a larger state, PlanPhysical needs a rewrite that sends both
  through one exchange
  ([FixedPoint-pagerank.md](FixedPoint-pagerank.md#distributed-execution)):
  - Cross join the broadcast value with the input that is already in place,
    and send the result through the shuffle with the other input.
  - Plan a left join whose sides each have one row per key as an aggregation
    by the key over their union.

  The second step needs the state to have one row per key. A
  `FixedPointNode` in replace mode declares that key in `keyColumns`: in every
  iteration, the state has at most one row per key, and no key column is null.
  The plan's producer guarantees this, as a graph's definer guarantees its
  keys ([GraphTable.md](GraphTable.md)). Translate needs to carry the key into
  the IR for this rewrite to rely on it.
- **Estimates for a replaced state.** In replace mode, a read of the state
  sees the anchor's rows in the first iteration. The state keeps that many
  rows in every iteration when a path leads from the step's output down to a
  read of the state through projections, the kept side of a left join whose
  other side is unique on the join keys, and a cross join whose other side
  has exactly one row; filters, inner joins with a unique other side, and
  grouped aggregations keep at most that many. PageRank, connected components
  and k-means all qualify. Estimating each read as the anchor's output lets
  PlanPhysical choose a join's build side in the step, and decide whether the
  state fits a replica on every worker.
- **The stop decision carried by the step's shuffle.** A partitioned loop
  gathers each worker's part of the convergence on worker 0 and sends the
  verdict back every iteration. The next iteration's first fragment can
  compute the same partial results instead, and send them with a NULL key
  through its shuffle, which copies such rows to every worker. Each worker
  then decides by itself, one iteration later, with no gather. Connected
  components, which runs about as many iterations as the graph's diameter,
  gains the most.

## Tests

Plan shape and results are tested at different levels:

- **Plan shape:** `PlanMatcher` tests check each placement, on one worker and
  on several: independent loops, a loop on one task, and partitioned loops with
  their body plans and convergence. They also check every rejection in
  [Not supported yet](#not-supported-yet). `FixedPointTest.cpp` covers
  recursive queries and PageRank, connected components and k-means, and
  `GraphTableTest.cpp` covers repeated graph patterns.
- **Results:** the `.sql` files and `FixedPointTest.cpp` check each query's
  rows, so a placement that computes the wrong rows fails there.
  - `fixedPoint.sql` covers recursive queries. It runs each query distributed
    and compares the rows with DuckDB running the same query.
  - `graphTableRepetition.sql` covers repeated graph patterns. It runs each
    query twice, single-node and distributed, and checks the rows listed with
    the query (DuckDB cannot run `GRAPH_TABLE`).
  - `FixedPointTest.cpp` runs PageRank, connected components and k-means
    single-node and distributed, and checks their rows against answers
    computed by hand.

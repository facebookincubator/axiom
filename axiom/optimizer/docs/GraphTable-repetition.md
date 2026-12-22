# Graph Queries — Repetition

*How the optimizer plans a repeated edge pattern such as `-[IS Knows]->{1,3}`,
or a repeated subpath: the `Repeat` node, each pass's rule for it, and its
lowering to a `FixedPoint`. Patterns without repetition are in
[GraphTable-lowering.md](GraphTable-lowering.md); the loop itself is in
[FixedPoint.md](FixedPoint.md).*

## Walks

`-[e]->{m,n}` matches a walk of between m and n edges. In `WALK` mode, the
default, a walk may visit a vertex or an edge more than once, and walks that
differ only in their edges are distinct matches:

```sql
SELECT * FROM GRAPH_TABLE (social
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows]->{1,3} (b IS Person)
  COLUMNS (b.name AS name))
```

returns one row for each walk of one to three `Knows` edges from Alice.

A condition inside the edge pattern applies to each hop:
`-[k IS Knows WHERE k.since > 2020]->{1,3}` walks only over edges since 2020.
Outside its pattern, `k` stands for one value per hop, an array.

A walk of zero hops ends at the vertex it starts from: with `{0,n}`, the
patterns on either side of the repetition also match one vertex. A repetition
`{1,1}` is a plain edge.

## The Repeat node

`Repeat` returns one row per walk of between `minHops` and `maxHops` hops from
a row of `start` to a row of `end`:

| Field | Meaning |
|---|---|
| `start`, `hop`, `end` | The three inputs: the path's patterns before the repetition, joined, with their predicates; one repetition of the repeated pattern, filtered by its conditions; the path's patterns after it. `end` is null when the walk ends at a row of `start`. |
| `startKeys` | The identity of the vertex the walk leaves from, over `start`. |
| `hopSourceKeys`, `hopDestinationKeys` | The identities of the vertex a hop leaves from and the one it reaches, over `hop`. |
| `endKeys` | The identity of the vertex the walk reaches, over `end`, or over `start` when `end` is null. |
| `minHops`, `maxHops` | The bounds, with `0 <= minHops <= maxHops`. Exactly one hop, `{1,1}`, is a plain join. `maxHops` is unset for no upper bound, which requires a `selection`. |
| `outputColumns`, `sourceColumns` | The outputs and the columns they carry, by position. A column of `start` or `end` keeps its identity; `sourceColumns` is empty when every output is a column of `start` or `end`. A column of `hop` gives a fresh output: an array of its values on the walk's hops, from start to end, or, with `maxHops` of at most 1, its value, NULL for a walk of zero hops. |
| `hopCount` | Optional: the output that holds the walk's number of hops. |
| `selection` | Optional: the walks a selector above keeps, which lets the loop drop the rest (see [Selectors](#selectors)). |

The four key lists line up by position, as a join's keys do. Like a join's
keys, they are expressions over the inputs' columns.

**Identity.** Two vertex tables can hold the same key, so the identity a walk
follows includes the table ID wherever its vertices can come from more than
one table: as the ID column where it varies, or as a literal. Otherwise it is
the key alone. The tables counted are those a hop can leave from or reach, and
the start's and end's, which a walk of zero hops compares directly.

**Narrowing.** A walk leaves from a table a hop leaves from and reaches a table
a hop reaches. With `minHops` of 0, the start may also match any table the end
can, and the end any table the start can.

**Ends.** A walk's endpoints do not fold into the hop: the hop's relation
carries both end identities, and each endpoint keeps its own relation, or
reads its identity from another edge it folds into.

**Empty hop.** A `Repeat` whose hop is empty keeps only its walks of zero hops:
it is empty when `minHops` is above 0, and becomes `{0,0}` otherwise.

**Zero hops.** A walk of zero hops ends where it starts, so a repetition of
`{0,0}` lowers to its ends joined on their identity, with the names inside it
NULL. A repetition with `minHops` of 0 whose hop matches no table lowers the
same way.

## Repeated subpaths

A repeated subpath repeats a pattern with several elements, with a condition
that can read any of them:

```sql
MATCH (a IS Person WHERE a.name = 'Alice')
  ((x IS Person) -[IS Knows]-> (y IS Person) WHERE x.id < y.id){1,3}
  (b IS Person)
```

walks one to three `Knows` edges from Alice, each to a person with a larger
id. The first `x` is `a`, each repetition's `y` is the next one's `x`, and the
last `y` is `b`.

Its `Repeat` has the subpath's patterns, joined and filtered with their
conditions and the subpath's, as the hop. A hop leaves from the identity of the
subpath's first vertex and reaches that of its last. The patterns inside bind
elements of their own, which no join outside the walk reads, and the start and
end narrow to the tables of those two vertices as they do to a repeated edge's
ends. The subpath starts and ends with a vertex pattern, so repetitions meet at
a vertex.

## Optional subpaths

An optional subpath `( ... )?` matches its patterns once or not at all. Its
names stand for one element, or NULL when it matches zero times:

```sql
MATCH (a IS Person WHERE a.name = 'Alice')
  ((x IS Person) -[IS Knows]-> (m IS Person))? (v IS Person)
  -[IS Knows]-> (b IS Person)
COLUMNS (b.name AS reached, m.name AS via)
```

returns whom Alice knows, with `via` NULL, and whom they know, with `via` the
person in between. Both matches count, so a vertex reachable both ways appears
twice.

It lowers as a repeated subpath `{0,1}`, and its `Repeat` also outputs the
hop's columns, which the names inside it read. The subpath's condition filters
the hop, so it limits only the matches of one hop. A condition outside the
subpath that reads its names stays above the `Repeat`, since the names are NULL
for a walk of zero hops.

## Group variables and path length

A name inside a repetition stands for one element per hop, so a property read
outside it is an array of the values on the walk's hops, in order from start
to end, empty for a walk of zero hops:

```sql
MATCH (a IS Person WHERE a.name = 'Alice')
  ((x IS Person) -[IS Knows]-> (m IS Person)){1,3} (b IS Person)
COLUMNS (b.name AS b, m.name AS path)
```

returns whom Alice reaches and the people the walk passes through, such as
`('Dave', ['Bob', 'Carol', 'Dave'])`. The match's `WHERE` reads the name the
same way, as a ROW of arrays: `WHERE cardinality(m.name) = 2` keeps the walks
of two hops. The `Repeat` outputs an array for each property the outputs and
the match's `WHERE` read.

`path_length(p)` adds to the edges outside repetitions the edges on each walk's
hops: the walk's hop count times the edges in one hop. Each `Repeat` outputs
its hop count, which pruning drops when nothing reads it.

## Where the Repeat sits

The lowering joins every connection except the repeated patterns. The rest of
the pattern then falls into connected groups. Each repeated pattern becomes a
`Repeat` from the group that holds its `from` vertex to the group that holds
its `to` vertex, which merges the two:

- In `(a) -[k]-> (x) -[e]->{1,3} (b)`, the start is `a ⋈ k ⋈ x`, so the
  predicates on `a` and `k` shrink the start before the loop runs.
- When both ends are already in one group, as in `(a) -[e]->{1,3} (a)`, the
  `Repeat` has no end: the walk only has to finish at `a`.
- A path with two repetitions nests: the second `Repeat`'s start holds the
  first.
- A selector over a path with repetition limits the joined rows, as it does
  for a path without one, ordering them by length (see
  [Selectors](#selectors)).

## Selectors

A selector other than `ALL` keeps a few walks per pair of endpoints, and on a
graph with cycles the walks grow exponentially with their hops. So each
`Repeat` of a path with such a selector carries a `selection`, which says
which walks the `Repeat` must return. Walks that output the same values of
the start's and end's columns form a group, and from each group it returns at
least:

- `walks`, for `ANY k`, `ANY SHORTEST` and `SHORTEST k`: k walks with the
  fewest hops;
- `lengths`, for `ALL SHORTEST` and `SHORTEST k GROUPS`: every walk whose hop
  count is among the group's k smallest.

The selector above stays exact by itself. The walks of a group extend to
paths that differ only in the walk, whose lengths order as the walks' hop
counts, so the paths the selector keeps go through walks the `Repeat`
returns. Nothing between the two reads a walk's hops: term predicates outside
a repetition cannot read its names, and `path_length` appears only in
`COLUMNS`.

LowerRepeat meets the selection by pruning at every hop. A walk's **search
state** is the columns it carries, its current vertex, and
`min(hops, minHops)`. Walks with one search state extend to the same ends with
the same added hops, so of the walks a state holds, those with the fewest hops
are the ones a group needs. The hop count is part of the state while it is
below `minHops`: with `{2,}`, a one-hop walk to a vertex cannot stand in for a
two-hop walk to it.

The step reads the latest walks as before, and also the walks accumulated so
far, a second read of the state. With a selection of k, it keeps a new walk
when:

- `walks`: its rank among this iteration's walks with its search state, plus
  the number of earlier walks with that state, is at most k;
- `lengths`: fewer than k distinct hop counts reached its search state in
  earlier iterations.

For k = 1, a `RowNumber` keeps one new walk per state, and an anti-join drops
the states earlier walks reached. For k > 1, `walks` ranks the new walks and
left-joins them with a count of the earlier walks per state, and `lengths`
keeps the states with k earlier hop counts for the anti-join. The joins
compare NULL as a value: otherwise a NULL carried column would never match,
and the walks from its row would never stop. A state holds at most k walks,
or the walks of k hop counts, and there are finitely many states, so the step
runs out of new walks and the loop ends without a bound on hops.

That is what lets a repetition have no upper bound: `*`, `+` and `{m,}` are
accepted under a selector other than `ALL`, the only place the parser allows
them with path mode `WALK`.

With several workers, a step that reads the state twice is not row-local, so
the loop is one partitioned loop
([FixedPoint.md](FixedPoint.md#distributed-execution)). PlanPhysical
partitions the state on the walk's current vertex, the key of the hop's hash
table. The vertex is part of the search state, so all walks with one search
state, earlier or new, are on one worker, and the pruning sees all of them.
The step joins the accumulated walks before it ranks the new ones: each
iteration shuffles the new walks once, on the vertex they reach, and the
accumulated walks stay where they are.

## Path modes

A path mode constrains the whole path: `TRAIL` repeats no edge, `ACYCLIC` no
vertex, and `SIMPLE` no vertex except that the first and the last may be
equal. Without repetition, the mode is one inequality per pair of the path's
edges or vertices. With repetition, each walk keeps its own elements distinct,
and the path's mode predicates compare the rest.

A walk's `Repeat` gets a `distinct`: `edges` for `TRAIL`, `vertices` for
`ACYCLIC` and `SIMPLE`. The walk visits the edges of its hops, or its vertices
other than its two ends, including those inside the hops of a repeated
subpath. The `Repeat` returns only the walks that visit no element twice, and
outputs the elements they visit as an array, `visited`. A vertex's identity is
its key, or a ROW of its keys, and includes the table ID when the vertices the
mode compares come from more than one table, so each walk's identities and the
path's compare as equal exactly when they are one element.

The mode predicates then run on the path's joined rows, before its selector:

- each two compared elements outside the walks differ, as without repetition,
  except vertices linked only by walks that all have zero hops, which are one
  vertex;
- no compared element outside the walks is among those a walk visited,
  unless the walk excludes it;
- no two walks visited a common element.

A walk excludes the compared elements outside it that its `start` holds
already, other than its own ends: the `Repeat`'s `excluded`. In `TRAIL (a)
-[e]-> (b) -[]->+ (c)`, the walk from `b` starts with `e` on each row, so it
stops at the hop that would cross `e` again.

LowerRepeat adds `visited` to the loop's state, and for vertices, the
identity of the vertex the walk left from. It filters the hop once for the
elements a hop repeats within itself, since the hop is the same on every
iteration. The step keeps a joined row when the identities the hop adds are
not in `visited` and differ from the start vertex, and the elements inside the
hop differ from the excluded ones, and appends the vertex the walk was at and
the elements inside the hop. The vertex a hop reaches may be the walk's end,
so for vertices the step checks the current one: it does not extend a walk
with hops whose current vertex, the one it is about to leave and add to
`visited`, is excluded. A walk with excluded elements leaves from the start, whose rows hold
them. A walk that would repeat an element stops at that hop, so a walk has at
most as many hops as there are elements, and a repetition under a mode other
than `WALK` needs no upper bound. The session's `recursion_limit` still guards
the loop.

Under `SIMPLE`, a walk that spans the whole path may reach the vertex it left
from, and ends there: the step does not extend a walk with hops that is back
at its start.

A walk under a mode keeps its `selection` in one case: the walk is the whole
path, each hop crosses one edge that leads one way, `minHops` is at most 1,
the selector keeps one walk or one length per pair of endpoints, and the mode
is `TRAIL` or `ACYCLIC`. Cutting a cycle out of a walk then gives a shorter
walk between the same ends that repeats nothing, so each prefix of a shortest
walk that repeats nothing reaches its search state first, and the pruning in
[Selectors](#selectors) keeps it. In any other case, two walks with one search
state can extend differently: the one that visited more elements has fewer
ways to go. The walk then has no `selection`, and the selector ranks the
path's matches. For example, an undirected trail can return to its start only
along a walk that the pruning drops.

## Rules before the lowering

| Pass | Rule |
|---|---|
| `Decorrelate` | Rewrites the inputs. |
| `LimitAndOrder` | Barrier. |
| `PushdownAndPrune` | A `Repeat` row carries its start row's and end row's columns unchanged, so a conjunct that reads only one side moves into that side. A conjunct that reads a hop column it outputs stays above. Prunes the hop to its keys, its hop elements and the hop columns read above. Prunes each side to its keys and the columns read above, and the start also keeps the columns its excluded elements read. |
| `FoldMetadataAggregate` | Rewrites the inputs. |
| `ConnectorPushdown` | Offers the `Repeat` whole when all its inputs belong to one connector that supports pushdown, otherwise its inputs. |
| `EstimateLeafStats` | Estimates the inputs. The `Repeat` itself has an unknown cardinality, like `FixedPoint`. |

## LowerRepeat

`LowerRepeatPass` runs after `EstimateLeafStats` and replaces each `Repeat`
with a `FixedPoint`, or with joins when no walk has more than one hop. It is
skipped when translation produced no `Repeat`.

The walk starts from the side with fewer estimated rows: the start, or the end
when it is present and smaller, unless the walk has excluded elements. Starting
from the end is the mirror image, with each hop read from its destination to
its source. Starting from the start:

- **State:** the columns of the start that the result reads, the walk's
  current vertex, the arrays the result reads, and its hop count.
- **Anchor:** the start, with the current vertex set to the start key, empty
  arrays, and zero hops.
- **Step:** the latest walks with fewer than `maxHops` hops, joined with the hop
  on the current vertex and the hop's source. The current vertex becomes the
  hop's destination, each array gains the hop's value, and the hop count grows
  by one. A walk from the end prepends to the arrays, so they list the hops
  from start to end either way.
- **Result:** the walks with at least `minHops` hops, joined with the end on
  the current vertex and the end key. Without an end, the walks whose current
  vertex equals the end key. With `minHops` of 0, the anchor's walks of zero
  hops are part of the result.
- **Bound:** `maxIterations = maxHops + 1`. The step adds no rows once every
  walk has `maxHops` hops, and the loop stops on the empty delta one iteration
  later. Without `maxHops`, the session's `recursion_limit`; the selection
  ends the loop well before it. Reaching `maxIterations` without converging
  fails the query.

Walks of at most one hop need no loop, so `{0,1}` and `{0,0}` carry a hop
count only when the result reads it. The walks are the anchor for zero hops,
the start joined with the hop for one, or the `UNION ALL` of the two, and the
result joins them with the end as above. The hop values the `Repeat` outputs
travel with the walks, as NULL in the anchor.

The hop appears once in the plan, as the build side of the step's join. Each
iteration reads only the latest walks, and, with a selection, the search
states of the walks accumulated so far. With several workers, each task that
reads part of the start runs its own walks, and the hop is broadcast to every
task (see [FixedPoint.md](FixedPoint.md#distributed-execution)). A hop too large
to broadcast needs the walks repartitioned on the new current vertex each
iteration, with the hop partitioned on its source; that plan is not built yet.

The hop count grows and the arrays gain values through the optimizer's
internal functions, which belong to no dialect: `bigint_add`, `array_append`
and `array_prepend`, in `velox/functions/axiom`. A process that runs these
plans registers them with `velox::functions::axiom::registerFunctions(prefix)`,
and the process that optimizes them records the prefix with
`FunctionRegistry::registerInternalPrefix`. A worker needs only Velox.

For `(a IS Person) -[IS Knows]->{1,2} (b IS Person)`, the Velox plan is:

```
- Project
  - HashJoin [walk_vertex = b.id]
    - Filter [walk_hops >= 1]
      - FixedPoint
          state walk (append), initial plan:
            - Project [a.name, a.id AS walk_vertex, 0 AS walk_hops]
              - TableScan person
          state walk_0 (hash table, key src), initial plan:
            - TableScan knows
          step:
            - Project [name, dst AS walk_vertex, bigint_add(walk_hops, 1)]
              - StateHashJoin [walk_0, probe walk_vertex]
                - Filter [walk_hops < 2]
                  - StateSource walk (delta)
    - TableScan person (b)
```

## Emit and the loop's state

Velox delivers table splits to a fixed point's initial plans, which run once
before the first iteration, and to the nodes above the loop, never to the step.
The walk's edges are an input of the loop ([FixedPoint.md](FixedPoint.md),
invariant 8), which Emit makes an initial plan, run once, and the step reads
the result from loop state:

- An `InvariantHashJoin` becomes a `HashTableStateDeclaration`, probed by a
  `StateHashJoinNode`. The hop's hash table is built once for the whole loop.
- An `InvariantTable` becomes a `VectorStateDeclaration`, read by a
  `StateSourceNode`.

A join that does not qualify, such as one whose build side repeats a key,
uses the general form. Emit translates any valid IR; the hash table is how the
common case avoids rebuilding.

## Not supported yet

Each fails with an error that names it; [GraphTable.md](GraphTable.md#not-supported-yet)
lists every graph query that fails.

- **A repetition or an optional subpath inside a repeated or optional
  subpath:**

  ```sql
  MATCH (a IS Person)
    ((x IS Person) -[IS Knows]->{1,2} (y IS Person))? (b IS Person)
  ```

  Supporting it means the outer `Repeat`'s hop holds the inner walk: building
  the hop lowers the inner repetition between the subpath's vertices, so the
  hop is itself a `Repeat`, and LowerRepeat turns it into a fixed point inside
  the outer fixed point's step.
- **A walk to one target that stops once it reaches it.** The loop needs a
  stop condition on the state, which `convergence` carries.

## Follow-ups

- **A visited set that grows in place.** The step's anti-join rebuilds a hash
  table over the search states of every walk accumulated so far, each
  iteration: a walk of depth D over A accumulated rows costs O(D · A). A
  keyed state in Velox that the step appends to and probes would make it
  O(A).

# Computing Narrow Values Below Buffering Nodes

A Window or a Sort buffers the rows it receives, with every column they carry.
When a query reads a small value from a large column above such a node, the
node buffers the large column:

```sql
SELECT m['k'] + 1, r
FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)
```

```
Project  m['k'] + 1, r
  Window  row_number() AS r        -- stores id, m
    Scan t
```

The pushdown pass computes the value below the Window instead, so the Window
stores a BIGINT in place of the map:

```
Project  p, r
  Window  row_number() AS r        -- stores id, p
    Project  id, p := m['k'] + 1
      Scan t
```

The same move can make the Window store more. Here `sequence(1, n)` turns one
BIGINT into an array of up to `n` elements:

```sql
SELECT sequence(1, n), r
FROM (SELECT n, row_number() OVER (ORDER BY id) AS r FROM t)
```

Computing it below the Window would make the Window store that array in place
of `n`:

```
Project  s, r
  Window  row_number() AS r        -- would store id, s
    Project  id, s := sequence(1, n)
      Scan t
```

So the pass moves an expression only when the node carries less afterwards.

Buffering nodes pay the most for a wide column. The move also helps other nodes
that carry columns through: an Unnest or a GroupId keeps its input batch while
it emits rows from it, and Inference and PythonCall hold each input batch until
their calls return. On several workers, a narrow value also shrinks the
exchange that feeds a Window or a Sort.
[Which nodes an expression moves below](#which-nodes-an-expression-moves-below)
lists them all.

This document describes when the pass makes that move and how. The code is
`ProjectionPlacement` (`axiom/optimizer/ProjectionPlacement.h`), called by
`PushdownAndPrunePass`.

## When the move is correct and when it pays

A Window emits each input row once and passes its input columns through
unchanged. An expression over those columns runs once per row, on the same
values, whether it is computed above the Window or below it. Moving it changes
only what the Window stores, and that can grow, as `sequence(1, n)` shows.

The move pays when the node carries less afterwards. The pass computes an
expression below a node when all three hold:

- **It may move.** The node passes through every column the expression reads,
  and emits the same rows.
  [Which nodes an expression moves below](#which-nodes-an-expression-moves-below)
  lists these nodes.
- **It narrows.** Its result is a fixed-width primitive or a subfield of a
  column it reads. See [Narrowing](#narrowing).
- **A column drops.** After the move, nothing else above the node reads one of
  the wide columns the expression reads. For a subfield, that must be the
  column it is a subfield of: computing `ma[s]` below a Window that still holds
  `ma` drops only the key `s`, and the element can be wider than the key.

Whether a move is correct and whether it pays are separate questions. The first
check decides correctness; the other two decide benefit.

## Which nodes an expression moves below

An expression moves below a node when the node passes every column the
expression reads through unchanged and emits one row per input row, so the
expression runs on the same rows below it. An Unnest, a GroupId, a Project and
a UnionAll also qualify; the notes below explain how. The move pays when the
node holds the columns it passes through.

| Node | Columns an expression may read | Holds them |
|---|---|---|
| Window | its input columns | buffers every row |
| RowNumber | its input columns | streams, holding a row count per partition key |
| Sort | its input columns | buffers every row |
| Unnest | the columns it repeats | keeps its input batch while it emits rows from it |
| GroupId | its aggregation inputs | keeps its input batch while it emits a row per grouping set |
| UnionAll | its outputs | streams |
| EnforceDistinct | its input columns | streams, holding only its keys |
| Inference, PythonCall | their input columns | hold each input batch until the calls return |
| AssignUniqueId | its input columns | streams |
| Observe | the columns it passes up | streams, holding its aggregates' state |

On several workers, a Window reads its input through a shuffle, and a Sort's
sorted output goes through a merge exchange. Both send every column over the
network, so a narrow value computed below them shrinks the exchange too.

Notes on the table:

- **Unnest** changes cardinality. It emits a row per array element, so below
  it an expression over the columns it repeats runs once per input row. Without
  OUTER, it drops a row whose arrays are all empty, and below it the expression
  runs on that row too. That is a move across an operator
  ([ExpressionEvaluation.md](ExpressionEvaluation.md#moving-across-an-operator)),
  so only deterministic expressions move, and one that can fail, such as
  `m['k']`, may fail on that row.
- **GroupId** emits each input row once per grouping set. It passes its
  aggregation inputs through unchanged and sets the grouping keys a set leaves
  out to NULL. Below it, an expression over the aggregation inputs runs once
  per input row instead of once per output row. That is a move across an
  operator
  ([ExpressionEvaluation.md](ExpressionEvaluation.md#moving-across-an-operator)),
  so only deterministic expressions move.
- **A Window whose only function is `row_number`, `rank` or `dense_rank`**
  becomes a different node in two cases:
  - With a bound on the rank, it becomes a TopNRowNumber, or a RowNumber with a
    limit when the function is `row_number()` without ORDER BY. The bound is a
    filter such as `rn <= 10`, or, with ORDER BY, a LIMIT above. Both drop
    rows, so expressions stop.
  - Without a bound, `row_number()` without ORDER BY becomes a RowNumber.

  Otherwise it stays a Window.
- **A Project** computes its outputs. An expression that reads only its
  deterministic outputs moves below it with each output replaced by the
  expression that computes it, so below the Project it reads the Project's
  input. An expression that reads a non-deterministic output, such as
  `z := rand()`, stops.
- **A UnionAll** feeds each output from one column of each leg. An expression
  over its outputs moves into each leg with the outputs replaced by that leg's
  columns. A column belongs to one leg, so the UnionAll produces the column
  its consumers read for the expression; see
  [Filters, Projects, Unnests, Observes, GroupIds and UnionAlls on the way](#filters-projects-unnests-observes-groupids-and-unionalls-on-the-way).
- **Observe** observes the rows that reach it, so every pending conjunct stays
  above it. An expression moves below it, since it runs on the same rows there.
- **Other nodes stop expressions**, in four groups:
  - Filter, Limit, TopN, TopNRowNumber and Aggregation emit fewer rows than
    they receive, so an expression above them runs on fewer rows than it would
    below.
  - EnforceSingleRow passes at most one row, so a narrow value below it saves
    nothing.
  - A join may drop rows or multiply them. Below a join that multiplies rows,
    an expression runs fewer times, but whether it pays depends on the join's
    cardinality. Physical planning makes that costed choice.
  - Leaves and a loop's boundary (FixedPoint, a read of its state).

A node also decides which pending filter conjuncts move below it, and an
expression follows the conjuncts. When a conjunct stops at a node, the pass
places its Filter directly above the node, and the expressions of the readers
above that Filter stop at the node too: below it, they would run on rows the
Filter drops.

| Node | Conjuncts that stop |
|---|---|
| Sort, UnionAll | none |
| Window | those reading a column other than the partition keys, and non-deterministic ones |
| Unnest | those reading an element, the ordinality or the marker, and non-deterministic ones |
| AssignUniqueId, Inference, PythonCall | those reading the id or a call result |
| Project | those reading a non-deterministic output |
| EnforceDistinct, Observe, GroupId | all |

A conjunct moves below a Window only when it keeps or drops whole partitions,
so its window functions see the same rows. A non-deterministic conjunct can
keep some rows of a partition and drop others.

Where a node's rule is more than "none" or "all", it lives in one function that
the node's rewrite and `passThroughOf` both call, so one rule decides where a
conjunct goes and whether an expression may follow it.

## How an expression travels

Every node that evaluates an expression once per row of one of its inputs is a
reader: a Project's outputs, an Aggregation's keys and arguments, a Window's
keys and arguments, an Unnest's unnested expressions, a Join's keys, and so on.
`Node::forEachExpression` reports each expression a node holds, with the input
whose rows it is evaluated on; an expression evaluated otherwise, such as a
join filter, which runs once per pair of rows, has no input and stays where it
is.

Each such expression travels down as a **candidate**, in one of two states:

- **Unminted:** the expression alone. The columns it reads travel with it.
- **Minted:** the expression has a column, `X`. Only `X` travels; the columns
  the expression reads stop where it is computed.

Four rules move candidates:

1. **Start.** Each reader sends its expressions to its input as unminted
   candidates.
2. **Split.** At a node an expression moves below, a candidate that reads only
   what the node passes through moves below it whole. Otherwise, its largest
   parts that read only those columns move as candidates of their own, and the
   rest stops. When a conjunct stops at the node, the candidates of the readers
   above stop with it, and the conjunct's own parts move.
3. **Mint.** At a node that holds its columns, a candidate that moves below it,
   or a part of one, is minted when it narrows and minting it drops a column.
   Equal expressions share one column.
4. **Stop.** At a node that stops a candidate:
   - A minted candidate is computed in a Project directly above the node. The
     readers above read `X`. The Project reads the parts of the candidate that
     moved below the node, so the node outputs what those parts read for it,
     not for the readers above.
   - An unminted candidate is left alone. It stays in the expression it came
     from, and its reader computes it as before.

So an expression that moves only below streaming nodes, such as a Project or
an AssignUniqueId, is never minted and stays with its reader. A Project
appears only below a node that holds its columns, and only where it lets that
node drop a wide column.

## Narrowing

A result narrows when it is one of two kinds:

- A fixed-width primitive, such as a BIGINT or a DOUBLE: a few bytes per row,
  like `m['k'] + 1`.
- A subfield of a column it reads: a field of a row, or an element of an array
  or a map (`subscript`, `element_at`), possibly nested, such as `m['k'][1].f`.
  A subfield is never larger than its column. `Expr::subfieldOf` recognizes
  one.

Any other complex result can be larger than what it reads, even at the same
nesting depth: `concat(a, a)` over an `ARRAY(BIGINT)` is as nested as `a`, yet
holds twice as many elements. For such a result, only its arguments are tried:
in `concat(m['k'], a)`, where `m` is a `MAP<VARCHAR, ARRAY<BIGINT>>`, the
`m['k']` part may be minted.

`ProjectionPushdown` applies the width rule its caller passes. The callers want
different rules because they move expressions for different reasons:

| Caller | Rule | Why |
|---|---|---|
| This pass | `kNoWider` | a moved value saves no evaluations, only width |
| Physical planning's moves into a join's smaller relation | `kNoMoreNested` | a moved part runs once per row of the relation instead of once per row of the join |
| A join's filter (`PhysicalJoin`) | `kAny` | the filter runs once per pair of rows, so computing a part in one side saves evaluations; a wider result on the build side costs hash table memory |

## When a column drops

Rule 3 mints only when the move drops a column, and for a subfield, when the
column it is a subfield of drops. Whether column `m` drops at a node K
that holds its columns depends on everything that reads `m` at or above K:

- the readers above, through the columns they read directly;
- the candidates moving below K that stay unminted, including the parts of a
  split candidate that stop;
- the conjuncts that stop at K, which are evaluated above it;
- K itself: a Window's keys, a Sort's keys, an Unnest's unnested expressions.

`m` drops when only minted candidates read it. A conjunct that moves below K
reads `m` there, below K. Keeping one part unminted makes it a reader of the
columns it reads, which can stop another part from paying, so the check repeats
until every remaining part pays.

The columns a node requires of its input count every column its expressions
read, candidates included, so they cannot answer this. Each node therefore
hands its input, along with the candidates, the columns read between the node
and its input by something other than a candidate.

## Filters, Projects, Unnests, Observes, GroupIds and UnionAlls on the way

- **A Filter** dissolves into pending conjuncts in this pass, so the candidates
  that reach it go on to its input. Each conjunct lands where it stops, and
  rule 2 stops the candidates of the readers above at the same node.
- **A Project** lists its outputs, so what happens below it decides them. An
  expression that moved below a Project comes back in one of two ways. If a
  candidate minted below covers it, or one of its parts, it comes back reading
  that column, and the Project passes the column up. Otherwise it comes back
  as it went down, and the Project keeps the outputs it reads. When it comes
  back reading a minted column, where it matches something the Project already
  computes, it reads that output instead of computing it again. When a minted
  candidate stops directly below a deterministic Project, the two Projects
  merge.
- **An Unnest** lists the columns it repeats, so it chooses them the same way:
  it repeats a minted `X` in place of the columns that drop.
- **An Observe** lists the columns it passes up, and chooses them the same
  way: what is read above it, and the columns each expression that moved below
  it reads once rewritten.
- **A GroupId** lists the aggregation inputs it passes through, and chooses
  them the same way.
- **A UnionAll** lists its outputs and each leg's columns for them. It
  produces a column for an expression that moved into its legs in two cases:
  - The expression was minted above it, as `X`. The UnionAll outputs `X`.
  - The expression comes back from a leg reading a column minted there. The
    UnionAll outputs a new minted column, which the readers above read in
    place of the expression.

  Each leg feeds that column with the expression as the leg rewrote it, or
  computes the expression in a Project of its own. For any other expression,
  the UnionAll keeps the outputs it reads, and the expression stays with its
  reader above.

Nodes that output their input's columns, such as a Window or a Sort, pass `X`
up unchanged. The node above reads `X` through the substitution the pass
returns from below, which maps the expression to its column. An expression that
moved below a node without being minted there may still be minted or rewritten
further down; the node then outputs the columns it reads once rewritten, so its
reader above finds them.

## Worked examples

### A Window over an Unnest

`traits` is a `MAP<BIGINT, ARRAY<BIGINT>>`, and the Unnest repeats it on every
event row:

```sql
WITH expanded AS (
  SELECT user_key, ts, traits[218][n] AS media_id
  FROM base
  CROSS JOIN UNNEST(traits[7]) WITH ORDINALITY AS events(ts, n)
), windowed AS (
  SELECT media_id, lead(ts) OVER (PARTITION BY user_key ORDER BY ts) AS next_ts
  FROM expanded
)
SELECT sum(media_id), sum(next_ts) FROM windowed
```

The Aggregation's expressions start down as unminted candidates.

1. **Window.** `traits[218][n]` reads only `traits` and `n`, which the Window
   passes through, so it moves below. The Window buffers, the result is a
   BIGINT, and nothing else above reads `traits`, so it is minted as `media_id`.
2. **Unnest.** The Unnest produces `n`, so the candidate splits.
   `traits[218]` reads only `traits`, which the Unnest repeats, so it moves
   below. The Unnest holds `traits`, and an element of a map narrows, so it is
   minted as `a`. The rest stops: `media_id := a[n]` is computed
   directly above the Unnest.
3. **Below the Unnest.** `a` stops at the next node, which stops expressions,
   and is computed directly above it.

```
Aggregate  sum(media_id), sum(next_ts)
  Window  lead(ts) PARTITION BY user_key ORDER BY ts
    Project  user_key, ts, media_id := a[n]
      Unnest  traits[7] -> user_key, a, ts, n
        Project  user_key, traits, a := traits[218]
```

The Unnest repeats one array per row in place of the map, and the Window stores
three BIGINTs. `traits` stops at the lower Project, where the Unnest's own
expression reads it. On several workers, the Window's shuffle on `user_key` sits
above the Project, so the exchange also carries BIGINTs.

### A value read above and below

`m` is a `MAP<VARCHAR, BIGINT>`:

```sql
SELECT m['k'], m, r
FROM (SELECT m, row_number() OVER (ORDER BY id) AS r FROM t)
```

The query also reads `m` above the Window, so `m` does not drop and
`m['k']` stays with its reader. Computing it below would only add a
column.

### A split at a Window

```sql
SELECT m['k'] + next_v
FROM (SELECT m, lead(v) OVER (ORDER BY id) AS next_v FROM t)
```

The candidate reads `next_v`, which the Window produces, so it splits.
`m['k']` moves below and is minted. The addition stops unminted and
stays in its reader, reading the minted column. The Window stores a BIGINT in
place of the map.

### Expressions that stay

```sql
SELECT sequence(1, n), rand() * x, IF(c, m[1], 0)
FROM (SELECT n, x, c, m, row_number() OVER (ORDER BY n) FROM t)
```

All three stay above the Window:

- `sequence(1, n)` is wider than `n`.
- `rand() * x` is non-deterministic.
- `m[1]` is an argument that `IF` may skip, and such an argument
  stays with its call.

### A join below the Window

```sql
SELECT attrs['x'], r
FROM (SELECT t.k, small.attrs, rank() OVER (ORDER BY t.k) AS r
      FROM t JOIN small ON t.k = small.k)
```

`attrs['x']` moves below the Window and is minted there. The join drops
rows, so the candidate stops at it and is computed in a Project directly above
the join.

## Where it runs

Projection placement runs inside `PushdownAndPrunePass`, the same top-down walk
that pushes filter conjuncts and prunes columns. Candidates travel down the way
pending conjuncts do.

- **`ProjectionPlacement`** holds the candidates and the four rules. Each node's
  rewrite builds its input's context afresh, so the class hands candidates to
  each input in a map keyed by the input, and the input's rewrite takes them on
  arrival. It also records what moved below each node, for the rewrite of a
  Project, an Unnest, an Observe, a GroupId or a UnionAll, which chooses its
  outputs.
- **`PushdownAndPrunePass`** keeps what is particular to each node kind: which
  columns a node passes through and whether it holds them (`passThroughOf`),
  computing stopped candidates above a node, and settling the outputs of a
  Project, an Unnest, an Observe, a GroupId or a UnionAll.
- **`ProjectionPushdown::find`** finds the parts of an expression that may move:
  the largest deterministic parts that read the given columns and pass the width
  rule. It keeps the arguments `IF`, `CASE`, `COALESCE` and `TRY` may skip, and
  lambdas, with their call.

The pass visits each node once. A candidate is split once at each node it
reaches, visiting each of its sub-expressions, as a pending conjunct is checked
at each node. Planning time is linear in the plan's size times the number of
candidates in flight, the same bound filter pushdown has.

The rules read only types and node kinds, so they need no estimates and run
before leaf statistics are collected. A move that trades extra evaluations for
narrower data needs estimates, so it belongs to physical planning.

## Not supported yet

The cases below keep a wide column where a better plan exists.

- **A conjunct that stops at a node that holds its columns** stops the
  candidates of the readers above too. In `SELECT m['k'] ... WHERE next_v > 0`
  over a Window, the Window stores `m`. Computing `m['k']` below the Window
  pays even though it also runs on the rows the Filter drops: extracting a value
  costs less than the Window's copy of the map. A subfield, such as a field or
  an element, could move below the node; a narrowing expression that is
  costly to compute, such as a UDF returning a BIGINT, is a costed choice.
- **A Repeat's keys** stay at the Repeat. A Repeat returns the walks through a
  graph and matches its key expressions once per hop of each walk.
- **Short values cut from long flat ones**, such as `substr(long_text, 1, 10)`,
  stay with their reader: the width rule cannot tell them from
  `repeat(s, 100)`. Function metadata that declares a result no wider than an
  argument would let the rule admit them.

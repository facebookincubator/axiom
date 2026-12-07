# Key-Shipping Join

*A distributed join of a build side hash-partitioned on the join keys and a
probe side spread over the workers some other way, which moves neither. Each
worker sends the distinct join keys of its probe rows to the workers that own
those keys on the build side, which return the matching build rows to the
worker that asked. The join of the probe rows with those rows then runs where
the probe rows are.*

The strategy is a semijoin reduction, run between every pair of workers at
once (see [Related techniques](#related-techniques)). The optimizer plans it
today only inside a fixed-point loop ([FixedPoint.md](FixedPoint.md)), for a
probe that reads the loop's state: the plan reads the probe twice, and the
state is stored, so a second read costs little (see
[Why the probe is read twice](#why-the-probe-is-read-twice)).

## When it helps

A distributed hash join brings matching rows together on one worker. The usual
ways move whole inputs:

- **Partitioned:** both inputs are shuffled on the join keys. When the probe is
  partitioned on another column and the consumer needs it there, the result is
  shuffled back.
- **Broadcast:** the build side is copied to every worker. That needs a build
  side small enough to copy.

When the build side is already hash-partitioned on the join keys, a
key-shipping join moves keys and matching rows instead. It moves less when a
worker's probe rows share few distinct join keys, so the requests are far fewer
than the probe rows, and the probe stays partitioned on a column its consumer
needs.

Pointer jumping in connected components is the motivating case. The algorithm
is a fixed-point loop whose state, `labels(vertex, label)`, is partitioned on
`vertex`. Each iteration joins every vertex's label to the label's own label:

```
labels v LEFT JOIN labels j ON v.label = j.vertex
```

The partitioned join shuffles every vertex on `label`, then shuffles the result
back on `vertex` for the next iteration. As labels converge, many vertices on a
worker share a label. The key-shipping join sends each distinct label once per
worker and moves no vertex.

## The plan

The key-shipping join is not an execution operator. The optimizer assembles it
from existing operators: a read of the probe, a local partition, an
aggregation, two exchanges, two hash joins and a projection. The execution
engine needs nothing new.

For a probe `p` hash-partitioned on `r` (the return key) and a build `b`
hash-partitioned on the join key `k`, joined on `p.k = b.k`:

```
Join p.k = b.k (INNER or LEFT)               ◀ on p's worker
├─ p                                          (stays in place)
└─ Project b's columns
    └─ Exchange HASH(ret)                     ◀ replies go to the asking worker
        └─ Join INNER requests.k = b.k        ◀ on b's worker
            ├─ Exchange HASH(k)               ◀ requests go to b's owners
            │   └─ Aggregate by k: arbitrary(r) AS ret
            │       └─ LocalPartition HASH(k)
            │           └─ second read of p
            └─ b
```

1. **Requests.** Each worker reads its probe rows a second time and reduces
   them to their distinct values of `k`, one request per key: a local
   partition on `k` puts each key on one driver, and an aggregation by `k`
   keeps one row per key. So each worker sends each of its keys once. Each
   request also carries `ret`, the return key of one of the rows with that
   key. Hashing `ret` gives the worker that sent the request. The rows' return
   keys differ, but each of them hashes to this worker, so any of them will do
   (see below).
2. **Matches.** The requests go to the owners of `b`, partitioned the same way
   as `b`, and join `b` there.
3. **Replies.** The matching rows of `b` go back on `HASH(ret)`, to the worker
   that asked, and a Project keeps `b`'s columns.
4. **Final join.** Each worker joins its probe rows with the replies. Its
   replies are exactly the rows of `b` that match its keys, each once, so the
   join returns what a join of `p` with all of `b` returns.

`b` need not be unique on `k`: every matching row comes back once per worker
that asked for its key. The final join is INNER or LEFT, as the original.

### Why any row's return key will do

`p` is hash-partitioned on `r`, so every row on a worker has an `r` that hashes
to that worker. The values of `r` differ from row to row, but they all hash to
the same worker: the one that holds the rows. A worker's request for a key is
built from its own rows with that key, so hashing the `r` of any of them sends
the reply back to that worker, and `arbitrary(r)` may pick any of them.

### Why the probe is read twice

The requests and the final join both read the probe, and a plan is a tree, so
each reads it separately. That is cheap only when the probe is already
materialized and a read returns it without recomputing it. A loop's state is:
each iteration's state is stored in memory, and every read of it returns the
stored rows. A probe computed by a subtree, such as a scan with joins, would be
computed twice.

### The probe's distribution

The strategy only needs each reply to reach the worker that asked. Any probe
spread over the workers can use it, other than one hash-partitioned on the join
keys.

In general, a request carries the number of the worker that sent it, the same
for all of that worker's requests, and the replies go to the worker each
request names. The probe's distribution does not matter, and the aggregation
only removes duplicate keys.

The plan above makes do without that. Velox has no exchange that sends a row to
the worker a column names, and an expression cannot read its worker's number.
So it needs a probe hash-partitioned on a column `r` that is not a join key,
and carries the `r` of one of the rows with the key: the replies' exchange
hashes it, as the probe's partitioning did, which gives the same worker.

A probe hash-partitioned on the join keys is co-partitioned with `b`, so an
ordinary join already runs where its rows are. A probe on one worker or on every
worker also stays in place under an ordinary join.

### Which joins

The replies hold every row of `b` that matches a key of the worker's probe
rows, so the final join finds each probe row's matches as a join with all of
`b` would. The strategy therefore fits joins whose output is each probe row
with its matches:

- **INNER and LEFT joins.** A condition beyond the key equalities, such as
  `p.k = b.k AND p.x < b.y`, is applied by the final join. A condition on `b`
  alone, such as `b.y > 0`, is applied to `b` before the matches are sent, so
  fewer rows come back.
- **Semi and anti joins of the probe** would work the same way, with the final
  join a semi or anti join.
- **RIGHT and FULL joins** do not fit. They also return the rows of `b` that
  match no probe row, each once, and no worker asks for those.

The keys are equalities between the two inputs: the requests are values of
`k`, which `b`'s partitioning routes to their owners.

## Choosing it

Whether the strategy pays off depends on how many distinct keys each worker
holds in each iteration. In connected components, every vertex starts with its
own label, so in the first iterations a worker holds about as many distinct
labels as vertices, and the requests cost about what shuffling the vertices
does. As labels converge, the vertices of a component share one label, and a
worker asks for few.

That number is a product of the algorithm, not a property of its input. The
state of a later iteration is what the earlier iterations computed, so knowing
how its keys cluster on the workers means knowing how the algorithm proceeds:
how fast it converges, and which vertices end up sharing a label. Statistics on
the input cannot tell that without running the loop. And the loop runs one plan
for every iteration, chosen before the first, so the choice weighs iterations
that gain nothing against iterations that gain a lot.

The optimizer still considers the strategy by cost for every join it applies
to (see below), and picks it when the estimates favor it. The cost counts the
requests as each worker's distinct keys, summed over the workers and at most
the probe's rows, and the replies as the requests times the build's rows per
key. Those estimates come from the input and describe every iteration alike,
so they can miss the strategy's gains.

So the plan's author can require it, typically a table function that
implements an iterative algorithm, such as connected components. The author
knows not only the data but how the algorithm moves it: that labels converge
within a few iterations, so each worker soon asks for few of them.

A logical plan asks for the strategy with a join hint:

```cpp
.leftJoin(jumped, "v.label = j.vertex",
          {{"distribution", "ship_left_keys"}})
```

`JoinNode::kDistribution` and `JoinNode::kShipLeftKeys` name the hint and its
value. A hinted join is planned only this way, with its left input as the
probe. The strategy applies, with or without the hint, when:

- the join is INNER or LEFT, on equalities between the two inputs; the final
  join applies any other conditions;
- one input, the probe, is a read of a loop's state, hash-partitioned on one
  column that is not a join key: hashing that column's value routes the reply;
- the other input, the build side, is hash-partitioned on the join keys, in
  order.

When a hinted join's left input is on one worker, on every worker, or
hash-partitioned on its join keys, an ordinary join already leaves its rows in
place, and the hint is ignored. Otherwise, a hinted join that
cannot be planned this way fails with a user error that names what is missing.

## Not supported yet

- Semi and anti joins.
- Inputs that other joins also connect, as in a cycle of joins.
- A probe that is not a read of a loop's state.
- Requests that carry the worker's number. That needs two additions to Velox:
  an exchange that sends each row to the worker a column names, and a way for
  an expression to read its worker's number. It would lift the next two
  limits.
- A probe hash-partitioned on several columns. The worker's number covers it,
  but it also has a simple fix without Velox changes: a request carries the
  values of all of them from one row, as `arbitrary` of a row of the columns,
  and the replies go out on the hash of all of them. The values must come from
  one row: values of different rows can hash to another worker.
- A probe spread some other way, such as round-robin.
- A build side that needs a shuffle to be hash-partitioned on the join keys.
  Shuffling the build side and leaving the probe in place is another way to
  plan the join, and the optimizer would weigh it by cost against a partitioned
  or broadcast join.

## Related techniques

- **Semijoin reduction.** Bernstein and Chiu, "Using Semi-Joins to Solve
  Relational Queries", JACM 1981, from the SDD-1 distributed database. One
  site sends the distinct values of its join column to the other, which
  returns only its matching rows; the join then runs at the first site. The
  key-shipping join runs that exchange between every probe worker and every
  build worker at once, with the build side's partitioning choosing where each
  key goes.
- **Fetch matches.** Mackert and Lohman, "R* Optimizer Validation and
  Performance Evaluation for Distributed Queries", VLDB 1986. R* sends each
  outer row's join value to the inner table's site and fetches the matching
  rows. The key-shipping join sends each distinct value once per worker, not
  once per row.
- **Track join.** Polychroniou, Sen and Ross, "Track Join: Distributed Joins
  with Minimal Network Traffic", SIGMOD 2014. Each node sends its distinct
  join keys to the key's tracker node, which decides per key whether the rows
  of one side travel to the other's nodes or both go to one node. The
  key-shipping join fixes that choice for every key: the build side's rows
  travel to the probe's workers, and the build side's owner of a key is its
  tracker.

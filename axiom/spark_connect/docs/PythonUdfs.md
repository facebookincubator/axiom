# Python UDFs

Collagen runs Python UDFs that PySpark's `@udf` makes (eval type 100): functions
of one row's values. A UDF becomes a Python call at planning time and runs in a
separate Python process at execution time.

```
 PySpark client
     |  Spark Connect plan with a PythonUDF
     v
+--------------------------- Spark Connect server -----------------------------+
| SparkToAxiom                                                                 |
|     |  Python call expression                                                |
|     v                                                                        |
| optimizer                                                                    |
+-------|----------------------------------------------------------------------+
        |  Velox plan with a PythonCallNode
        v
+------------------ Velox task, one pipeline per driver -----------------------+
| projection                                                                   |
|     |  the calls' arguments                                                  |
|     v                                                                        |
| PythonCall operator                                                          |
|     |  executor interface                                                    |
|     v                                                                        |
| executor --- environment URI ---> resolver registry                          |
|     |    <--- PythonInterpreter ---                                          |
+-----|------------------------------------------------------------------------+
      |  wire protocol over a socket pair: SETUP, BATCH / RESULT, END
      v
+------------- worker process per driver: <interpreter> worker.py -------------+
| worker.py                                                                    |
|     |  argument values in, results of the declared types out                 |
|     v                                                                        |
| user functions                                                               |
+------------------------------------------------------------------------------+
```

## Planning: a UDF becomes a PythonCallNode

`SparkToAxiom` turns each `PythonUDF` into a `PythonCallExpr`
(`axiom/logical_plan/Expr.h`). Its `PythonFunction` holds:

- the function's name;
- its pickle, as the client sent it;
- the Python version it was pickled with;
- whether it is deterministic;
- the URI of the Python environment it runs in, which the server supplies.

The optimizer moves Python calls out of projections into a `PythonCall` node
(`axiom/optimizer/Node.h`), below the calls' use, and emits it as a Velox
[PythonCallNode](https://facebookincubator.github.io/velox/develop/operators.html#pythoncallnode).
A call that reads another call's result, as `f(g(x))` does, goes into the
same node, nested, so `g`'s results pass to `f` inside the Python process.
Equal calls of deterministic functions run once.

## Execution: one Python process per driver

Each driver running a `PythonCallNode` starts one Python process. The
`PythonCall` operator's executor, `PythonWorker`
(`velox/exec/python/PythonWorker.h`), resolves the node's environment URI to an
interpreter and runs `worker.py` with it. `worker.py` unpickles the functions
once. For each input batch, it runs them on every row and returns their
results, which the operator appends to the batch.

A function receives the Python values PySpark gives it for each argument type,
and returns a value of its declared return type. A result of another type
fails the query, and so does an exception, with its Python traceback.
[velox/exec/python/README.md](https://github.com/facebookincubator/velox/blob/main/velox/exec/python/README.md)
defines the protocol and the value mapping, and
[Gaps.md](Gaps.md) lists where Python UDFs differ from Spark.

## What the server supplies

The server running the translation decides two things:

- **The environment URI** each Python call carries: the Python environment the
  functions run in. It has the job's packages, plus pyspark, which unpickling
  a PySpark function imports, and pyarrow, which `worker.py` uses.
- **The resolvers** registered on each query's `QueryCtx` under
  `PythonEnvironmentResolvers::kRegistryKey`
  (`velox/exec/python/PythonEnvironmentResolver.h`), which turn that URI into
  an interpreter. A query with Python calls fails without them.

Collagen, the single-node server in `axiom/pyspark`, takes the URI from its
`--python_environment` flag and registers the `file` resolver in its local
runner, so the environment is an interpreter path such as
`file:///usr/bin/python3`. Python UDFs fail when the flag is unset.

## Not supported yet

- Pandas and Arrow UDFs (other eval types), and Java and Scala UDFs.
- UDFs registered by name (GF24 in [Gaps.md](Gaps.md)).
- Python calls inside lambdas.
- Python calls under CASE WHEN or COALESCE (GF23 in [Gaps.md](Gaps.md)): the
  `PythonCall` node runs on every row of its input, and these expressions may
  evaluate a call on only some rows.
